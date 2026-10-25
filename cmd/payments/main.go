// Command payments runs the payments gRPC service. It connects to Postgres,
// serves the PaymentsService API with the gRPC health and reflection services,
// runs the sweeper that expires holds (rule S9), and runs the outbox
// publisher that moves committed events to NATS JetStream (S5, S6). It shuts down cleanly on
// SIGINT or SIGTERM.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	liveness "github.com/wonbyte/signa/internal/health"
	"github.com/wonbyte/signa/internal/outbox"
	"github.com/wonbyte/signa/internal/payments"
	paymentsv1 "github.com/wonbyte/signa/internal/pb/payments/v1"
	"github.com/wonbyte/signa/internal/telemetry"
)

// dsnEnv is the environment variable that holds the database DSN when the
// -db-dsn flag is not given. The DSN carries a password, so it is read from the
// environment and not put in the flag default, which would print in -help.
const dsnEnv = "PAYMENTS_DB_DSN"

// pingTimeout bounds the startup database check. A database that does not
// answer in this time is treated as unreachable and the process exits.
const pingTimeout = 5 * time.Second

// livenessCheckEvery is how often the loop heartbeats are checked and the
// gRPC liveness status is updated. The kubelet probe period is about the same.
const livenessCheckEvery = 5 * time.Second

// stopTimeout bounds the graceful stop. After it, in-flight RPCs are cut off
// with Stop so the process cannot hang on a stuck client.
const stopTimeout = 10 * time.Second

// config holds the settings from the command line. Each field maps to one flag.
type config struct {
	// grpcAddr is the TCP address the gRPC server listens on.
	grpcAddr string
	// dbDSN is the Postgres connection string.
	dbDSN string
	// keyTTL is how long a finished idempotency key is kept (S1).
	keyTTL time.Duration
	// sweepInterval is the time between two sweeper passes (S9).
	sweepInterval time.Duration
	// sweepBatch is the most holds one sweeper pass expires.
	sweepBatch int
	// natsURL is the NATS server the outbox publisher sends to (S6).
	natsURL string
	// streamName is the JetStream stream that holds payments.> subjects.
	streamName string
	// publishInterval is the time between two outbox publisher passes.
	publishInterval time.Duration
	// publishBatch is the most outbox rows one publisher pass sends.
	publishBatch int
	// otlpEndpoint is the OTLP collector host:port. Empty means tracing is off.
	otlpEndpoint string
	// traceSampleRatio is the fraction of new root traces that are recorded, from 0 to 1.
	traceSampleRatio float64
}

// natsEnv is the environment variable read when -nats-url is not given.
const natsEnv = "NATS_URL"

// otlpEnv is the environment variable read when -otlp-endpoint is not given. It
// holds the OTLP collector as host:port. Empty leaves tracing off.
const otlpEnv = "OTEL_EXPORTER_OTLP_ENDPOINT"

// tracingFlushTimeout bounds the span flush at exit. Spans still queued after it
// are dropped, so a dead collector cannot hold the process open.
const tracingFlushTimeout = 5 * time.Second

// eventSubjects is the subject filter of the payments stream. Every event
// the service enqueues uses a payments.payment.* topic, so one wildcard
// covers them all.
const eventSubjects = "payments.>"

// main parses the flags, sets up the JSON logger and the signal context, and
// runs the service. Any error from run is logged and the process exits 1. All
// the work is in run, so main stays small.
func main() {
	cfg, err := parseFlags(os.Args[1:], os.Stderr)
	if err != nil {
		// flag.ErrHelp means -help was asked for. That is not a failure.
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintln(os.Stderr, "payments:", err)
		os.Exit(1)
	}

	// The JSON handler writes to stdout, one object per line, which is what a
	// log shipper expects. slog.SetDefault makes this logger the one used by the
	// payments package for its own error logs.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	// Tracing is set up right after the logger, so every span uses the global
	// provider from here on. flushTracing runs once run has returned, before exit.
	flushTracing := setupTracing(cfg, logger)

	// NotifyContext cancels ctx on the first SIGINT or SIGTERM. The shutdown
	// path in run then runs once, and the stop function releases the signal
	// registration.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runErr := run(ctx, cfg, logger)
	// Flush the queued spans before exiting. run has returned, so every request and
	// loop span has ended. This runs before os.Exit, which skips defers.
	flushTracing()
	if runErr != nil {
		logger.Error("payments: exiting", "error", runErr)
		// os.Exit skips defers, so stop is not run by defer here. The process
		// ends right after, which releases the signal registration too.
		os.Exit(1)
	}
}

// parseFlags reads the command line into a config. It uses the standard flag
// package. The output of -help and of a bad flag goes to out. The DSN falls
// back to the PAYMENTS_DB_DSN environment variable when -db-dsn is not given.
func parseFlags(args []string, out io.Writer) (config, error) {
	fs := flag.NewFlagSet("payments", flag.ContinueOnError)
	fs.SetOutput(out)

	var cfg config
	fs.StringVar(&cfg.grpcAddr, "grpc-addr", ":50051", "gRPC listen address")
	fs.StringVar(&cfg.dbDSN, "db-dsn", "", "Postgres DSN (default: $"+dsnEnv+")")
	fs.DurationVar(&cfg.keyTTL, "key-ttl", 24*time.Hour, "how long a finished idempotency key is kept")
	fs.DurationVar(&cfg.sweepInterval, "sweep-interval", 5*time.Second, "time between sweeper passes")
	fs.IntVar(&cfg.sweepBatch, "sweep-batch", 100, "most holds one sweeper pass expires")
	fs.StringVar(&cfg.natsURL, "nats-url", "", "NATS server URL (default: $"+natsEnv+")")
	fs.StringVar(&cfg.streamName, "stream", "PAYMENTS", "JetStream stream that stores payments.> events")
	fs.DurationVar(&cfg.publishInterval, "publish-interval", time.Second, "time between outbox publisher passes")
	fs.IntVar(&cfg.publishBatch, "publish-batch", 100, "most outbox rows one publisher pass sends")
	fs.StringVar(&cfg.otlpEndpoint, "otlp-endpoint", "", "OTLP collector host:port (default: $"+otlpEnv+"; empty turns tracing off)")
	fs.Float64Var(&cfg.traceSampleRatio, "trace-sample-ratio", 1.0, "fraction of new root traces recorded, from 0 to 1")

	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if cfg.dbDSN == "" {
		cfg.dbDSN = os.Getenv(dsnEnv)
	}
	if cfg.natsURL == "" {
		cfg.natsURL = os.Getenv(natsEnv)
	}
	if cfg.otlpEndpoint == "" {
		// The flag wins. The env var is the fallback, so a deployment can set tracing
		// without changing the command line.
		cfg.otlpEndpoint = os.Getenv(otlpEnv)
	}
	return cfg, nil
}

// setupTracing installs the tracer for the payments service and returns the function
// that flushes its spans at exit. It is called right after the logger, so every
// span from this point on uses the global provider. A refused config is logged and
// the service runs without tracing: tracing must never stop the service from starting.
//
// Tracing is on only when an endpoint is set. The collector runs inside the cluster
// next to the service, so the connection is plaintext (Insecure).
func setupTracing(cfg config, logger *slog.Logger) func() {
	shutdown, err := telemetry.Setup(context.Background(), telemetry.Config{
		ServiceName: "payments",
		Endpoint:    cfg.otlpEndpoint,
		Insecure:    true,
		SampleRatio: cfg.traceSampleRatio,
	})
	switch {
	case err != nil:
		logger.Error("payments: tracing refused, running without tracing", "error", err)
	case cfg.otlpEndpoint == "":
		logger.Info("payments: tracing disabled")
	default:
		logger.Info("payments: tracing enabled", "endpoint", cfg.otlpEndpoint, "sample_ratio", cfg.traceSampleRatio)
	}

	// The flush uses its own context, not the signal context. By the time it runs,
	// the signal context is already cancelled, and a flush on it would drop every
	// queued span. The timeout keeps a dead collector from holding up the exit.
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), tracingFlushTimeout)
		defer cancel()
		if err := shutdown(ctx); err != nil {
			logger.Warn("payments: tracing flush failed", "error", err)
		}
	}
}

// run starts the service and blocks until ctx is done or the gRPC server fails.
// It checks the config, connects to Postgres and pings it, registers the gRPC
// services, and starts the sweeper. On shutdown it stops the gRPC server, waits
// for the sweeper, and closes the pool.
//
// Startup fails fast: a database that cannot be reached within pingTimeout is
// an error, so the process exits 1 and an orchestrator can restart it.
//
// Shutdown order matters. The gRPC server stops first, so no new write can
// start. The sweeper is cancelled next and awaited, so no hold is half expired
// when the pool closes. The pool is closed last by the defer.
func run(ctx context.Context, cfg config, logger *slog.Logger) error {
	if cfg.dbDSN == "" {
		return fmt.Errorf("no database DSN: set -db-dsn or %s", dsnEnv)
	}
	// The intervals and the batch must be positive. The sweeper would catch a
	// bad value later, but failing here gives the error at startup, not in a log
	// line each pass.
	if cfg.keyTTL <= 0 || cfg.sweepInterval <= 0 || cfg.sweepBatch <= 0 ||
		cfg.publishInterval <= 0 || cfg.publishBatch <= 0 {
		return errors.New("key-ttl, sweep-interval, sweep-batch, publish-interval and publish-batch must be positive")
	}
	if cfg.natsURL == "" {
		return errors.New("nats-url is required (flag or $" + natsEnv + ")")
	}

	// pgxpool.New does not connect yet. The Ping below is the real check, with
	// its own short timeout.
	pool, err := pgxpool.New(ctx, cfg.dbDSN)
	if err != nil {
		return fmt.Errorf("payments: open database pool: %w", err)
	}
	defer pool.Close()

	pingCtx, cancelPing := context.WithTimeout(ctx, pingTimeout)
	err = pool.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("payments: database not reachable: %w", err)
	}
	logger.Info("payments: database reachable")

	// NATS is required, not optional. Without it the outbox fills up and no
	// other service hears about payments, which breaks S6. Failing at start
	// is better than failing quietly later. Drain on exit flushes anything
	// still buffered before the connection closes.
	nc, err := nats.Connect(cfg.natsURL, nats.Name("payments"))
	if err != nil {
		return fmt.Errorf("payments: connect nats %s: %w", cfg.natsURL, err)
	}
	defer func() {
		if err := nc.Drain(); err != nil {
			logger.Error("payments: nats drain", "error", err)
		}
	}()
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("payments: jetstream: %w", err)
	}

	// The service owns its stream. CreateOrUpdate is idempotent, so every
	// replica can run it at start. File storage keeps events across broker
	// restarts. The duplicate window is how long JetStream remembers a
	// Nats-Msg-Id, which is the broker-side half of S6b for re-sends after a
	// publisher crash.
	streamCtx, streamCancel := context.WithTimeout(ctx, pingTimeout)
	defer streamCancel()
	_, err = js.CreateOrUpdateStream(streamCtx, jetstream.StreamConfig{
		Name:       cfg.streamName,
		Subjects:   []string{eventSubjects},
		Storage:    jetstream.FileStorage,
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		return fmt.Errorf("payments: ensure stream %s: %w", cfg.streamName, err)
	}
	logger.Info("payments: nats ready", "url", cfg.natsURL, "stream", cfg.streamName)

	// runCtx is the context the sweeper and the serve loop share. It is
	// cancelled on a signal (through ctx) and also when Serve fails, so the
	// sweeper never runs after the process has decided to exit.
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	svc := payments.NewService(pool, cfg.keyTTL)
	// One heartbeat per background loop (internal/health). The limits cover the
	// loop interval plus the longest pass.
	monitor := liveness.NewMonitor()
	sweeperBeat := monitor.Register("hold-sweeper", liveness.MaxAge(cfg.sweepInterval, pingTimeout))
	publisherBeat := monitor.Register("outbox-publisher", liveness.MaxAge(cfg.publishInterval, pingTimeout))

	sweeper := payments.NewSweeper(pool, cfg.sweepBatch, logger).WithHeartbeat(sweeperBeat)
	publisher := outbox.NewPublisher(pool, outbox.NewJetStreamSink(js), cfg.publishBatch, logger).
		WithHeartbeat(publisherBeat)

	gs := grpc.NewServer(telemetry.ServerOptions()...)
	paymentsv1.RegisterPaymentsServiceServer(gs, payments.NewServer(svc, pool))

	// Health: the empty name is the whole-server status, and the service name
	// is the status of PaymentsService. Both start SERVING, and Shutdown below
	// flips them to NOT_SERVING before the server stops, so a load balancer
	// drains the instance first.
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus(paymentsv1.PaymentsService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	// Liveness: the kubelet liveness probe asks for liveness.LivenessService,
	// which WatchGRPC keeps NOT_SERVING while any loop heartbeat is stale
	// (internal/health). The readiness probe keeps asking for "".
	go monitor.WatchGRPC(runCtx, hs, livenessCheckEvery, func(err error) {
		if err != nil {
			logger.Error("payments: not live, the liveness probe will restart the pod", "error", err)
		} else {
			logger.Info("payments: live again")
		}
	})

	// Reflection lets grpcurl and similar tools list the services. It is cheap
	// and read-only, so it stays on in every environment.
	reflection.Register(gs)

	lis, err := net.Listen("tcp", cfg.grpcAddr)
	if err != nil {
		return fmt.Errorf("payments: listen on %s: %w", cfg.grpcAddr, err)
	}

	// serveErr has room for one value, so the goroutine can always send and
	// exit, even when nobody reads the channel any more.
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- gs.Serve(lis)
	}()
	logger.Info("payments: listening", "addr", lis.Addr().String())

	// The sweeper and publisher loops run with runCtx. A WaitGroup lets the
	// shutdown path wait until both have returned, so the process does not
	// exit with a pass half done.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := sweeper.Run(runCtx, cfg.sweepInterval); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("payments: sweeper stopped", "error", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := publisher.Run(runCtx, cfg.publishInterval); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("payments: publisher stopped", "error", err)
		}
	}()

	// Wait for a signal or for Serve to fail. If Serve ends on its own, that is
	// an error: nothing else would stop the process from running without a
	// listener.
	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("payments: shutdown requested")
	case err := <-serveErr:
		// Serve returns nil only after Stop or GracefulStop, and neither has
		// run yet, so a nil here is unexpected and is reported as an error too.
		if err == nil {
			runErr = errors.New("payments: grpc server stopped without error")
		} else {
			runErr = fmt.Errorf("payments: grpc serve: %w", err)
		}
	}

	// Stop accepting new requests first, so no new write starts. Then give
	// in-flight RPCs up to stopTimeout to finish with GracefulStop. After that,
	// Stop cuts them off, so a stuck client cannot hold the process open.
	hs.Shutdown()
	stopped := make(chan struct{})
	go func() {
		gs.GracefulStop()
		close(stopped)
	}()
	timer := time.NewTimer(stopTimeout)
	select {
	case <-stopped:
		timer.Stop()
	case <-timer.C:
		logger.Warn("payments: graceful stop timed out, forcing stop", "timeout", stopTimeout.String())
		gs.Stop()
		<-stopped
	}

	// Cancel the sweeper and publisher and wait for them. This is safe even when the shutdown
	// came from a signal, because cancel is a no-op after ctx is done.
	cancel()
	wg.Wait()

	if runErr != nil {
		return runErr
	}
	logger.Info("payments: stopped cleanly")
	return nil
}
