// Command remittance runs the remittance gRPC service. It connects to Postgres
// and NATS JetStream, serves the RemittanceService API with the gRPC health and
// reflection services, and runs four background loops: the idempotency key
// sweeper (S1), the outbox publisher that moves committed events to NATS (S5,
// S6), the consumer that applies claims events from the CLAIMS stream (S6b), and
// the adjust job that takes money back after a reversal (S10b). It shuts down
// cleanly on SIGINT or SIGTERM.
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

	"github.com/wonbyte/signa/internal/idempotency"
	"github.com/wonbyte/signa/internal/outbox"
	remittancev1 "github.com/wonbyte/signa/internal/pb/remittance/v1"
	"github.com/wonbyte/signa/internal/remittance"
	"github.com/wonbyte/signa/internal/telemetry"
)

// dsnEnv is the environment variable that holds the database DSN when the
// -db-dsn flag is not given. The DSN carries a password, so it is read from the
// environment and not put in the flag default, which would print in -help.
const dsnEnv = "REMITTANCE_DB_DSN"

// natsEnv is the environment variable read when -nats-url is not given.
const natsEnv = "NATS_URL"

// otlpEnv is the environment variable read when -otlp-endpoint is not given. It
// holds the OTLP collector as host:port. Empty leaves tracing off.
const otlpEnv = "OTEL_EXPORTER_OTLP_ENDPOINT"

// tracingFlushTimeout bounds the span flush at exit. Spans still queued after it
// are dropped, so a dead collector cannot hold the process open.
const tracingFlushTimeout = 5 * time.Second

// pingTimeout bounds the startup checks (database ping, stream setup). A
// dependency that does not answer in this time is treated as unreachable and the
// process exits.
const pingTimeout = 5 * time.Second

// stopTimeout bounds the graceful stop. After it, in-flight RPCs are cut off
// with Stop so the process cannot hang on a stuck client.
const stopTimeout = 10 * time.Second

// ownSubjects is the subject filter of the remittance outbox stream. Every event
// the service enqueues uses a remittance.* topic, so one wildcard covers them.
const ownSubjects = "remittance.>"

// config holds the settings from the command line. Each field maps to one flag.
type config struct {
	// grpcAddr is the TCP address the gRPC server listens on.
	grpcAddr string
	// dbDSN is the Postgres connection string.
	dbDSN string
	// keyTTL is how long a finished idempotency key is kept (S1).
	keyTTL time.Duration
	// keySweepInterval is the time between two idempotency key sweeper passes.
	keySweepInterval time.Duration
	// natsURL is the NATS server used for the outbox and the consumer.
	natsURL string
	// stream is the JetStream stream this service creates for its own events.
	stream string
	// claimsStream is the JetStream stream this service CONSUMES. It is created by
	// the claims service and only verified here, never created.
	claimsStream string
	// consumerName is the durable consumer name on the claims stream. It is also
	// the consumer column of the inbox table (S6b).
	consumerName string
	// consumeBatch is the most messages one consumer fetch asks for.
	consumeBatch int
	// publishInterval is the time between two outbox publisher passes.
	publishInterval time.Duration
	// publishBatch is the most outbox rows one publisher pass sends.
	publishBatch int
	// adjustInterval is the time between two adjust job passes (S10b).
	adjustInterval time.Duration
	// adjustBatch is the most claims one adjust pass settles.
	adjustBatch int
	// otlpEndpoint is the OTLP collector host:port. Empty means tracing is off.
	otlpEndpoint string
	// traceSampleRatio is the fraction of new root traces that are recorded, from 0 to 1.
	traceSampleRatio float64
}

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
		fmt.Fprintln(os.Stderr, "remittance:", err)
		os.Exit(1)
	}

	// The JSON handler writes to stdout, one object per line, which is what a log
	// shipper expects. slog.SetDefault makes this logger the one used by the
	// remittance package for its own error logs.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	// Tracing is set up right after the logger, so every span uses the global
	// provider from here on. flushTracing runs once run has returned, before exit.
	flushTracing := setupTracing(cfg, logger)

	// NotifyContext cancels ctx on the first SIGINT or SIGTERM. The shutdown path
	// in run then runs once, and the stop function releases the signal
	// registration.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runErr := run(ctx, cfg, logger)
	// Flush the queued spans before exiting. run has returned, so every request and
	// loop span has ended. This runs before os.Exit, which skips defers.
	flushTracing()
	if runErr != nil {
		logger.Error("remittance: exiting", "error", runErr)
		// os.Exit skips defers, so stop is not run by defer here. The process ends
		// right after, which releases the signal registration too.
		os.Exit(1)
	}
}

// parseFlags reads the command line into a config. It uses the standard flag
// package. The output of -help and of a bad flag goes to out. The DSN and the
// NATS URL fall back to their environment variables when their flags are not
// given.
func parseFlags(args []string, out io.Writer) (config, error) {
	fs := flag.NewFlagSet("remittance", flag.ContinueOnError)
	fs.SetOutput(out)

	var cfg config
	fs.StringVar(&cfg.grpcAddr, "grpc-addr", ":50053", "gRPC listen address")
	fs.StringVar(&cfg.dbDSN, "db-dsn", "", "Postgres DSN (default: $"+dsnEnv+")")
	fs.DurationVar(&cfg.keyTTL, "key-ttl", 24*time.Hour, "how long a finished idempotency key is kept")
	fs.DurationVar(&cfg.keySweepInterval, "key-sweep-interval", time.Minute, "time between idempotency key sweeper passes")
	fs.StringVar(&cfg.natsURL, "nats-url", "", "NATS server URL (default: $"+natsEnv+")")
	fs.StringVar(&cfg.stream, "stream", "REMITTANCE", "JetStream stream this service creates for its own remittance.> events")
	fs.StringVar(&cfg.claimsStream, "claims-stream", "CLAIMS", "JetStream stream of the claims service this service consumes (must already exist)")
	fs.StringVar(&cfg.consumerName, "consumer-name", "remittance", "durable consumer name on the claims stream")
	fs.IntVar(&cfg.consumeBatch, "consume-batch", 50, "most messages one consumer fetch asks for")
	fs.DurationVar(&cfg.publishInterval, "publish-interval", time.Second, "time between outbox publisher passes")
	fs.IntVar(&cfg.publishBatch, "publish-batch", 100, "most outbox rows one publisher pass sends")
	fs.DurationVar(&cfg.adjustInterval, "adjust-interval", 5*time.Second, "time between adjust job passes")
	fs.IntVar(&cfg.adjustBatch, "adjust-batch", 100, "most claims one adjust pass settles")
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

// setupTracing installs the tracer for the remittance service and returns the function
// that flushes its spans at exit. It is called right after the logger, so every
// span from this point on uses the global provider. A refused config is logged and
// the service runs without tracing: tracing must never stop the service from starting.
//
// Tracing is on only when an endpoint is set. The collector runs inside the cluster
// next to the service, so the connection is plaintext (Insecure).
func setupTracing(cfg config, logger *slog.Logger) func() {
	shutdown, err := telemetry.Setup(context.Background(), telemetry.Config{
		ServiceName: "remittance",
		Endpoint:    cfg.otlpEndpoint,
		Insecure:    true,
		SampleRatio: cfg.traceSampleRatio,
	})
	switch {
	case err != nil:
		logger.Error("remittance: tracing refused, running without tracing", "error", err)
	case cfg.otlpEndpoint == "":
		logger.Info("remittance: tracing disabled")
	default:
		logger.Info("remittance: tracing enabled", "endpoint", cfg.otlpEndpoint, "sample_ratio", cfg.traceSampleRatio)
	}

	// The flush uses its own context, not the signal context. By the time it runs,
	// the signal context is already cancelled, and a flush on it would drop every
	// queued span. The timeout keeps a dead collector from holding up the exit.
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), tracingFlushTimeout)
		defer cancel()
		if err := shutdown(ctx); err != nil {
			logger.Warn("remittance: tracing flush failed", "error", err)
		}
	}
}

// run starts the service and blocks until ctx is done or the gRPC server fails.
// It checks the config, connects to Postgres and pings it, connects to NATS,
// verifies the claims stream exists, ensures its own stream, registers the gRPC
// services, and starts the four loops. On shutdown it stops the gRPC server,
// waits for the loops, and closes the pool and the NATS connection.
//
// Startup fails fast: a database that cannot be reached, or a claims stream that
// does not exist, is an error, so the process exits 1 with a clear log line and
// an orchestrator can restart it.
//
// Shutdown order matters. The gRPC server stops first, so no new write can
// start. The loops are cancelled next and awaited, so no pass is half done when
// the pool closes. The pool and the NATS connection are closed last by defer.
func run(ctx context.Context, cfg config, logger *slog.Logger) error {
	if cfg.dbDSN == "" {
		return fmt.Errorf("no database DSN: set -db-dsn or %s", dsnEnv)
	}
	// The intervals and the batches must be positive. The loops would catch a bad
	// value later, but failing here gives the error at startup, not in a log line
	// each pass.
	if cfg.keyTTL <= 0 || cfg.keySweepInterval <= 0 ||
		cfg.publishInterval <= 0 || cfg.publishBatch <= 0 ||
		cfg.adjustInterval <= 0 || cfg.adjustBatch <= 0 || cfg.consumeBatch <= 0 {
		return errors.New("key-ttl, key-sweep-interval, publish-interval, publish-batch, adjust-interval, adjust-batch and consume-batch must be positive")
	}
	if cfg.natsURL == "" {
		return errors.New("nats-url is required (flag or $" + natsEnv + ")")
	}
	if cfg.claimsStream == "" || cfg.consumerName == "" {
		return errors.New("claims-stream and consumer-name must not be empty")
	}

	// pgxpool.New does not connect yet. The Ping below is the real check, with its
	// own short timeout.
	pool, err := pgxpool.New(ctx, cfg.dbDSN)
	if err != nil {
		return fmt.Errorf("remittance: open database pool: %w", err)
	}
	defer pool.Close()

	pingCtx, cancelPing := context.WithTimeout(ctx, pingTimeout)
	err = pool.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("remittance: database not reachable: %w", err)
	}
	logger.Info("remittance: database reachable")

	// NATS is required, not optional. Without it the outbox fills up and the
	// consumer cannot learn about claims, which breaks S6. Drain on exit flushes
	// anything still buffered before the connection closes.
	nc, err := nats.Connect(cfg.natsURL, nats.Name("remittance"))
	if err != nil {
		return fmt.Errorf("remittance: connect nats %s: %w", cfg.natsURL, err)
	}
	defer func() {
		if err := nc.Drain(); err != nil {
			logger.Error("remittance: nats drain", "error", err)
		}
	}()
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("remittance: jetstream: %w", err)
	}

	// The claims stream is an input owned by the claims service. It must exist
	// already. This service never creates it: creating it here with other settings
	// would change the stream the claims service writes to. Looking it up with
	// Stream is the check; it fails when the name is wrong. The check runs before
	// this service creates its own stream, so a bad flag leaves nothing behind.
	claimsCtx, claimsCancel := context.WithTimeout(ctx, pingTimeout)
	_, err = js.Stream(claimsCtx, cfg.claimsStream)
	claimsCancel()
	if err != nil {
		return fmt.Errorf("remittance: claims stream %q not found or not readable (the claims service must create it first): %w", cfg.claimsStream, err)
	}

	// This service owns its own outbox stream. CreateOrUpdate is idempotent, so
	// every replica can run it at start. File storage keeps events across broker
	// restarts. The duplicate window is how long JetStream remembers a Nats-Msg-Id,
	// which is the broker-side half of S6b for re-sends after a publisher crash.
	streamCtx, streamCancel := context.WithTimeout(ctx, pingTimeout)
	_, err = js.CreateOrUpdateStream(streamCtx, jetstream.StreamConfig{
		Name:       cfg.stream,
		Subjects:   []string{ownSubjects},
		Storage:    jetstream.FileStorage,
		Duplicates: 2 * time.Minute,
	})
	streamCancel()
	if err != nil {
		return fmt.Errorf("remittance: ensure stream %s: %w", cfg.stream, err)
	}
	logger.Info("remittance: nats ready", "url", cfg.natsURL, "stream", cfg.stream, "claims_stream", cfg.claimsStream)

	// runCtx is the context the loops share. It is cancelled on a signal (through
	// ctx) and also when Serve fails, so the loops never run after the process has
	// decided to exit.
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	svc := remittance.NewService(pool, cfg.keyTTL)
	publisher := outbox.NewPublisher(pool, outbox.NewJetStreamSink(js), cfg.publishBatch, logger)
	consumer := remittance.NewConsumer(pool, js, cfg.claimsStream, cfg.consumerName, logger)
	adjuster := remittance.NewAdjuster(pool, cfg.adjustBatch, logger)

	gs := grpc.NewServer(telemetry.ServerOptions()...)
	remittancev1.RegisterRemittanceServiceServer(gs, remittance.NewServer(svc, pool))

	// Health: the empty name is the whole-server status, and the service name is
	// the status of RemittanceService. Both start SERVING, and the shutdown below
	// flips them to NOT_SERVING before the server stops, so a load balancer drains
	// the instance first.
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus(remittancev1.RemittanceService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)

	// Reflection lets grpcurl and similar tools list the services. It is cheap and
	// read-only, so it stays on in every environment.
	reflection.Register(gs)

	lis, err := net.Listen("tcp", cfg.grpcAddr)
	if err != nil {
		return fmt.Errorf("remittance: listen on %s: %w", cfg.grpcAddr, err)
	}

	// serveErr has room for one value, so the goroutine can always send and exit,
	// even when nobody reads the channel any more.
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- gs.Serve(lis)
	}()
	logger.Info("remittance: listening", "addr", lis.Addr().String())

	// The four loops run with runCtx. A WaitGroup lets the shutdown path wait
	// until all of them have returned, so the process does not exit with a pass
	// half done.
	var wg sync.WaitGroup
	wg.Add(4)

	// loopErr receives the first background loop that stops on its own. A
	// remittance process without its consumer would keep serving reads while
	// falling silently behind the claims stream (S6 liveness). Failing fast
	// lets the orchestrator restart it. The channel has room for every loop so
	// no goroutine blocks on send after the first failure was read.
	loopErr := make(chan error, 4)
	loop := func(name string, run func() error) {
		defer wg.Done()
		if err := run(); err != nil && !errors.Is(err, context.Canceled) {
			loopErr <- fmt.Errorf("remittance: %s stopped: %w", name, err)
		}
	}
	go loop("key sweeper", func() error { return runKeySweeper(runCtx, pool, cfg.keySweepInterval, logger) })
	go loop("publisher", func() error { return publisher.Run(runCtx, cfg.publishInterval) })
	go loop("consumer", func() error { return consumer.Run(runCtx, cfg.consumeBatch) })
	go loop("adjuster", func() error { return adjuster.Run(runCtx, cfg.adjustInterval) })

	// Wait for a signal or for Serve to fail. If Serve ends on its own, that is an
	// error: nothing else would stop the process from running without a listener.
	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("remittance: shutdown requested")
	case err := <-loopErr:
		runErr = err
	case err := <-serveErr:
		// Serve returns nil only after Stop or GracefulStop, and neither has run
		// yet, so a nil here is unexpected and is reported as an error too.
		if err == nil {
			runErr = errors.New("remittance: grpc server stopped without error")
		} else {
			runErr = fmt.Errorf("remittance: grpc serve: %w", err)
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
		logger.Warn("remittance: graceful stop timed out, forcing stop", "timeout", stopTimeout.String())
		gs.Stop()
		<-stopped
	}

	// Cancel the loops and wait for them. This is safe even when the shutdown came
	// from a signal, because cancel is a no-op after ctx is done.
	cancel()
	wg.Wait()

	if runErr != nil {
		return runErr
	}
	logger.Info("remittance: stopped cleanly")
	return nil
}

// runKeySweeper runs sweepKeysOnce right away and then once per interval until
// ctx is done. It is the remittance counterpart of the claims sweeper loop, with
// only the idempotency key step. It returns ctx.Err() when ctx ends, and an error
// only for a bad interval.
//
// A failed pass is logged inside sweepKeysOnce and the loop goes on, so one
// transient database error does not stop key cleanup for good.
func runKeySweeper(ctx context.Context, pool *pgxpool.Pool, interval time.Duration, logger *slog.Logger) error {
	if interval <= 0 {
		return fmt.Errorf("remittance.runKeySweeper: interval must be positive, got %s", interval)
	}

	// A ticker fires at a fixed rate. A slow pass does not make the next pass start
	// late in a burst; the ticker drops the missed tick.
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		// Check before the pass so a context that is already done does not start new
		// work.
		if err := ctx.Err(); err != nil {
			return err
		}
		sweepKeysOnce(ctx, pool, logger)

		// Wait for the next tick or for shutdown. Either way the loop top checks ctx
		// again.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// sweepKeysOnce runs one key sweep pass. It reads the Postgres clock, then
// deletes finished idempotency keys whose expires_at is before that time. The
// clock comes from Postgres, not from Go, so the delete boundary uses the same
// clock as the expires_at values that the service wrote (design fact 7).
//
// Errors are logged, not returned, because the loop keeps going. An error caused
// by a cancelled ctx is not logged, so a normal shutdown stays quiet.
func sweepKeysOnce(ctx context.Context, pool *pgxpool.Pool, logger *slog.Logger) {
	now, err := dbNow(ctx, pool)
	if err != nil {
		if ctx.Err() == nil {
			logger.ErrorContext(ctx, "remittance: read database clock failed", "error", err)
		}
		return
	}
	deleted, err := idempotency.DeleteExpired(ctx, pool, now)
	if err != nil {
		if ctx.Err() == nil {
			logger.ErrorContext(ctx, "remittance: delete expired idempotency keys failed", "error", err)
		}
		return
	}
	if deleted > 0 {
		logger.InfoContext(ctx, "remittance: deleted idempotency keys", "count", deleted)
	}
}

// dbNow reads the current time from Postgres with SELECT now(). It uses the
// database clock so that the sweep and the expires_at values agree (design fact
// 7). The db argument is any pool or transaction that satisfies idempotency.DBTX.
func dbNow(ctx context.Context, db idempotency.DBTX) (time.Time, error) {
	var now time.Time
	if err := db.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("remittance.dbNow: %w", err)
	}
	return now, nil
}
