// Command claims runs the claims gRPC service. It connects to Postgres, serves
// the ClaimsService API with the gRPC health and reflection services, runs the
// idempotency key sweeper (rule S1), and runs the outbox publisher that moves
// committed events to NATS JetStream (S5, S6). It shuts down cleanly on SIGINT
// or SIGTERM.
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

	"github.com/wonbyte/signa/internal/claims"
	"github.com/wonbyte/signa/internal/idempotency"
	"github.com/wonbyte/signa/internal/outbox"
	claimsv1 "github.com/wonbyte/signa/internal/pb/claims/v1"
	"github.com/wonbyte/signa/internal/telemetry"
)

// dsnEnv is the environment variable that holds the database DSN when the
// -db-dsn flag is not given. The DSN carries a password, so it is read from the
// environment and not put in the flag default, which would print in -help.
const dsnEnv = "CLAIMS_DB_DSN"

// pingTimeout bounds the startup database check. A database that does not
// answer in this time is treated as unreachable and the process exits.
const pingTimeout = 5 * time.Second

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
	// keySweepInterval is the time between two idempotency key sweeper passes.
	keySweepInterval time.Duration
	// natsURL is the NATS server the outbox publisher sends to (S6).
	natsURL string
	// streamName is the JetStream stream that holds claims.> subjects.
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

// eventSubjects is the subject filter of the claims stream. Every event the
// service enqueues uses a claims.* topic, so one wildcard covers them all.
const eventSubjects = "claims.>"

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
		fmt.Fprintln(os.Stderr, "claims:", err)
		os.Exit(1)
	}

	// The JSON handler writes to stdout, one object per line, which is what a
	// log shipper expects. slog.SetDefault makes this logger the one used by the
	// claims package for its own error logs.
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
		logger.Error("claims: exiting", "error", runErr)
		// os.Exit skips defers, so stop is not run by defer here. The process
		// ends right after, which releases the signal registration too.
		os.Exit(1)
	}
}

// parseFlags reads the command line into a config. It uses the standard flag
// package. The output of -help and of a bad flag goes to out. The DSN falls
// back to the CLAIMS_DB_DSN environment variable when -db-dsn is not given.
func parseFlags(args []string, out io.Writer) (config, error) {
	fs := flag.NewFlagSet("claims", flag.ContinueOnError)
	fs.SetOutput(out)

	var cfg config
	fs.StringVar(&cfg.grpcAddr, "grpc-addr", ":50052", "gRPC listen address")
	fs.StringVar(&cfg.dbDSN, "db-dsn", "", "Postgres DSN (default: $"+dsnEnv+")")
	fs.DurationVar(&cfg.keyTTL, "key-ttl", 24*time.Hour, "how long a finished idempotency key is kept")
	fs.DurationVar(&cfg.keySweepInterval, "key-sweep-interval", time.Minute, "time between idempotency key sweeper passes")
	fs.StringVar(&cfg.natsURL, "nats-url", "", "NATS server URL (default: $"+natsEnv+")")
	fs.StringVar(&cfg.streamName, "stream", "CLAIMS", "JetStream stream that stores claims.> events")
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

// setupTracing installs the tracer for the claims service and returns the function
// that flushes its spans at exit. It is called right after the logger, so every
// span from this point on uses the global provider. A refused config is logged and
// the service runs without tracing: tracing must never stop the service from starting.
//
// Tracing is on only when an endpoint is set. The collector runs inside the cluster
// next to the service, so the connection is plaintext (Insecure).
func setupTracing(cfg config, logger *slog.Logger) func() {
	shutdown, err := telemetry.Setup(context.Background(), telemetry.Config{
		ServiceName: "claims",
		Endpoint:    cfg.otlpEndpoint,
		Insecure:    true,
		SampleRatio: cfg.traceSampleRatio,
	})
	switch {
	case err != nil:
		logger.Error("claims: tracing refused, running without tracing", "error", err)
	case cfg.otlpEndpoint == "":
		logger.Info("claims: tracing disabled")
	default:
		logger.Info("claims: tracing enabled", "endpoint", cfg.otlpEndpoint, "sample_ratio", cfg.traceSampleRatio)
	}

	// The flush uses its own context, not the signal context. By the time it runs,
	// the signal context is already cancelled, and a flush on it would drop every
	// queued span. The timeout keeps a dead collector from holding up the exit.
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), tracingFlushTimeout)
		defer cancel()
		if err := shutdown(ctx); err != nil {
			logger.Warn("claims: tracing flush failed", "error", err)
		}
	}
}

// run starts the service and blocks until ctx is done or the gRPC server fails.
// It checks the config, connects to Postgres and pings it, connects to NATS and
// ensures the stream, registers the gRPC services, and starts the key sweeper
// and the outbox publisher. On shutdown it stops the gRPC server, waits for both
// loops, and closes the pool.
//
// Startup fails fast: a database that cannot be reached within pingTimeout is
// an error, so the process exits 1 and an orchestrator can restart it.
//
// Shutdown order matters. The gRPC server stops first, so no new write can
// start. The loops are cancelled next and awaited, so no pass is half done when
// the pool closes. The pool is closed last by the defer.
func run(ctx context.Context, cfg config, logger *slog.Logger) error {
	if cfg.dbDSN == "" {
		return fmt.Errorf("no database DSN: set -db-dsn or %s", dsnEnv)
	}
	// The intervals and the batch must be positive. The loops would catch a bad
	// value later, but failing here gives the error at startup, not in a log
	// line each pass.
	if cfg.keyTTL <= 0 || cfg.keySweepInterval <= 0 ||
		cfg.publishInterval <= 0 || cfg.publishBatch <= 0 {
		return errors.New("key-ttl, key-sweep-interval, publish-interval and publish-batch must be positive")
	}
	if cfg.natsURL == "" {
		return errors.New("nats-url is required (flag or $" + natsEnv + ")")
	}

	// pgxpool.New does not connect yet. The Ping below is the real check, with
	// its own short timeout.
	pool, err := pgxpool.New(ctx, cfg.dbDSN)
	if err != nil {
		return fmt.Errorf("claims: open database pool: %w", err)
	}
	defer pool.Close()

	pingCtx, cancelPing := context.WithTimeout(ctx, pingTimeout)
	err = pool.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("claims: database not reachable: %w", err)
	}
	logger.Info("claims: database reachable")

	// NATS is required, not optional. Without it the outbox fills up and no
	// other service hears about claims, which breaks S6. Failing at start is
	// better than failing quietly later. Drain on exit flushes anything still
	// buffered before the connection closes.
	nc, err := nats.Connect(cfg.natsURL, nats.Name("claims"))
	if err != nil {
		return fmt.Errorf("claims: connect nats %s: %w", cfg.natsURL, err)
	}
	defer func() {
		if err := nc.Drain(); err != nil {
			logger.Error("claims: nats drain", "error", err)
		}
	}()
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("claims: jetstream: %w", err)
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
		return fmt.Errorf("claims: ensure stream %s: %w", cfg.streamName, err)
	}
	logger.Info("claims: nats ready", "url", cfg.natsURL, "stream", cfg.streamName)

	// runCtx is the context the sweeper and the publisher share. It is
	// cancelled on a signal (through ctx) and also when Serve fails, so the
	// loops never run after the process has decided to exit.
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	svc := claims.NewService(pool, cfg.keyTTL)
	publisher := outbox.NewPublisher(pool, outbox.NewJetStreamSink(js), cfg.publishBatch, logger)

	gs := grpc.NewServer(telemetry.ServerOptions()...)
	claimsv1.RegisterClaimsServiceServer(gs, claims.NewServer(svc, pool))

	// Health: the empty name is the whole-server status, and the service name
	// is the status of ClaimsService. Both start SERVING, and Shutdown below
	// flips them to NOT_SERVING before the server stops, so a load balancer
	// drains the instance first.
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus(claimsv1.ClaimsService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)

	// Reflection lets grpcurl and similar tools list the services. It is cheap
	// and read-only, so it stays on in every environment.
	reflection.Register(gs)

	lis, err := net.Listen("tcp", cfg.grpcAddr)
	if err != nil {
		return fmt.Errorf("claims: listen on %s: %w", cfg.grpcAddr, err)
	}

	// serveErr has room for one value, so the goroutine can always send and
	// exit, even when nobody reads the channel any more.
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- gs.Serve(lis)
	}()
	logger.Info("claims: listening", "addr", lis.Addr().String())

	// The key sweeper and publisher loops run with runCtx. A WaitGroup lets the
	// shutdown path wait until both have returned, so the process does not exit
	// with a pass half done.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := runKeySweeper(runCtx, pool, cfg.keySweepInterval, logger); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("claims: key sweeper stopped", "error", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := publisher.Run(runCtx, cfg.publishInterval); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("claims: publisher stopped", "error", err)
		}
	}()

	// Wait for a signal or for Serve to fail. If Serve ends on its own, that is
	// an error: nothing else would stop the process from running without a
	// listener.
	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("claims: shutdown requested")
	case err := <-serveErr:
		// Serve returns nil only after Stop or GracefulStop, and neither has
		// run yet, so a nil here is unexpected and is reported as an error too.
		if err == nil {
			runErr = errors.New("claims: grpc server stopped without error")
		} else {
			runErr = fmt.Errorf("claims: grpc serve: %w", err)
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
		logger.Warn("claims: graceful stop timed out, forcing stop", "timeout", stopTimeout.String())
		gs.Stop()
		<-stopped
	}

	// Cancel the sweeper and publisher and wait for them. This is safe even when
	// the shutdown came from a signal, because cancel is a no-op after ctx is done.
	cancel()
	wg.Wait()

	if runErr != nil {
		return runErr
	}
	logger.Info("claims: stopped cleanly")
	return nil
}

// runKeySweeper runs sweepKeysOnce right away and then once per interval until
// ctx is done. It is the claims counterpart of the payments sweeper loop, with
// only the idempotency key step, because claims has no holds to expire. It
// returns ctx.Err() when ctx ends, and an error only for a bad interval.
//
// A failed pass is logged inside sweepKeysOnce and the loop goes on, so one
// transient database error does not stop key cleanup for good.
func runKeySweeper(ctx context.Context, pool *pgxpool.Pool, interval time.Duration, logger *slog.Logger) error {
	if interval <= 0 {
		return fmt.Errorf("claims.runKeySweeper: interval must be positive, got %s", interval)
	}

	// A ticker fires at a fixed rate. A slow pass does not make the next pass
	// start late in a burst; the ticker drops the missed tick.
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		// Check before the pass so a context that is already done does not start
		// new work.
		if err := ctx.Err(); err != nil {
			return err
		}
		sweepKeysOnce(ctx, pool, logger)

		// Wait for the next tick or for shutdown. Either way the loop top checks
		// ctx again.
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
// clock as the expires_at values that the claim wrote (design fact 7).
//
// Errors are logged, not returned, because the loop keeps going. An error
// caused by a cancelled ctx is not logged, so a normal shutdown stays quiet.
func sweepKeysOnce(ctx context.Context, pool *pgxpool.Pool, logger *slog.Logger) {
	now, err := dbNow(ctx, pool)
	if err != nil {
		if ctx.Err() == nil {
			logger.ErrorContext(ctx, "claims: read database clock failed", "error", err)
		}
		return
	}
	deleted, err := idempotency.DeleteExpired(ctx, pool, now)
	if err != nil {
		if ctx.Err() == nil {
			logger.ErrorContext(ctx, "claims: delete expired idempotency keys failed", "error", err)
		}
		return
	}
	if deleted > 0 {
		logger.InfoContext(ctx, "claims: deleted idempotency keys", "count", deleted)
	}
}

// dbNow reads the current time from Postgres with SELECT now(). It uses the
// database clock so that the sweep and the expires_at values agree (design fact
// 7). The db argument is any pool or transaction that satisfies idempotency.DBTX.
func dbNow(ctx context.Context, db idempotency.DBTX) (time.Time, error) {
	var now time.Time
	if err := db.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("claims.dbNow: %w", err)
	}
	return now, nil
}
