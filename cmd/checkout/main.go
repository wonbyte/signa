// Command checkout runs the checkout saga service. It connects to Postgres,
// dials the payments and claims gRPC services, serves the HTTP/JSON API for
// POST /v1/checkouts and GET /v1/checkouts/{id}, runs the saga runner that moves
// each checkout forward (S7), and runs the outbox publisher that moves committed
// events to NATS JetStream (S5, S6). It shuts down cleanly on SIGINT or SIGTERM.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/wonbyte/signa/internal/checkout"
	"github.com/wonbyte/signa/internal/health"
	"github.com/wonbyte/signa/internal/outbox"
	claimsv1 "github.com/wonbyte/signa/internal/pb/claims/v1"
	paymentsv1 "github.com/wonbyte/signa/internal/pb/payments/v1"
	"github.com/wonbyte/signa/internal/telemetry"
)

// dsnEnv is the environment variable that holds the database DSN when the
// -db-dsn flag is not given. The DSN carries a password, so it is read from the
// environment and not put in the flag default, which would print in -help.
const dsnEnv = "CHECKOUT_DB_DSN"

// natsEnv is the environment variable read when -nats-url is not given.
const natsEnv = "NATS_URL"

// otlpEnv is the environment variable read when -otlp-endpoint is not given. It
// holds the OTLP collector as host:port. Empty leaves tracing off.
const otlpEnv = "OTEL_EXPORTER_OTLP_ENDPOINT"

// tracingFlushTimeout bounds the span flush at exit. Spans still queued after it
// are dropped, so a dead collector cannot hold the process open.
const tracingFlushTimeout = 5 * time.Second

// paymentsEnv and claimsEnv are the environment variables read for the default
// downstream addresses. They are not secrets, so they can sit in the flag
// default, but the env var lets a deployment change them without a flag.
const (
	paymentsEnv = "PAYMENTS_ADDR"
	claimsEnv   = "CLAIMS_ADDR"
)

// eventSubjects is the subject filter of the checkout stream. Every event the
// saga enqueues uses a checkout.* topic, so one wildcard covers them all.
const eventSubjects = "checkout.>"

// pingTimeout bounds the startup database and NATS checks. A dependency that does
// not answer in this time is treated as unreachable and the process exits.
const pingTimeout = 5 * time.Second

// kickMaxSteps bounds one kick: the longest saga path is three forward steps,
// the abort, three undo steps and the finish.
const kickMaxSteps = 8

// stopTimeout bounds the graceful stop of the HTTP server. After it, open
// connections are cut off so the process cannot hang on a stuck client.
const stopTimeout = 10 * time.Second

// config holds the settings from the command line. Each field maps to one flag.
type config struct {
	// httpAddr is the TCP address the HTTP API listens on.
	httpAddr string
	// dbDSN is the Postgres connection string.
	dbDSN string
	// paymentsAddr is the host:port of the payments gRPC service.
	paymentsAddr string
	// claimsAddr is the host:port of the claims gRPC service.
	claimsAddr string
	// natsURL is the NATS server the outbox publisher sends to (S6).
	natsURL string
	// streamName is the JetStream stream that holds checkout.> subjects.
	streamName string
	// publishInterval is the time between two outbox publisher passes.
	publishInterval time.Duration
	// publishBatch is the most outbox rows one publisher pass sends.
	publishBatch int
	// runInterval is the time between two saga runner passes.
	runInterval time.Duration
	// runBatch is the most checkouts one runner pass advances.
	runBatch int
	// runParallel is the most checkouts one runner pass advances at the same
	// time. Each holds a database connection across a downstream call.
	runParallel int
	// callTimeout bounds one gRPC call to payments or claims. A call that does
	// not answer in time is an error the runner retries (S7).
	callTimeout time.Duration
	// sagaTimeout is the deadline of a new checkout. A saga still running past it
	// is compensated (Saga.tla Timeout).
	sagaTimeout time.Duration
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
		fmt.Fprintln(os.Stderr, "checkout:", err)
		os.Exit(1)
	}

	// The JSON handler writes to stdout, one object per line, which is what a
	// log shipper expects. slog.SetDefault makes this logger the one used by the
	// checkout package for its own logs.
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
		logger.Error("checkout: exiting", "error", runErr)
		// os.Exit skips defers, so stop is not run by defer here. The process
		// ends right after, which releases the signal registration too.
		os.Exit(1)
	}
}

// parseFlags reads the command line into a config. It uses the standard flag
// package. The output of -help and of a bad flag goes to out. The DSN and the
// NATS URL fall back to their environment variables when their flags are not
// given, and the downstream addresses default to the env vars and then to the
// local ports the other services use.
func parseFlags(args []string, out io.Writer) (config, error) {
	fs := flag.NewFlagSet("checkout", flag.ContinueOnError)
	fs.SetOutput(out)

	var cfg config
	fs.StringVar(&cfg.httpAddr, "http-addr", ":8080", "HTTP listen address for the checkout API")
	fs.StringVar(&cfg.dbDSN, "db-dsn", "", "Postgres DSN (default: $"+dsnEnv+")")
	fs.StringVar(&cfg.paymentsAddr, "payments-addr", envOr(paymentsEnv, "localhost:50051"), "payments gRPC address (default: $"+paymentsEnv+")")
	fs.StringVar(&cfg.claimsAddr, "claims-addr", envOr(claimsEnv, "localhost:50052"), "claims gRPC address (default: $"+claimsEnv+")")
	fs.StringVar(&cfg.natsURL, "nats-url", "", "NATS server URL (default: $"+natsEnv+")")
	fs.StringVar(&cfg.streamName, "stream", "CHECKOUT", "JetStream stream that stores checkout.> events")
	fs.DurationVar(&cfg.publishInterval, "publish-interval", time.Second, "time between outbox publisher passes")
	fs.IntVar(&cfg.publishBatch, "publish-batch", 100, "most outbox rows one publisher pass sends")
	fs.DurationVar(&cfg.runInterval, "run-interval", 500*time.Millisecond, "time between saga runner passes")
	fs.IntVar(&cfg.runBatch, "run-batch", 50, "most checkouts one runner pass advances")
	fs.IntVar(&cfg.runParallel, "run-parallel", 4, "most checkouts one runner pass advances at the same time")
	fs.DurationVar(&cfg.callTimeout, "call-timeout", 5*time.Second, "timeout for one gRPC call to payments or claims")
	fs.DurationVar(&cfg.sagaTimeout, "saga-timeout", 2*time.Minute, "deadline of a checkout; a saga still running past it is compensated")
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

// envOr returns the value of the environment variable key, or def when it is
// unset or empty. It keeps the flag defaults readable in -help output.
func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// setupTracing installs the tracer for the checkout service and returns the function
// that flushes its spans at exit. It is called right after the logger, so every
// span from this point on uses the global provider. A refused config is logged and
// the service runs without tracing: tracing must never stop the service from starting.
//
// Tracing is on only when an endpoint is set. The collector runs inside the cluster
// next to the service, so the connection is plaintext (Insecure).
func setupTracing(cfg config, logger *slog.Logger) func() {
	shutdown, err := telemetry.Setup(context.Background(), telemetry.Config{
		ServiceName: "checkout",
		Endpoint:    cfg.otlpEndpoint,
		Insecure:    true,
		SampleRatio: cfg.traceSampleRatio,
	})
	switch {
	case err != nil:
		logger.Error("checkout: tracing refused, running without tracing", "error", err)
	case cfg.otlpEndpoint == "":
		logger.Info("checkout: tracing disabled")
	default:
		logger.Info("checkout: tracing enabled", "endpoint", cfg.otlpEndpoint, "sample_ratio", cfg.traceSampleRatio)
	}

	// The flush uses its own context, not the signal context. By the time it runs,
	// the signal context is already cancelled, and a flush on it would drop every
	// queued span. The timeout keeps a dead collector from holding up the exit.
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), tracingFlushTimeout)
		defer cancel()
		if err := shutdown(ctx); err != nil {
			logger.Warn("checkout: tracing flush failed", "error", err)
		}
	}
}

// run starts the service and blocks until ctx is done or the HTTP server fails.
// It checks the config, connects to Postgres and NATS, dials the two gRPC
// services, starts the runner and the publisher, and serves the HTTP API. On
// shutdown it stops the HTTP server, stops the runner and publisher and waits
// for them, then closes the gRPC connections and the pool.
//
// Startup fails fast: a database or NATS server that cannot be reached within
// pingTimeout is an error, so the process exits 1 and an orchestrator can
// restart it.
//
// Shutdown order matters. The HTTP server stops first, so no new checkout is
// created. The runner, the publisher and the kicks are cancelled next and
// awaited, so no step is half done when the connections close. The connections and the pool are
// closed last, by the defers.
func run(ctx context.Context, cfg config, logger *slog.Logger) error {
	if cfg.dbDSN == "" {
		return fmt.Errorf("no database DSN: set -db-dsn or %s", dsnEnv)
	}
	// The intervals and the batches must be positive. The runner would catch a bad
	// value later, but failing here gives the error at startup, not in a log line
	// each pass.
	if cfg.publishInterval <= 0 || cfg.publishBatch <= 0 || cfg.runInterval <= 0 ||
		cfg.runBatch <= 0 || cfg.runParallel <= 0 || cfg.callTimeout <= 0 || cfg.sagaTimeout <= 0 {
		return errors.New("publish-interval, publish-batch, run-interval, run-batch, run-parallel, call-timeout and saga-timeout must be positive")
	}
	if cfg.natsURL == "" {
		return errors.New("nats-url is required (flag or $" + natsEnv + ")")
	}

	// pgxpool.New does not connect yet. The Ping below is the real check, with its
	// own short timeout.
	pool, err := pgxpool.New(ctx, cfg.dbDSN)
	if err != nil {
		return fmt.Errorf("checkout: open database pool: %w", err)
	}
	defer pool.Close()

	pingCtx, cancelPing := context.WithTimeout(ctx, pingTimeout)
	err = pool.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("checkout: database not reachable: %w", err)
	}
	logger.Info("checkout: database reachable")

	// NATS is required, not optional. Without it the outbox fills up and no other
	// service hears about checkouts. Failing at start is better than failing quietly
	// later. Drain on exit flushes anything still buffered before the connection
	// closes.
	nc, err := nats.Connect(cfg.natsURL, nats.Name("checkout"))
	if err != nil {
		return fmt.Errorf("checkout: connect nats %s: %w", cfg.natsURL, err)
	}
	defer func() {
		if err := nc.Drain(); err != nil {
			logger.Error("checkout: nats drain", "error", err)
		}
	}()
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("checkout: jetstream: %w", err)
	}

	// The service owns its stream. CreateOrUpdate is idempotent, so every replica can
	// run it at start. File storage keeps events across broker restarts. The
	// duplicate window is how long JetStream remembers a Nats-Msg-Id, which is the
	// broker-side half of S6b for re-sends after a publisher crash.
	streamCtx, streamCancel := context.WithTimeout(ctx, pingTimeout)
	defer streamCancel()
	_, err = js.CreateOrUpdateStream(streamCtx, jetstream.StreamConfig{
		Name:       cfg.streamName,
		Subjects:   []string{eventSubjects},
		Storage:    jetstream.FileStorage,
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		return fmt.Errorf("checkout: ensure stream %s: %w", cfg.streamName, err)
	}
	logger.Info("checkout: nats ready", "url", cfg.natsURL, "stream", cfg.streamName)

	// Dial the two downstream services. grpc.NewClient does no I/O, so these calls
	// cannot fail on an unreachable peer; each RPC does its own connect and retry.
	// Insecure transport is used because these are internal hops on a private
	// network, the same as the payments and claims binaries serve them.
	// dialOpts is shared by both clients. ClientOptions adds the tracing stats handler,
	// which sends the trace context with each call, so a checkout span has the payments
	// and claims spans beneath it.
	dialOpts := append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, telemetry.ClientOptions()...)
	payConn, err := grpc.NewClient(cfg.paymentsAddr, dialOpts...)
	if err != nil {
		return fmt.Errorf("checkout: dial payments %s: %w", cfg.paymentsAddr, err)
	}
	defer func() { _ = payConn.Close() }()
	claimConn, err := grpc.NewClient(cfg.claimsAddr, dialOpts...)
	if err != nil {
		return fmt.Errorf("checkout: dial claims %s: %w", cfg.claimsAddr, err)
	}
	defer func() { _ = claimConn.Close() }()

	clients := checkout.Clients{
		Payments: paymentsv1.NewPaymentsServiceClient(payConn),
		Claims:   claimsv1.NewClaimsServiceClient(claimConn),
	}

	// runCtx is the context the runner and the publisher share. It is cancelled on
	// a signal (through ctx) and also when the HTTP server fails, so the loops never
	// run after the process has decided to exit.
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Liveness: each background loop beats a heartbeat once per pass, and
	// GET /livez fails when one stops (spec/README.md, fairness assumptions).
	// A runner pass is bounded by about one callTimeout per saga in flight; a
	// publisher pass by one broker round trip per row.
	monitor := health.NewMonitor()
	runnerBeat := monitor.Register("saga-runner", health.MaxAge(cfg.runInterval, cfg.callTimeout))
	publisherBeat := monitor.Register("outbox-publisher", health.MaxAge(cfg.publishInterval, pingTimeout))

	runner := checkout.NewRunner(pool, clients, cfg.runBatch, cfg.callTimeout, logger).
		WithParallel(cfg.runParallel).WithHeartbeat(runnerBeat)
	publisher := outbox.NewPublisher(pool, outbox.NewJetStreamSink(js), cfg.publishBatch, logger).
		WithHeartbeat(publisherBeat)
	store := checkout.NewStore(pool)

	// The kick runs a new checkout right away, step after step, until it ends or
	// a call has an unknown outcome (then the runner retries it after the
	// backoff). Advance is the same code the runner uses, so a kicked saga and a
	// tick-driven saga cannot disagree. kickMaxSteps covers the longest path:
	// three forward steps, the abort, three undo steps and the finish. An error
	// is logged here, because the kick has no caller to return to.
	kick := func(ctx context.Context, id checkout.CheckoutID) {
		if _, err := runner.AdvanceUntilBlocked(ctx, id, kickMaxSteps); err != nil && ctx.Err() == nil {
			logger.Error("checkout: kick advance", "id", id.String(), "error", err)
		}
	}
	handler := checkout.NewHandler(store, kick, cfg.sagaTimeout, logger)
	// Kicks run under runCtx, so a shutdown cancels them with the runner.
	handler.BindKicks(runCtx)

	// The telemetry wrapper is the outermost layer. It starts the server span for each
	// request before the logging and recovery middleware in Routes run, so the span
	// covers the whole request and the logger can read its trace id.
	// /livez sits beside the API routes, outside the tracing wrapper, so the
	// kubelet's probe every few seconds does not make a trace each time.
	mux := http.NewServeMux()
	mux.Handle("GET /livez", monitor.Handler())
	mux.Handle("/", telemetry.HTTPHandler(handler.Routes()))
	httpSrv := &http.Server{
		Addr:              cfg.httpAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// Listen here, not inside ListenAndServe, so a bad address fails the start and
	// the log line shows the real bound address (useful with ":0").
	lis, err := net.Listen("tcp", cfg.httpAddr)
	if err != nil {
		return fmt.Errorf("checkout: listen on %s: %w", cfg.httpAddr, err)
	}

	// serveErr has room for one value, so the goroutine can always send and exit,
	// even when nobody reads the channel any more.
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- httpSrv.Serve(lis)
	}()
	logger.Info("checkout: listening", "addr", lis.Addr().String())

	// The runner and publisher loops run with runCtx. A WaitGroup lets the shutdown
	// path wait until both have returned, so the process does not exit with a pass
	// half done.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := runner.Run(runCtx, cfg.runInterval); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("checkout: runner stopped", "error", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := publisher.Run(runCtx, cfg.publishInterval); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("checkout: publisher stopped", "error", err)
		}
	}()

	// Wait for a signal or for the HTTP server to fail. If Serve ends on its own,
	// that is an error: nothing else would stop the process from running without a
	// listener.
	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("checkout: shutdown requested")
	case err := <-serveErr:
		// Serve returns nil only after Shutdown or Close, and neither has run yet, so
		// a nil here is unexpected and is reported as an error too.
		if err == nil || errors.Is(err, http.ErrServerClosed) {
			runErr = errors.New("checkout: http server stopped without error")
		} else {
			runErr = fmt.Errorf("checkout: http serve: %w", err)
		}
	}

	// Stop accepting new requests first, so no new checkout starts. Shutdown waits
	// for in-flight requests up to stopTimeout. After that, the context expires and
	// Shutdown returns, so a stuck client cannot hold the process open.
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), stopTimeout)
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("checkout: http shutdown timed out, forcing close", "timeout", stopTimeout.String(), "error", err)
		_ = httpSrv.Close()
	}
	cancelShutdown()

	// Cancel the runner, the publisher and the kicks, and wait for all of them
	// before the deferred closes of the gRPC connections and the pool run. A
	// kick cut off here leaves an unknown outcome, which the runner resolves
	// after the restart with the same key. This is safe even when the shutdown
	// came from a signal, because cancel is a no-op after ctx is done.
	cancel()
	wg.Wait()
	handler.WaitKicks()

	if runErr != nil {
		return runErr
	}
	logger.Info("checkout: stopped cleanly")
	return nil
}
