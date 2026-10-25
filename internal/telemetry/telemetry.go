// Package telemetry sets up OpenTelemetry tracing for the signa services.
//
// Tracing is optional. With an empty Endpoint the package installs a no-op
// TracerProvider, so every span call in the service is still valid code and
// records nothing. With an endpoint, spans are batched and exported over OTLP
// gRPC in the background. An unreachable collector never blocks a request or
// the shutdown: the exporter connects lazily, and the batch processor drops
// spans when its queue is full.
//
// The package has four jobs: install the global TracerProvider and the W3C
// propagators (Setup), instrument the gRPC servers and clients (ServerOptions,
// ClientOptions), and instrument the HTTP edge (HTTPHandler).
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
)

// Config holds the tracing settings of one service. Each field is filled from a
// command-line flag or an environment variable in the service's main package.
type Config struct {
	// ServiceName is the service.name resource attribute, for example "payments".
	// Every span from this process carries it, so a trace viewer can group spans
	// by service.
	ServiceName string
	// Endpoint is the OTLP gRPC collector address. Both forms the OTel spec
	// allows for OTEL_EXPORTER_OTLP_ENDPOINT work: a URL such as
	// "http://otel-collector:4317" (the scheme decides TLS: http is plaintext,
	// https is TLS, and Insecure is ignored) or a bare "host:port" (then
	// Insecure decides). Empty means tracing is off.
	Endpoint string
	// Insecure turns off TLS for the collector connection. The collectors run
	// inside the cluster next to the services, the same as the internal gRPC hops,
	// so the services set it to true.
	Insecure bool
	// SampleRatio is the fraction of new root traces that are recorded, from 0 to
	// 1. 1.0 records all of them and 0 records none. Spans that continue a trace
	// started upstream follow the upstream decision (ParentBased).
	SampleRatio float64
}

// noShutdown is the shutdown function returned whenever there is nothing to
// flush. Returning a non-nil function on every path lets a caller always defer
// the result without a nil check.
func noShutdown(context.Context) error { return nil }

// Setup installs the global TracerProvider and the W3C TraceContext and Baggage
// propagators, and returns a shutdown function. The shutdown function flushes
// the queued spans and stops the exporter. It uses the context it is given, so
// the caller bounds the flush with a deadline.
//
// The returned shutdown function is never nil, even when err is not nil. An
// error means the configuration was refused and tracing stays off; the caller
// decides whether that is fatal (the services log it and keep running).
//
// The propagators are installed in both modes, so code that injects or
// extracts trace headers never finds a missing propagator.
func Setup(ctx context.Context, cfg Config) (func(context.Context) error, error) {
	// The W3C propagators read and write the traceparent and baggage headers. A
	// composite of both lets gRPC metadata and HTTP headers carry the trace across
	// service boundaries in the standard format.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	// Endpoint empty means tracing off. The no-op provider keeps every call site
	// unconditional: Tracer and Start still work, they just record nothing.
	if cfg.Endpoint == "" {
		otel.SetTracerProvider(noop.NewTracerProvider())
		return noShutdown, nil
	}

	// The ratio check is written as a positive comparison, so NaN fails too: every
	// comparison with NaN is false.
	if !(cfg.SampleRatio >= 0 && cfg.SampleRatio <= 1) {
		return noShutdown, fmt.Errorf("telemetry.Setup: sample ratio must be between 0 and 1, got %v", cfg.SampleRatio)
	}
	if cfg.ServiceName == "" {
		return noShutdown, errors.New("telemetry.Setup: service name is required")
	}

	// otlptracegrpc.New does not dial the collector yet. The gRPC connection is
	// made on the first export and retried in the background, so a collector that
	// is down at start does not fail the service.
	//
	// A URL goes through WithEndpointURL, which reads TLS from the scheme. This
	// is the form Kubernetes manifests and the OTel spec use for
	// OTEL_EXPORTER_OTLP_ENDPOINT. A bare host:port goes through WithEndpoint,
	// where the scheme is unknown, so Insecure decides.
	var opts []otlptracegrpc.Option
	if strings.Contains(cfg.Endpoint, "://") {
		opts = append(opts, otlptracegrpc.WithEndpointURL(cfg.Endpoint))
	} else {
		opts = append(opts, otlptracegrpc.WithEndpoint(cfg.Endpoint))
		if cfg.Insecure {
			opts = append(opts, otlptracegrpc.WithInsecure())
		}
	}
	exp, err := otlptracegrpc.New(ctx, opts...)
	if err != nil {
		return noShutdown, fmt.Errorf("telemetry.Setup: create OTLP exporter: %w", err)
	}

	// resource.Default carries the SDK's own attributes (telemetry SDK name and
	// version, host hints). Merge puts service.name on top. The schema URL must
	// match the semconv package imported above, or Merge refuses the two
	// resources.
	res, err := resource.Merge(
		resource.Default(),
		resource.NewWithAttributes(semconv.SchemaURL, semconv.ServiceName(cfg.ServiceName)),
	)
	if err != nil {
		// The exporter already holds a connection object. Release it so a failed setup
		// does not leave it running.
		_ = exp.Shutdown(ctx)
		return noShutdown, fmt.Errorf("telemetry.Setup: build resource: %w", err)
	}

	// WithBatcher queues finished spans and exports them in batches on a separate
	// goroutine, so a span end never waits for the network. ParentBased makes a
	// trace follow the upstream sampling decision and applies the ratio only to
	// roots, so a sampled trace is complete across services.
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
	)
	otel.SetTracerProvider(tp)

	// Export failures reach the global error handler. The default handler writes
	// plain text to stderr. Routing them through slog keeps them in the JSON log
	// stream, so a collector that is down shows up next to the other service logs.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		slog.Default().Warn("telemetry: tracing error", "error", err)
	}))

	return tp.Shutdown, nil
}

// ServerOptions returns the gRPC server options that add server-side tracing.
// The services pass them to grpc.NewServer, spread with the variadic ... operator.
//
// The options use a stats handler, not the unary and stream interceptors. The
// otelgrpc interceptors are deprecated, and the stats handler covers unary and
// streaming RPCs with one code path. The handler reads the global TracerProvider
// when it is built, so call ServerOptions after Setup.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{grpc.StatsHandler(otelgrpc.NewServerHandler())}
}

// ClientOptions returns the gRPC dial options that add client-side tracing and
// propagate the trace context to the server. The checkout service passes them to
// grpc.NewClient for its payments and claims clients.
//
// As with ServerOptions, this uses a stats handler and not the deprecated
// interceptors, so unary and streaming calls are traced the same way. Call
// ClientOptions after Setup, because the handler reads the global TracerProvider
// when it is built.
func ClientOptions() []grpc.DialOption {
	return []grpc.DialOption{grpc.WithStatsHandler(otelgrpc.NewClientHandler())}
}

// HTTPHandler wraps h so every request gets a server span and the incoming
// traceparent header is read. Wrap the whole route tree, so the span covers the
// middleware and the handler together. The span is named after the route, for
// example "GET /v1/checkouts/{id}".
//
// The wrapper is outermost. The logging middleware inside it can then read the
// trace id from the request context. Call HTTPHandler after Setup, because it
// reads the global TracerProvider when it is built.
func HTTPHandler(h http.Handler) http.Handler {
	return otelhttp.NewHandler(h, "http.server", otelhttp.WithSpanNameFormatter(spanName))
}

// spanName names an HTTP server span. otelhttp calls it twice: first before the
// handler runs, when the route is not known yet, and again after the handler
// returns. The second call is the one that counts, because by then the mux has
// set r.Pattern.
//
// r.Pattern already holds the method and the route template, for example
// "GET /v1/checkouts/{id}", so it is returned unchanged. The template keeps
// span names low-cardinality: the checkout id is in the template, not the name.
// When no route matched, such as a 404 from the mux, the pattern is empty and
// the name falls back to the method and the raw path.
func spanName(_ string, r *http.Request) string {
	if r.Pattern != "" {
		return r.Pattern
	}
	return r.Method + " " + r.URL.Path
}
