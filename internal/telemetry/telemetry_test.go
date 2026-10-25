package telemetry

import (
	"context"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/wonbyte/signa/internal/checkout"
)

// These tests need no collector. Setup and the sampler are checked directly,
// and the HTTP span is checked with an in-memory exporter. The tests change
// process-wide globals (the TracerProvider and the propagator), so they do not
// run in parallel, and saveGlobals puts the globals back when each test ends.

// shutdownWindow is the deadline given to every shutdown in these tests. It is
// the same kind of bound the services use, so a test shows that a stuck flush
// returns in time.
const shutdownWindow = 2 * time.Second

// saveGlobals records the current global TracerProvider and propagator and
// restores them when the test ends, so one test cannot leak a provider into the
// next one.
//
// The helper takes t so it can register the restore with t.Cleanup.
func saveGlobals(t *testing.T) {
	t.Helper()
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})
}

// setInMemoryProvider installs a TracerProvider that exports spans to an
// in-memory exporter when each span ends. The WithSyncer option makes the export
// synchronous, so the spans are there as soon as the request returns, with no
// sleep in the test.
//
// It returns the exporter so the test can read the spans it received.
func setInMemoryProvider(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	saveGlobals(t)
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return exp
}

// TestSetupDisabled checks the tracing-off path. An empty Endpoint installs the
// no-op provider, so a span is not recorded, and shutdown returns nil.
func TestSetupDisabled(t *testing.T) {
	saveGlobals(t)

	shutdown, err := Setup(context.Background(), Config{ServiceName: "test", SampleRatio: 1})
	if err != nil {
		t.Fatalf("Setup with empty endpoint: unexpected error: %v", err)
	}
	if shutdown == nil {
		t.Fatal("Setup returned a nil shutdown function")
	}

	// The call site is the same whether tracing is on or off. With tracing off the
	// span must not record anything, which is what makes the path free.
	_, span := otel.Tracer("test").Start(context.Background(), "op")
	if span.IsRecording() {
		t.Error("span is recording with tracing off, want no-op")
	}
	span.End()

	ctx, cancel := context.WithTimeout(context.Background(), shutdownWindow)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		t.Errorf("shutdown with tracing off: got %v, want nil", err)
	}
}

// TestSetupRefusesBadConfig checks that a bad config is refused with an error
// and that the returned shutdown is still usable. The caller can always defer
// it, so refusing a config never leaves the caller with a nil function to call.
func TestSetupRefusesBadConfig(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{name: "ratio below zero", cfg: Config{ServiceName: "t", Endpoint: "127.0.0.1:1", SampleRatio: -0.1}},
		{name: "ratio above one", cfg: Config{ServiceName: "t", Endpoint: "127.0.0.1:1", SampleRatio: 1.5}},
		{name: "ratio NaN", cfg: Config{ServiceName: "t", Endpoint: "127.0.0.1:1", SampleRatio: math.NaN()}},
		{name: "empty service name", cfg: Config{Endpoint: "127.0.0.1:1", SampleRatio: 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			saveGlobals(t)
			shutdown, err := Setup(context.Background(), tc.cfg)
			if err == nil {
				t.Fatal("Setup: got nil error, want a refusal")
			}
			if shutdown == nil {
				t.Fatal("Setup returned a nil shutdown on refusal")
			}
			ctx, cancel := context.WithTimeout(context.Background(), shutdownWindow)
			defer cancel()
			if err := shutdown(ctx); err != nil {
				t.Errorf("shutdown after refusal: got %v, want nil", err)
			}
		})
	}
}

// TestSetupUnreachableEndpoint checks that an unreachable collector does not
// block the process. Setup succeeds because the exporter connects lazily. The
// shutdown must return before its deadline even when the flush of a queued span
// fails. The check is that the call returns in time; the error value is allowed
// either way.
func TestSetupUnreachableEndpoint(t *testing.T) {
	saveGlobals(t)

	// 127.0.0.1:1 is a closed port, so every export is refused at once.
	shutdown, err := Setup(context.Background(), Config{
		ServiceName: "test",
		Endpoint:    "127.0.0.1:1",
		Insecure:    true,
		SampleRatio: 1,
	})
	if err != nil {
		t.Fatalf("Setup with unreachable endpoint: unexpected error: %v", err)
	}

	// End one span so the flush has something to export and must try the network.
	// With an empty queue shutdown would return at once and prove nothing.
	_, span := otel.Tracer("test").Start(context.Background(), "unreachable")
	span.End()

	ctx, cancel := context.WithTimeout(context.Background(), shutdownWindow)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- shutdown(ctx) }()

	// The grace window is well above shutdownWindow. A flush that ignores its
	// context would hang past it, and this select catches that.
	select {
	case <-done:
		// Returned in time. The error (or nil) is not checked: a refused export is
		// expected here.
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not return within 5s of a 2s deadline")
	}
}

// TestSamplingRatio checks that the ratio decides whether a new root span is
// recorded. ParentBased applies TraceIDRatioBased to roots, so the ratio is the
// whole decision for a span with no parent.
func TestSamplingRatio(t *testing.T) {
	cases := []struct {
		name  string
		ratio float64
		want  bool
	}{
		{name: "ratio 1.0 records every root", ratio: 1.0, want: true},
		{name: "ratio 0.0 records no root", ratio: 0.0, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			saveGlobals(t)
			// A non-empty endpoint is needed: the no-op provider never records, so
			// the ratio would have no effect.
			shutdown, err := Setup(context.Background(), Config{
				ServiceName: "test",
				Endpoint:    "127.0.0.1:1",
				Insecure:    true,
				SampleRatio: tc.ratio,
			})
			if err != nil {
				t.Fatalf("Setup: %v", err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), shutdownWindow)
				defer cancel()
				_ = shutdown(ctx)
			})

			_, span := otel.Tracer("test").Start(context.Background(), "root")
			got := span.IsRecording()
			span.End()
			if got != tc.want {
				t.Errorf("IsRecording with ratio %v: got %v, want %v", tc.ratio, got, tc.want)
			}
		})
	}
}

// TestHTTPHandlerSpan checks the span that HTTPHandler starts for one request.
// It needs exactly one span, named after the route template. A request that
// matches no route falls back to the method and the raw path.
func TestHTTPHandlerSpan(t *testing.T) {
	cases := []struct {
		name         string
		method       string
		target       string
		wantName     string
		wantCaptured bool
	}{
		{
			// The mux matches the template, so the name is the template, not the path.
			name:         "matched route is named by its pattern",
			method:       http.MethodGet,
			target:       "/items/42",
			wantName:     "GET /items/{id}",
			wantCaptured: true,
		},
		{
			// No route matches, so the handler never runs and the name is the fallback.
			name:         "unmatched path falls back to method and path",
			method:       http.MethodGet,
			target:       "/other/7",
			wantName:     "GET /other/7",
			wantCaptured: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exp := setInMemoryProvider(t)

			// captured records whether the span was on the request context while the
			// handler ran. That proves HTTPHandler put a live span in the context.
			captured := false
			mux := http.NewServeMux()
			mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
				captured = trace.SpanFromContext(r.Context()).SpanContext().IsValid()
				w.WriteHeader(http.StatusOK)
			})

			h := HTTPHandler(mux)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.target, nil))

			if captured != tc.wantCaptured {
				t.Errorf("span valid in handler context: got %v, want %v", captured, tc.wantCaptured)
			}
			spans := exp.GetSpans()
			if len(spans) != 1 {
				t.Fatalf("exported spans: got %d, want 1", len(spans))
			}
			if got := spans[0].Name; got != tc.wantName {
				t.Errorf("span name: got %q, want %q", got, tc.wantName)
			}
		})
	}
}

// TestHTTPHandlerWrapsCheckoutRoutes checks the real wiring used by the checkout
// service. The span has to survive the logging and panic-recovery middleware
// inside Routes(), because both pass the same request pointer on. The span is
// named with the pattern of the health route.
func TestHTTPHandlerWrapsCheckoutRoutes(t *testing.T) {
	exp := setInMemoryProvider(t)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := HTTPHandler(checkout.NewHandler(nil, nil, time.Second, logger).Routes())

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /healthz status: got %d, want %d", rec.Code, http.StatusOK)
	}

	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans: got %d, want 1", len(spans))
	}
	if got := spans[0].Name; got != "GET /healthz" {
		t.Errorf("span name: got %q, want %q", got, "GET /healthz")
	}
}

// TestSetupAcceptsURLEndpoint checks that the URL form of the endpoint, the
// form the OTel spec and the Kubernetes manifests use, is accepted and does
// not block the process when nothing listens there.
func TestSetupAcceptsURLEndpoint(t *testing.T) {
	saveGlobals(t)
	shutdown, err := Setup(context.Background(), Config{ServiceName: "t", Endpoint: "http://127.0.0.1:1", SampleRatio: 1})
	if err != nil {
		t.Fatalf("Setup with URL endpoint: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdownWindow)
	defer cancel()
	done := make(chan struct{})
	go func() { _ = shutdown(ctx); close(done) }()
	select {
	case <-done:
	case <-time.After(shutdownWindow + time.Second):
		t.Fatal("shutdown did not return in time")
	}
}
