package health

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// fakeClock is a clock the test moves by hand. It is safe for concurrent use
// because WatchGRPC reads it from its own goroutine.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

// now returns the current fake time.
func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

// add moves the fake time forward.
func (c *fakeClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// newTestMonitor returns a Monitor on a fake clock.
func newTestMonitor() (*Monitor, *fakeClock) {
	c := &fakeClock{t: time.Date(2026, 10, 25, 12, 0, 0, 0, time.UTC)}
	return &Monitor{now: c.now}, c
}

// TestCheck walks the states of two loops through a table of clock moves and
// beats, and checks which loops Check names as stale.
func TestCheck(t *testing.T) {
	m, clock := newTestMonitor()
	pub := m.Register("publisher", 10*time.Second)
	sweep := m.Register("sweeper", time.Minute)

	steps := []struct {
		name      string
		do        func()
		wantStale []string
	}{
		{"fresh after register", func() {}, nil},
		{"publisher within limit", func() { clock.add(10 * time.Second) }, nil},
		{"publisher past limit", func() { clock.add(time.Second) }, []string{"publisher"}},
		{"publisher beats again", func() { pub.Beat() }, nil},
		{"both past limit", func() { clock.add(2 * time.Minute) }, []string{"publisher", "sweeper"}},
		{"both beat", func() { pub.Beat(); sweep.Beat() }, nil},
	}
	for _, s := range steps {
		s.do()
		err := m.Check()
		if len(s.wantStale) == 0 {
			if err != nil {
				t.Fatalf("%s: Check = %v, want nil", s.name, err)
			}
			continue
		}
		if err == nil {
			t.Fatalf("%s: Check = nil, want stale %v", s.name, s.wantStale)
		}
		for _, n := range s.wantStale {
			if !strings.Contains(err.Error(), n) {
				t.Fatalf("%s: Check = %v, want it to name %s", s.name, err, n)
			}
		}
	}
}

// TestNilHeartbeat checks that Beat on a nil heartbeat does nothing, so code
// built without a Monitor needs no special case.
func TestNilHeartbeat(t *testing.T) {
	var h *Heartbeat
	h.Beat()
}

// TestHandler checks the HTTP endpoint: 200 while live, 503 with the reason
// when a loop is stale.
func TestHandler(t *testing.T) {
	m, clock := newTestMonitor()
	m.Register("runner", time.Second)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("live: status %d, want 200", rec.Code)
	}

	clock.add(2 * time.Second)
	rec = httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "runner") {
		t.Fatalf("stale: status %d body %q, want 503 naming runner", rec.Code, rec.Body.String())
	}
}

// TestWatchGRPC checks that the liveness service status follows Check and that
// onChange is called on each flip.
func TestWatchGRPC(t *testing.T) {
	m, clock := newTestMonitor()
	hb := m.Register("consumer", time.Second)
	hs := health.NewServer()

	changes := make(chan error, 4)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.WatchGRPC(ctx, hs, 5*time.Millisecond, func(err error) { changes <- err })
	}()

	status := func() healthpb.HealthCheckResponse_ServingStatus {
		resp, err := hs.Check(context.Background(), &healthpb.HealthCheckRequest{Service: LivenessService})
		if err != nil {
			return healthpb.HealthCheckResponse_UNKNOWN
		}
		return resp.GetStatus()
	}
	waitFor := func(want healthpb.HealthCheckResponse_ServingStatus) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for status() != want {
			if time.Now().After(deadline) {
				t.Fatalf("status = %s, want %s", status(), want)
			}
			time.Sleep(time.Millisecond)
		}
	}

	waitFor(healthpb.HealthCheckResponse_SERVING)
	clock.add(2 * time.Second)
	waitFor(healthpb.HealthCheckResponse_NOT_SERVING)
	if err := <-changes; err == nil {
		t.Fatal("onChange(nil) on going not live, want the Check error")
	}
	hb.Beat()
	waitFor(healthpb.HealthCheckResponse_SERVING)
	if err := <-changes; err != nil {
		t.Fatalf("onChange(%v) on going live, want nil", err)
	}

	cancel()
	<-done
}

// TestMaxAge checks the formula of the default limit.
func TestMaxAge(t *testing.T) {
	if got, want := MaxAge(time.Second, 5*time.Second), 3*time.Second+5*time.Second+time.Minute; got != want {
		t.Fatalf("MaxAge = %s, want %s", got, want)
	}
}
