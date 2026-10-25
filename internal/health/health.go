// Package health tells Kubernetes whether the background loops of a service
// are still turning.
//
// The liveness rules of the spec (S6, S7, S9, S10b) assume that every
// background loop keeps running: the outbox publisher, the saga runner, the
// hold sweeper, the event consumer, the adjust job and the key sweepers
// (spec/README.md, "Fairness assumptions"). A loop can wedge while the gRPC or
// HTTP server still answers, for example on a hung broker call. The readiness
// probe stays green then, and nothing restarts the pod.
//
// The fix is a heartbeat per loop. Each loop calls Beat once per pass. A
// Monitor knows every heartbeat and the longest gap each one may have. When
// any heartbeat is older than its limit, the Monitor reports the service as
// not live, and the kubelet liveness probe restarts the pod. A restart is
// safe at any point: every step of every loop is a transaction or an
// idempotent call (design facts 1, 4, 6).
package health

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// LivenessService is the gRPC health service name that reports loop liveness.
// The kubelet gRPC liveness probe asks for this name (grpc.service in the pod
// spec), while the readiness probe asks for the empty name. Keeping them apart
// means a wedged loop restarts the pod but a slow start does not.
const LivenessService = "liveness"

// Heartbeat is the pulse of one background loop. The zero value is not
// usable; get one from Monitor.Register. Beat is safe for concurrent use.
type Heartbeat struct {
	// name identifies the loop in the not-live message, for example
	// "outbox-publisher".
	name string

	// maxAge is the longest time allowed between two beats.
	maxAge time.Duration

	// last is the time of the latest beat, in Unix nanoseconds. An atomic,
	// so Beat costs no lock on the hot path of a loop.
	last atomic.Int64

	// now is the clock, shared with the Monitor so tests can move it.
	now func() time.Time
}

// Beat records that the loop finished one more pass (or one more wait). Loops
// call it once per iteration. A nil Heartbeat is allowed and does nothing, so
// a component built without a Monitor (tests, tools) needs no special case.
func (h *Heartbeat) Beat() {
	if h == nil {
		return
	}
	h.last.Store(h.now().UnixNano())
}

// age returns how long ago the latest beat was.
func (h *Heartbeat) age() time.Duration {
	return h.now().Sub(time.Unix(0, h.last.Load()))
}

// Monitor holds the heartbeats of one process and answers "are all loops
// live?". It is safe for concurrent use.
type Monitor struct {
	// mu guards beats. Registration happens at startup; Check runs on every
	// probe.
	mu sync.Mutex

	// beats are the registered heartbeats, in registration order.
	beats []*Heartbeat

	// now is the clock. time.Now in production; tests replace it.
	now func() time.Time
}

// NewMonitor returns an empty Monitor that uses the wall clock. The wall clock
// is right here: the question is how long this process has been stuck, not
// what time it is in the database.
func NewMonitor() *Monitor {
	return &Monitor{now: time.Now}
}

// Register adds a loop and returns its heartbeat. maxAge is the longest gap
// between two beats that still counts as live; it must cover the loop
// interval plus the longest single pass (the slowest downstream call or
// query). The heartbeat starts as if it just beat, so a loop has maxAge to
// make its first pass.
func (m *Monitor) Register(name string, maxAge time.Duration) *Heartbeat {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := &Heartbeat{name: name, maxAge: maxAge, now: m.now}
	h.Beat()
	m.beats = append(m.beats, h)
	return h
}

// Check returns nil when every heartbeat is within its limit. Otherwise it
// returns an error that names every stale loop and its age, sorted by name, so
// the message is the same on every probe.
func (m *Monitor) Check() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var stale []string
	for _, h := range m.beats {
		if age := h.age(); age > h.maxAge {
			stale = append(stale, fmt.Sprintf("%s (last beat %s ago, limit %s)",
				h.name, age.Truncate(time.Second), h.maxAge))
		}
	}
	if len(stale) == 0 {
		return nil
	}
	sort.Strings(stale)
	return fmt.Errorf("health: loops not live: %s", strings.Join(stale, "; "))
}

// WatchGRPC keeps the LivenessService status of hs in step with Check, once
// every interval, until ctx ends. It sets the status once before the first
// wait, so the probe never sees an unknown service. onChange, when non-nil,
// is called with the Check error each time the status flips (nil when it
// becomes live again), so the caller can log why the pod is about to be
// restarted.
func (m *Monitor) WatchGRPC(ctx context.Context, hs *health.Server, interval time.Duration, onChange func(error)) {
	live := true
	set := func() {
		err := m.Check()
		now := err == nil
		status := healthpb.HealthCheckResponse_SERVING
		if !now {
			status = healthpb.HealthCheckResponse_NOT_SERVING
		}
		hs.SetServingStatus(LivenessService, status)
		if now != live && onChange != nil {
			onChange(err)
		}
		live = now
	}
	set()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			set()
		}
	}
}

// Handler is an HTTP liveness endpoint for services without a gRPC server: it
// answers 200 "ok" when Check passes and 503 with the Check message when it
// does not.
func (m *Monitor) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if err := m.Check(); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintln(w, err.Error())
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "ok")
	})
}

// MaxAge is the usual limit for a loop that runs every interval and whose
// single pass is bounded by passTimeout: three intervals (so one slow or
// skipped tick is not fatal) plus the pass bound plus a minute of slack. A
// liveness restart is expensive, so the limit errs on the long side.
func MaxAge(interval, passTimeout time.Duration) time.Duration {
	return 3*interval + passTimeout + time.Minute
}
