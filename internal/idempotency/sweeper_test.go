package idempotency_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/wonbyte/signa/internal/health"
	"github.com/wonbyte/signa/internal/idempotency"
)

// TestSweepOnce checks which rows one pass deletes: finished keys past their
// expiry go; finished keys not yet expired stay; an in_progress key stays
// even when it is past its expiry (a request may still be running under it).
func TestSweepOnce(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	rows := []struct {
		key     string
		status  string
		expires string // SQL interval added to now()
		gone    bool
	}{
		{"ok-expired", "ok", "-1 hour", true},
		{"rejected-expired", "rejected", "-1 minute", true},
		{"ok-fresh", "ok", "1 hour", false},
		{"in-progress-expired", "in_progress", "-1 hour", false},
	}
	for _, r := range rows {
		if _, err := pool.Exec(ctx,
			`INSERT INTO idempotency_keys (key, request_hash, status, expires_at)
			 VALUES ($1, '\x00', $2, now() + $3::interval)`, r.key, r.status, r.expires); err != nil {
			t.Fatalf("insert %s: %v", r.key, err)
		}
	}

	n, err := idempotency.SweepOnce(ctx, pool)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if n != 2 {
		t.Fatalf("deleted %d rows, want 2", n)
	}
	for _, r := range rows {
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM idempotency_keys WHERE key = $1)`, r.key).Scan(&exists); err != nil {
			t.Fatalf("exists %s: %v", r.key, err)
		}
		if exists == r.gone {
			t.Fatalf("%s: exists = %v, want gone = %v", r.key, exists, r.gone)
		}
	}
}

// TestRunSweeper checks that the loop sweeps at once, beats its heartbeat,
// returns the context error on shutdown, and refuses a bad interval.
func TestRunSweeper(t *testing.T) {
	pool := newPool(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if _, err := pool.Exec(context.Background(),
		`INSERT INTO idempotency_keys (key, request_hash, status, expires_at)
		 VALUES ('loop-expired', '\x00', 'ok', now() - interval '1 hour')`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	if err := idempotency.RunSweeper(context.Background(), pool, 0, logger, nil); err == nil {
		t.Fatal("RunSweeper with interval 0 = nil, want an error")
	}

	m := health.NewMonitor()
	// A limit shorter than the test: if the loop never beat, Check would fail.
	beat := m.Register("key-sweeper", 200*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- idempotency.RunSweeper(ctx, pool, 20*time.Millisecond, logger, beat) }()

	deadline := time.Now().Add(2 * time.Second)
	for {
		var n int
		if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM idempotency_keys`).Scan(&n); err != nil {
			t.Fatalf("count: %v", err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the expired key was not swept")
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	if err := m.Check(); err != nil {
		t.Fatalf("heartbeat stale while the loop runs: %v", err)
	}

	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatalf("RunSweeper returned %v, want context.Canceled", err)
	}
}
