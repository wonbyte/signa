package idempotency_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/wonbyte/signa/internal/idempotency"
)

// runResult is the result type the tests store under a key.
type runResult struct {
	N      int    `json:"n"`
	Reason string `json:"reason,omitempty"`
}

// keyStatus returns the stored status of key, or "" when there is no row.
func keyStatus(t *testing.T, ctx context.Context, db idempotency.DBTX, key string) string {
	t.Helper()
	var st string
	err := db.QueryRow(ctx, `SELECT status FROM idempotency_keys WHERE key = $1`, key).Scan(&st)
	if errors.Is(err, pgx.ErrNoRows) {
		return ""
	}
	if err != nil {
		t.Fatalf("read key %s: %v", key, err)
	}
	return st
}

// TestRun is the table of the paths through the shell: a stored ok result
// replays without running work again, a refusal is stored as rejected, a
// failed work stores nothing, ErrDoNotStore answers but stores nothing, and a
// different request under the same key is refused.
func TestRun(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	hash := idempotency.HashRequest([]byte("op"), []byte("body"))

	t.Run("ok is stored and replayed", func(t *testing.T) {
		calls := 0
		work := func(pgx.Tx) (runResult, bool, error) { calls++; return runResult{N: calls}, false, nil }
		first, err := idempotency.Run(ctx, pool, "run-ok", hash, time.Hour, work)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		again, err := idempotency.Run(ctx, pool, "run-ok", hash, time.Hour, work)
		if err != nil {
			t.Fatalf("Run again: %v", err)
		}
		if calls != 1 || first != again || first.N != 1 {
			t.Fatalf("calls %d first %+v again %+v, want 1 call and the same reply", calls, first, again)
		}
		if st := keyStatus(t, ctx, pool, "run-ok"); st != "ok" {
			t.Fatalf("status = %q, want ok", st)
		}
	})

	t.Run("refusal is stored as rejected", func(t *testing.T) {
		work := func(pgx.Tx) (runResult, bool, error) { return runResult{Reason: "no"}, true, nil }
		if _, err := idempotency.Run(ctx, pool, "run-rejected", hash, time.Hour, work); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if st := keyStatus(t, ctx, pool, "run-rejected"); st != "rejected" {
			t.Fatalf("status = %q, want rejected", st)
		}
	})

	t.Run("failed work stores nothing", func(t *testing.T) {
		boom := errors.New("boom")
		work := func(pgx.Tx) (runResult, bool, error) { return runResult{}, false, boom }
		if _, err := idempotency.Run(ctx, pool, "run-failed", hash, time.Hour, work); !errors.Is(err, boom) {
			t.Fatalf("Run = %v, want boom", err)
		}
		if st := keyStatus(t, ctx, pool, "run-failed"); st != "" {
			t.Fatalf("status = %q, want no row", st)
		}
	})

	t.Run("ErrDoNotStore answers and stores nothing", func(t *testing.T) {
		work := func(pgx.Tx) (runResult, bool, error) {
			return runResult{Reason: "not_yet"}, true, idempotency.ErrDoNotStore
		}
		res, err := idempotency.Run(ctx, pool, "run-transient", hash, time.Hour, work)
		if err != nil || res.Reason != "not_yet" {
			t.Fatalf("Run = %+v, %v, want the reply and no error", res, err)
		}
		if st := keyStatus(t, ctx, pool, "run-transient"); st != "" {
			t.Fatalf("status = %q, want no row", st)
		}
	})

	t.Run("different request is refused", func(t *testing.T) {
		work := func(pgx.Tx) (runResult, bool, error) { return runResult{N: 1}, false, nil }
		if _, err := idempotency.Run(ctx, pool, "run-mismatch", hash, time.Hour, work); err != nil {
			t.Fatalf("Run: %v", err)
		}
		other := idempotency.HashRequest([]byte("op"), []byte("other body"))
		if _, err := idempotency.Run(ctx, pool, "run-mismatch", other, time.Hour, work); !errors.Is(err, idempotency.ErrRequestMismatch) {
			t.Fatalf("Run = %v, want ErrRequestMismatch", err)
		}
	})
}
