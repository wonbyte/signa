package idempotency_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/idempotency"
	"github.com/wonbyte/signa/internal/testdb"
)

// testTTL is how long a claimed key lives in these tests. It is long enough
// that no test sees an expired key by accident.
const testTTL = time.Hour

// blockWindow is how long the concurrency tests wait to confirm that a
// second Claim is blocked. A Claim that returns within this window is not
// waiting on the first transaction, which breaks S1.
const blockWindow = 200 * time.Millisecond

// resultWait is the longest a test waits for a background Claim to finish
// once the first transaction has ended. It is generous so a slow CI machine
// does not flake.
const resultWait = 10 * time.Second

// claimResult carries the return values of a background Claim call.
type claimResult struct {
	out *idempotency.Outcome
	err error
}

// newPool connects to the payments test database and truncates the
// idempotency table, so each test starts with no keys. It skips the test when
// the DSN environment variable is not set.
func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return testdb.Pool(t, "payments", "idempotency_keys")
}

// begin starts a transaction and rolls it back at the end of the test. The
// rollback after a successful Commit returns ErrTxClosed, which is harmless
// and ignored.
func begin(t *testing.T, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

// claimInBackground runs Claim in its own transaction on a separate goroutine
// and returns a channel that receives the result. The transaction is rolled
// back before the result is sent, so the caller can rely on the claim being
// gone once the channel delivers. It never calls t.Fatal, because that must
// not run outside the test goroutine.
func claimInBackground(pool *pgxpool.Pool, key string, hash []byte) <-chan claimResult {
	ch := make(chan claimResult, 1)
	go func() {
		ctx := context.Background()
		res := func() claimResult {
			tx, err := pool.Begin(ctx)
			if err != nil {
				return claimResult{err: err}
			}
			defer func() { _ = tx.Rollback(ctx) }()
			out, err := idempotency.Claim(ctx, tx, key, hash, testTTL)
			return claimResult{out: out, err: err}
		}()
		ch <- res
	}()
	return ch
}

// assertBlocked fails the test if the background Claim already returned.
// It waits blockWindow first, so a Claim that is merely slow to start is not
// mistaken for one that is correctly blocked.
func assertBlocked(t *testing.T, ch <-chan claimResult) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("second Claim returned while first transaction was open: out=%+v err=%v", r.out, r.err)
	case <-time.After(blockWindow):
	}
}

// waitResult waits for the background Claim to return and fails the test if
// it does not return within resultWait.
func waitResult(t *testing.T, ch <-chan claimResult) claimResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(resultWait):
		t.Fatalf("second Claim did not return after first transaction ended")
		return claimResult{}
	}
}

// TestClaimFinishReplay covers the normal path: the first request claims,
// does the work, and finishes. A retry in a new transaction gets the stored
// outcome back.
func TestClaimFinishReplay(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	hash := idempotency.HashRequest([]byte(`{"amount":500}`), []byte("charge"))
	want := idempotency.Outcome{Status: idempotency.StatusOK, Response: []byte(`{"id":"p1"}`)}

	// First request: we own the key, so Claim returns nil.
	tx1 := begin(t, pool)
	out, err := idempotency.Claim(ctx, tx1, "key-fresh", hash, testTTL)
	if err != nil {
		t.Fatalf("first Claim: %v", err)
	}
	if out != nil {
		t.Fatalf("first Claim returned outcome %+v, want nil (caller owns key)", out)
	}
	if err := idempotency.Finish(ctx, tx1, "key-fresh", want); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// Retry in a new transaction: we get the stored outcome, not ownership.
	tx2 := begin(t, pool)
	got, err := idempotency.Claim(ctx, tx2, "key-fresh", hash, testTTL)
	if err != nil {
		t.Fatalf("retry Claim: %v", err)
	}
	if got == nil {
		t.Fatalf("retry Claim returned nil, want replayed outcome")
	}
	if got.Status != want.Status {
		t.Errorf("replayed Status = %q, want %q", got.Status, want.Status)
	}
	if !bytes.Equal(got.Response, want.Response) {
		t.Errorf("replayed Response = %q, want %q", got.Response, want.Response)
	}
}

// TestClaimRejectedReplay checks design fact 2: a rejected request is stored
// under its key, and a retry replays the rejection.
func TestClaimRejectedReplay(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	hash := idempotency.HashRequest([]byte("bad"))

	tx1 := begin(t, pool)
	if _, err := idempotency.Claim(ctx, tx1, "key-rejected", hash, testTTL); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := idempotency.Finish(ctx, tx1, "key-rejected", idempotency.Outcome{
		Status:   idempotency.StatusRejected,
		Response: []byte(`{"error":"declined"}`),
	}); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	tx2 := begin(t, pool)
	got, err := idempotency.Claim(ctx, tx2, "key-rejected", hash, testTTL)
	if err != nil {
		t.Fatalf("retry Claim: %v", err)
	}
	if got == nil || got.Status != idempotency.StatusRejected {
		t.Fatalf("retry Claim = %+v, want replayed rejected outcome", got)
	}
}

// TestClaimRequestMismatch checks that a key reused with a different request
// hash is refused, and the stored reply is not returned.
func TestClaimRequestMismatch(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	hashA := idempotency.HashRequest([]byte("request A"))
	hashB := idempotency.HashRequest([]byte("request B"))

	tx1 := begin(t, pool)
	if _, err := idempotency.Claim(ctx, tx1, "key-shared", hashA, testTTL); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := idempotency.Finish(ctx, tx1, "key-shared", idempotency.Outcome{Status: idempotency.StatusOK}); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	tx2 := begin(t, pool)
	out, err := idempotency.Claim(ctx, tx2, "key-shared", hashB, testTTL)
	if !errors.Is(err, idempotency.ErrRequestMismatch) {
		t.Fatalf("Claim with different hash: err = %v, want ErrRequestMismatch", err)
	}
	if out != nil {
		t.Fatalf("Claim with different hash returned outcome %+v, want nil", out)
	}
}

// TestFinishWithoutClaim checks that Finish refuses a key this transaction
// never claimed.
func TestFinishWithoutClaim(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()

	tx := begin(t, pool)
	err := idempotency.Finish(ctx, tx, "key-never-claimed", idempotency.Outcome{Status: idempotency.StatusOK})
	if !errors.Is(err, idempotency.ErrNotClaimed) {
		t.Fatalf("Finish without Claim: err = %v, want ErrNotClaimed", err)
	}
}

// TestFinishTwice checks that a key can be finished only once. The second
// Finish is refused, so a stored reply cannot be overwritten.
func TestFinishTwice(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	hash := idempotency.HashRequest([]byte("x"))

	tx1 := begin(t, pool)
	if _, err := idempotency.Claim(ctx, tx1, "key-twice", hash, testTTL); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := idempotency.Finish(ctx, tx1, "key-twice", idempotency.Outcome{Status: idempotency.StatusOK, Response: []byte("first")}); err != nil {
		t.Fatalf("first Finish: %v", err)
	}
	err := idempotency.Finish(ctx, tx1, "key-twice", idempotency.Outcome{Status: idempotency.StatusOK, Response: []byte("second")})
	if !errors.Is(err, idempotency.ErrNotClaimed) {
		t.Fatalf("second Finish: err = %v, want ErrNotClaimed", err)
	}
}

// TestFinishBadStatus checks that Finish refuses a status that is not a
// finished status, before the database sees it.
func TestFinishBadStatus(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	hash := idempotency.HashRequest([]byte("x"))

	tx := begin(t, pool)
	if _, err := idempotency.Claim(ctx, tx, "key-bad-status", hash, testTTL); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	err := idempotency.Finish(ctx, tx, "key-bad-status", idempotency.Outcome{Status: "in_progress"})
	if err == nil {
		t.Fatalf("Finish with status in_progress: want error, got nil")
	}
}

// TestClaimThenRollback checks that a claim undone by rollback is not kept. A
// later request gets ownership again, which is what a failed request needs
// to be retried.
func TestClaimThenRollback(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	hash := idempotency.HashRequest([]byte("y"))

	tx1 := begin(t, pool)
	if out, err := idempotency.Claim(ctx, tx1, "key-rollback", hash, testTTL); err != nil || out != nil {
		t.Fatalf("first Claim = (%+v, %v), want (nil, nil)", out, err)
	}
	if err := tx1.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	tx2 := begin(t, pool)
	out, err := idempotency.Claim(ctx, tx2, "key-rollback", hash, testTTL)
	if err != nil {
		t.Fatalf("Claim after rollback: %v", err)
	}
	if out != nil {
		t.Fatalf("Claim after rollback returned outcome %+v, want nil (caller owns key)", out)
	}
}

// TestClaimBlocksUntilCommit is the S1 concurrency check for the commit case.
// The first request holds the key in an open transaction. A second request
// with the same key must wait. When the first commits with a finished
// outcome, the second gets that outcome and does no work.
func TestClaimBlocksUntilCommit(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	hash := idempotency.HashRequest([]byte("concurrent"))
	want := idempotency.Outcome{Status: idempotency.StatusOK, Response: []byte(`{"id":"p2"}`)}

	tx1 := begin(t, pool)
	if out, err := idempotency.Claim(ctx, tx1, "key-concurrent", hash, testTTL); err != nil || out != nil {
		t.Fatalf("first Claim = (%+v, %v), want (nil, nil)", out, err)
	}

	ch := claimInBackground(pool, "key-concurrent", hash)
	assertBlocked(t, ch)

	if err := idempotency.Finish(ctx, tx1, "key-concurrent", want); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	r := waitResult(t, ch)
	if r.err != nil {
		t.Fatalf("second Claim: %v", r.err)
	}
	if r.out == nil {
		t.Fatalf("second Claim returned nil, want replayed outcome (work would run twice)")
	}
	if r.out.Status != want.Status || !bytes.Equal(r.out.Response, want.Response) {
		t.Errorf("second Claim outcome = %+v, want %+v", r.out, want)
	}
}

// TestClaimBlocksUntilRollback is the S1 concurrency check for the rollback
// case. The first request rolls back, so its claim disappears. The waiting
// second request then gets ownership and does the work itself.
func TestClaimBlocksUntilRollback(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	hash := idempotency.HashRequest([]byte("concurrent-rb"))

	tx1 := begin(t, pool)
	if out, err := idempotency.Claim(ctx, tx1, "key-concurrent-rb", hash, testTTL); err != nil || out != nil {
		t.Fatalf("first Claim = (%+v, %v), want (nil, nil)", out, err)
	}

	ch := claimInBackground(pool, "key-concurrent-rb", hash)
	assertBlocked(t, ch)

	if err := tx1.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	r := waitResult(t, ch)
	if r.err != nil {
		t.Fatalf("second Claim: %v", r.err)
	}
	if r.out != nil {
		t.Fatalf("second Claim returned outcome %+v, want nil (caller owns key after rollback)", r.out)
	}
}

// TestDeleteExpired checks that the sweeper removes only finished keys past
// their expiry. It keeps a finished key that is still valid, and an
// in_progress key that is past its expiry, because deleting that one would
// break S1.
func TestDeleteExpired(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	hash := idempotency.HashRequest([]byte("sweep"))

	// Insert rows directly so each one has a chosen expires_at. The time is
	// set by Postgres now(), the same clock Claim uses.
	inserts := []struct {
		key    string
		status string
		expiry string
	}{
		{"expired-ok", "ok", "now() - interval '1 hour'"},
		{"future-ok", "ok", "now() + interval '1 hour'"},
		{"expired-in-progress", "in_progress", "now() - interval '1 hour'"},
	}
	for _, in := range inserts {
		_, err := pool.Exec(ctx,
			"INSERT INTO idempotency_keys (key, request_hash, status, response, expires_at) VALUES ($1, $2, $3, $4, "+in.expiry+")",
			in.key, hash, in.status, []byte("r"))
		if err != nil {
			t.Fatalf("insert %q: %v", in.key, err)
		}
	}

	n, err := idempotency.DeleteExpired(ctx, pool, time.Now())
	if err != nil {
		t.Fatalf("DeleteExpired: %v", err)
	}
	if n != 1 {
		t.Fatalf("DeleteExpired deleted %d rows, want 1", n)
	}

	rows, err := pool.Query(ctx, "SELECT key FROM idempotency_keys ORDER BY key")
	if err != nil {
		t.Fatalf("select remaining: %v", err)
	}
	defer rows.Close()
	var remaining []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			t.Fatalf("scan: %v", err)
		}
		remaining = append(remaining, k)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	want := []string{"expired-in-progress", "future-ok"}
	if len(remaining) != len(want) || remaining[0] != want[0] || remaining[1] != want[1] {
		t.Fatalf("remaining keys = %v, want %v", remaining, want)
	}
}

// TestHashRequest checks the properties the caller relies on: the same parts
// give the same hash, and the order and boundaries of parts matter.
func TestHashRequest(t *testing.T) {
	tests := []struct {
		name      string
		a, b      [][]byte
		wantEqual bool
	}{
		{
			name:      "same parts give same hash",
			a:         [][]byte{[]byte("body"), []byte("charge")},
			b:         [][]byte{[]byte("body"), []byte("charge")},
			wantEqual: true,
		},
		{
			name:      "different order gives different hash",
			a:         [][]byte{[]byte("a"), []byte("b")},
			b:         [][]byte{[]byte("b"), []byte("a")},
			wantEqual: false,
		},
		{
			name:      "part boundary matters",
			a:         [][]byte{[]byte("ab"), []byte("c")},
			b:         [][]byte{[]byte("a"), []byte("bc")},
			wantEqual: false,
		},
		{
			name:      "different content gives different hash",
			a:         [][]byte{[]byte("amount=100")},
			b:         [][]byte{[]byte("amount=101")},
			wantEqual: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ha := idempotency.HashRequest(tt.a...)
			hb := idempotency.HashRequest(tt.b...)
			if got := bytes.Equal(ha, hb); got != tt.wantEqual {
				t.Errorf("equal = %v, want %v (ha=%x hb=%x)", got, tt.wantEqual, ha, hb)
			}
			if len(ha) != 32 {
				t.Errorf("hash length = %d, want 32 (sha256)", len(ha))
			}
		})
	}
}
