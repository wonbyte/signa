package payments

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/testdb"
)

// captureRaceSQL is the capture UPDATE the Capture path runs under the row
// lock. It is copied here on purpose: the test must run the same write that
// the service runs, and the test must not call the service itself. Keep it
// in step with captureSQL in service.go. Its guards are the S9b guards: the
// status must still allow a capture, and the clock must be on or before
// expires_at. As in the service, the clock is clock_timestamp() read after
// the row lock (design fact 7); here it is read inline, which is the same
// instant for a single statement run right after the lock.
const captureRaceSQL = `UPDATE payments
   SET captured = captured + $2,
       status = 'captured',
       captured_at = COALESCE(captured_at, clock_timestamp()),
       updated_at = clock_timestamp()
 WHERE id = $1
   AND status IN ('authorized', 'captured')
   AND captured + released + $2 <= authorized
   AND clock_timestamp() <= expires_at`

// sweepPool connects to the payments test database and wipes the tables the
// sweeper tests use. It skips the test when SIGNA_TEST_PAYMENTS_DSN is unset.
func sweepPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys")
}

// quietLogger returns a logger that discards its output, so the test log
// shows only test results.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// insertHold writes one row with status authorized and no ledger rows.
// expiresAt is a Postgres interval added to now(), for example "-1 second"
// for a hold already past its deadline or "+1 hour" for one still open. The
// interval is computed by the database clock, the same clock the sweeper
// reads, so the tests do not depend on the Go clock.
func insertHold(t testing.TB, pool *pgxpool.Pool, id PaymentID, authorized int64, expiresAt string) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO payments (id, status, authorized, expires_at) VALUES ($1, 'authorized', $2, now() + $3::interval)`,
		[16]byte(id), authorized, expiresAt)
	if err != nil {
		t.Fatalf("insert hold %s: %v", id, err)
	}
}

// countLedgerRows returns how many ledger rows carry txnID. It is used to
// check that an expiry wrote exactly its two rows, and that a repeat wrote
// none.
func countLedgerRows(t testing.TB, pool *pgxpool.Pool, txnID string) int {
	t.Helper()
	var n int
	err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM ledger_entries WHERE txn_id = $1`, txnID).Scan(&n)
	if err != nil {
		t.Fatalf("count ledger rows for %q: %v", txnID, err)
	}
	return n
}

// countPaymentLedgerRows returns how many ledger rows belong to one payment,
// across every txn. Used to check that a rejected expiry wrote nothing.
func countPaymentLedgerRows(t testing.TB, pool *pgxpool.Pool, id PaymentID) int {
	t.Helper()
	var n int
	err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM ledger_entries WHERE payment_id = $1`, [16]byte(id)).Scan(&n)
	if err != nil {
		t.Fatalf("count ledger rows for payment %s: %v", id, err)
	}
	return n
}

// TestSweepExpirePastHold checks the main S9 path: a past hold is expired,
// its whole hold is released, and the ledger moves the money back.
//
// The expected balances are the exact values this fixture produces. The test
// writes no authorize ledger rows, so the expiry is the only ledger
// activity. remaining = 1000 - 0 - 0 = 1000, and the expiry writes hold -1000
// and patient +1000. Balances therefore reports hold = -1000 and patient
// = +1000, and pharmacy = 0. Those sum to zero (S3). A real payment would
// have an authorize transaction first (patient -1000, hold +1000), which
// would leave hold = 0 and patient = 0. That path is covered by the
// Authorize tests, not this one.
func TestSweepExpirePastHold(t *testing.T) {
	pool := sweepPool(t)
	ctx := context.Background()
	id := mustNewID(t)
	const authorized int64 = 1000
	insertHold(t, pool, id, authorized, "-1 second")

	s := NewSweeper(pool, 10, quietLogger())
	ok, err := s.ExpireHold(ctx, id)
	if err != nil {
		t.Fatalf("ExpireHold: %v", err)
	}
	if !ok {
		t.Fatal("ExpireHold on a past hold = false, want true")
	}

	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}
	if p.Status != StatusExpired {
		t.Errorf("status = %q, want %q", p.Status, StatusExpired)
	}
	if p.Released != authorized {
		t.Errorf("released = %d, want %d", p.Released, authorized)
	}
	if p.Captured != 0 {
		t.Errorf("captured = %d, want 0", p.Captured)
	}

	bal, err := Balances(ctx, pool, id)
	if err != nil {
		t.Fatalf("Balances: %v", err)
	}
	wantBal := map[Account]int64{
		AccountHold:     -authorized,
		AccountPatient:  authorized,
		AccountPharmacy: 0,
	}
	for acct, want := range wantBal {
		if got := bal[acct]; got != want {
			t.Errorf("balance[%s] = %d, want %d", acct, got, want)
		}
	}
	if n := countLedgerRows(t, pool, expireTxnPrefix+id.String()); n != 2 {
		t.Errorf("ledger rows for expiry txn = %d, want 2", n)
	}
}

// TestSweepExpireFutureHold checks that a hold still before expires_at is
// left alone. ExpireHold returns false, the row is unchanged, and no ledger
// row is written.
func TestSweepExpireFutureHold(t *testing.T) {
	pool := sweepPool(t)
	ctx := context.Background()
	id := mustNewID(t)
	insertHold(t, pool, id, 1000, "+1 hour")

	s := NewSweeper(pool, 10, quietLogger())
	ok, err := s.ExpireHold(ctx, id)
	if err != nil {
		t.Fatalf("ExpireHold: %v", err)
	}
	if ok {
		t.Fatal("ExpireHold on a future hold = true, want false")
	}

	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}
	if p.Status != StatusAuthorized {
		t.Errorf("status = %q, want %q", p.Status, StatusAuthorized)
	}
	if p.Released != 0 {
		t.Errorf("released = %d, want 0", p.Released)
	}
	if n := countPaymentLedgerRows(t, pool, id); n != 0 {
		t.Errorf("ledger rows = %d, want 0", n)
	}
}

// TestSweepExpireCapturedRow checks that a row captured IN FULL is never
// touched by expiry, even when its expires_at is in the past. The row is
// built past its deadline on purpose, so the only reason ExpireHold returns
// false is that nothing is left on hold (step 2 of ExpireHold), not the
// clock guard. A partly captured row is expired for its open rest; see
// TestSweepExpireRemainingHold.
//
// captured_at is one second before expires_at, so the row satisfies the S9b
// CHECK. The capture was in time, and the sweeper must not change that.
func TestSweepExpireCapturedRow(t *testing.T) {
	pool := sweepPool(t)
	ctx := context.Background()
	id := mustNewID(t)
	const authorized int64 = 800

	_, err := pool.Exec(ctx,
		`WITH e AS (SELECT now() - interval '1 minute' AS exp)
		 INSERT INTO payments (id, status, authorized, captured, captured_at, expires_at)
		 SELECT $1, 'captured', $2, $2, e.exp - interval '1 second', e.exp FROM e`,
		[16]byte(id), authorized)
	if err != nil {
		t.Fatalf("insert captured row: %v", err)
	}

	s := NewSweeper(pool, 10, quietLogger())
	ok, err := s.ExpireHold(ctx, id)
	if err != nil {
		t.Fatalf("ExpireHold: %v", err)
	}
	if ok {
		t.Fatal("ExpireHold on a captured row = true, want false")
	}

	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}
	if p.Status != StatusCaptured {
		t.Errorf("status = %q, want %q", p.Status, StatusCaptured)
	}
	if p.Released != 0 {
		t.Errorf("released = %d, want 0", p.Released)
	}
	if n := countPaymentLedgerRows(t, pool, id); n != 0 {
		t.Errorf("ledger rows = %d, want 0", n)
	}
}

// TestSweepExpireHoldIdempotent checks that a second ExpireHold on the same
// hold does nothing. The first call expires it. The second finds the status
// expired, returns false, and writes no rows. The expiry txn therefore has
// exactly two ledger rows.
func TestSweepExpireHoldIdempotent(t *testing.T) {
	pool := sweepPool(t)
	ctx := context.Background()
	id := mustNewID(t)
	insertHold(t, pool, id, 1000, "-1 second")

	s := NewSweeper(pool, 10, quietLogger())
	first, err := s.ExpireHold(ctx, id)
	if err != nil {
		t.Fatalf("first ExpireHold: %v", err)
	}
	if !first {
		t.Fatal("first ExpireHold = false, want true")
	}

	second, err := s.ExpireHold(ctx, id)
	if err != nil {
		t.Fatalf("second ExpireHold: %v", err)
	}
	if second {
		t.Fatal("second ExpireHold = true, want false")
	}

	if n := countLedgerRows(t, pool, expireTxnPrefix+id.String()); n != 2 {
		t.Errorf("ledger rows for expiry txn = %d, want exactly 2", n)
	}
}

// TestSweepExpireOnce checks the batch limit. Each case has three past holds
// and two future holds, and the expected counts come from the batch size.
//
// The "batch 2" case calls ExpireOnce three times, and each call should
// return fewer holds than the last: 2, then 1, then 0. The first call takes
// two of the three past holds. The second call takes the last past hold. The
// third finds only future holds and returns 0. This also checks that
// ExpireOnce expires only past holds (the two future holds are still
// authorized at the end).
func TestSweepExpireOnce(t *testing.T) {
	type call struct {
		batch int
		want  int
	}
	tests := []struct {
		name  string
		calls []call
	}{
		{
			name:  "batch 10 takes all three past holds",
			calls: []call{{batch: 10, want: 3}},
		},
		{
			name:  "batch 2 pages through three past holds",
			calls: []call{{batch: 2, want: 2}, {batch: 2, want: 1}, {batch: 2, want: 0}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := sweepPool(t)
			ctx := context.Background()

			for i := 0; i < 3; i++ {
				insertHold(t, pool, mustNewID(t), 500, "-1 second")
			}
			for i := 0; i < 2; i++ {
				insertHold(t, pool, mustNewID(t), 500, "+1 hour")
			}

			for i, c := range tc.calls {
				s := NewSweeper(pool, c.batch, quietLogger())
				got, err := s.ExpireOnce(ctx)
				if err != nil {
					t.Fatalf("call %d: ExpireOnce: %v", i, err)
				}
				if got != c.want {
					t.Errorf("call %d (batch %d): expired %d, want %d", i, c.batch, got, c.want)
				}
			}

			// The two future holds must still be authorized whatever the batch
			// size, because they are not past expires_at.
			var stillOpen int
			err := pool.QueryRow(ctx,
				`SELECT count(*) FROM payments WHERE status = 'authorized'`).Scan(&stillOpen)
			if err != nil {
				t.Fatalf("count open holds: %v", err)
			}
			if stillOpen != 2 {
				t.Errorf("authorized holds left = %d, want 2 (the future holds)", stillOpen)
			}
		})
	}
}

// TestSweepRaceCaptureVsExpire checks rule S9b under a real race. A hold
// expires 300 ms after it is created. A goroutine calls ExpireHold in a loop
// until it expires the hold or 2 s pass. The main test takes the row lock
// the way Capture does, runs the capture UPDATE, waits 500 ms while holding
// the lock, and then commits.
//
// The 500 ms wait is longer than the 300 ms expiry, so the sweeper's
// attempts that land during the lock must wait. Depending on timing, one of
// two outcomes is valid, and both are checked:
//   - The capture committed before the hold expired. The status is captured
//     and captured_at is at or before expires_at. The rest of the hold
//     (authorized - captured) is still open and past expires_at once the
//     sweeper runs, so the sweeper releases exactly that rest (S9) and
//     returns true; the status stays captured.
//   - The capture ran after the hold expired and affected 0 rows. The status
//     is expired, the sweeper must return true, and released equals
//     authorized.
//
// Neither outcome may be a mix: a captured row can never also be expired,
// the captured money is never released, and captured_at can never be after
// expires_at. The money must balance
// too: released + captured <= authorized.
func TestSweepRaceCaptureVsExpire(t *testing.T) {
	pool := sweepPool(t)
	ctx := context.Background()
	id := mustNewID(t)
	const authorized int64 = 500
	const captureAmount int64 = 200
	insertHold(t, pool, id, authorized, "+300 milliseconds")

	s := NewSweeper(pool, 10, quietLogger())

	// The sweeper goroutine reports through a channel, not t.Fatal, because
	// t.Fatal must be called from the test goroutine.
	type sweepResult struct {
		won bool
		err error
	}
	resc := make(chan sweepResult, 1)
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			ok, err := s.ExpireHold(ctx, id)
			if err != nil || ok {
				resc <- sweepResult{won: ok, err: err}
				return
			}
			// Not expired yet, or the lock was taken by the capture and it
			// now says captured. Wait and try again until the deadline.
			time.Sleep(10 * time.Millisecond)
		}
		resc <- sweepResult{}
	}()

	// The capture side: take the row lock, run the capture UPDATE under it,
	// hold the lock for 500 ms, then commit. The sweeper's ExpireHold blocks
	// on the lock during that time.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin capture tx: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	if _, err := lockPayment(ctx, tx, id); err != nil {
		t.Fatalf("capture lockPayment: %v", err)
	}
	tag, err := tx.Exec(ctx, captureRaceSQL, [16]byte(id), captureAmount)
	if err != nil {
		t.Fatalf("capture UPDATE: %v", err)
	}
	captureRows := tag.RowsAffected()
	t.Logf("capture UPDATE affected %d rows", captureRows)

	time.Sleep(500 * time.Millisecond)
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("capture commit: %v", err)
	}

	var res sweepResult
	select {
	case res = <-resc:
	case <-time.After(5 * time.Second):
		t.Fatal("sweeper goroutine did not finish")
	}
	if res.err != nil {
		t.Fatalf("ExpireHold in sweeper goroutine: %v", res.err)
	}

	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}

	// Exactly one of the two outcomes must hold, and the sweeper's result
	// must agree with it.
	switch p.Status {
	case StatusCaptured:
		if captureRows != 1 {
			t.Errorf("status captured but capture affected %d rows, want 1", captureRows)
		}
		// The sweeper released only the open rest of the hold, never the
		// captured part (S9 with S9b).
		if !res.won {
			t.Error("status captured but the sweeper did not release the rest of the hold (S9)")
		}
		if p.Captured != captureAmount || p.Released != authorized-captureAmount {
			t.Errorf("captured=%d released=%d, want %d and %d", p.Captured, p.Released, captureAmount, authorized-captureAmount)
		}
	case StatusExpired:
		if captureRows != 0 {
			t.Errorf("status expired but capture affected %d rows, want 0", captureRows)
		}
		if !res.won {
			t.Error("status expired but sweeper reports it did not expire the hold")
		}
	default:
		t.Fatalf("status = %q, want captured or expired", p.Status)
	}

	// S9b in the database: captured_at, when set, is at or before expires_at.
	// captured_at is NULL for an expired row, and a NULL comparison is not a
	// boolean, so COALESCE treats NULL as fine. The CHECK constraint already
	// enforces this on write; the test asserts it on the committed row.
	var captureInTime bool
	err = pool.QueryRow(ctx,
		`SELECT COALESCE(captured_at <= expires_at, true) FROM payments WHERE id = $1`,
		[16]byte(id)).Scan(&captureInTime)
	if err != nil {
		t.Fatalf("read captured_at <= expires_at: %v", err)
	}
	if !captureInTime {
		t.Error("captured_at is after expires_at (S9b violated)")
	}

	// The money: released and captured together never exceed authorized.
	if p.Released+p.Captured > p.Authorized {
		t.Errorf("released %d + captured %d > authorized %d", p.Released, p.Captured, p.Authorized)
	}
}

// TestSweepRunLoop checks the Run loop end to end. A past hold and an expired
// idempotency key are set up first. Run ticks every 20 ms and the context is
// cancelled after 150 ms. Run must return context.Canceled, the hold must be
// expired, and the expired key must be deleted.
//
// Only the context that the test cancels ends Run. Run does not return an
// error for a clean shutdown, so context.Canceled is the expected return.
func TestSweepRunLoop(t *testing.T) {
	pool := sweepPool(t)
	ctx := context.Background()
	id := mustNewID(t)
	insertHold(t, pool, id, 700, "-1 second")

	// A finished key that expired an hour ago. The sweeper deletes it.
	_, err := pool.Exec(ctx,
		`INSERT INTO idempotency_keys (key, request_hash, status, expires_at)
		 VALUES ('old-key', $1, 'ok', now() - interval '1 hour')`,
		[]byte{0x01})
	if err != nil {
		t.Fatalf("insert expired idempotency key: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Cancel after 150 ms. AfterFunc runs cancel on its own goroutine, so the
	// test does not block here.
	time.AfterFunc(150*time.Millisecond, cancel)

	s := NewSweeper(pool, 10, quietLogger())
	err = s.Run(runCtx, 20*time.Millisecond)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}

	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}
	if p.Status != StatusExpired {
		t.Errorf("hold status = %q, want %q", p.Status, StatusExpired)
	}

	var keys int
	err = pool.QueryRow(ctx,
		`SELECT count(*) FROM idempotency_keys WHERE key = 'old-key'`).Scan(&keys)
	if err != nil {
		t.Fatalf("count idempotency keys: %v", err)
	}
	if keys != 0 {
		t.Errorf("expired idempotency key still present (count %d), want deleted", keys)
	}
}
