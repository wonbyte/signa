package payments

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests cover two review findings about expiry:
//
//   - S9 for partly captured holds: the sweeper must release the open rest of
//     a hold whatever the payment's status (authorized, captured, refunded).
//   - Design fact 7 with a lock wait: a time decision made under a row lock
//     must use the clock read AFTER the lock, not the transaction start that
//     now() returns.

// waitForLockWaiter polls pg_stat_activity until a backend in this database
// is blocked on a row lock of the payments table (a SELECT ... FOR UPDATE
// waiting for another transaction). It fails the test after 5 s. The filter
// on the query text skips the advisory-lock waiters of testdb, which wait on
// a lock too but run a different statement.
func waitForLockWaiter(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		err := pool.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_stat_activity
			  WHERE datname = current_database()
			    AND wait_event_type = 'Lock'
			    AND query LIKE '%FROM payments%FOR UPDATE%'`).Scan(&n)
		if err != nil {
			t.Fatalf("read pg_stat_activity: %v", err)
		}
		if n > 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no backend started waiting on the payment row lock within 5s")
}

// waitPastExpiry polls the Postgres clock until it is past the expires_at of
// payment id. It uses the database clock, the same clock the code under test
// uses, so the test does not depend on the Go clock agreeing with Postgres.
func waitPastExpiry(t *testing.T, pool *pgxpool.Pool, id PaymentID) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var past bool
		err := pool.QueryRow(context.Background(),
			`SELECT clock_timestamp() > expires_at FROM payments WHERE id = $1`, [16]byte(id)).Scan(&past)
		if err != nil {
			t.Fatalf("read expiry of %s: %v", id, err)
		}
		if past {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("payment %s did not pass expires_at within 10s", id)
}

// TestSweepExpireRemainingHold checks S9 for payments that are no longer
// status authorized but still have money on hold. Each case builds a real
// payment through the Service (so the ledger has its authorize, capture and
// refund rows), waits until the hold is past expires_at by the database
// clock, and runs one ExpireOnce pass.
//
// The pass must find the payment (the finder query and the partial index
// cover every status), release exactly the open rest authorized - captured -
// released, keep the status (captured or refunded money stays moved), write
// one hold -> patient ledger pair under the expire txn id, and keep S3b. A
// second pass must find nothing.
func TestSweepExpireRemainingHold(t *testing.T) {
	tests := []struct {
		name       string
		authorized int64
		capture    int64
		refund     int64 // 0 means no refund
		wantStatus Status
	}{
		{name: "partly captured", authorized: 1000, capture: 300, wantStatus: StatusCaptured},
		{name: "partly captured then refunded", authorized: 1000, capture: 300, refund: 100, wantStatus: StatusRefunded},
		{name: "untouched hold still expires", authorized: 1000, wantStatus: StatusExpired},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := srvPool(t)
			ctx := context.Background()
			svc := NewService(pool, time.Hour)

			// A one second hold: long enough for the capture and refund to
			// land before expires_at, short enough to keep the test quick.
			auth, err := svc.Authorize(ctx, "k-auth", tc.authorized, time.Second)
			if err != nil {
				t.Fatalf("Authorize: %v", err)
			}
			id := auth.PaymentID
			if tc.capture > 0 {
				svcMustCapture(t, svc, "k-cap", id, tc.capture)
			}
			if tc.refund > 0 {
				svcMustRefund(t, svc, "k-ref", id, tc.refund)
			}
			waitPastExpiry(t, pool, id)

			s := NewSweeper(pool, 10, quietLogger())
			n, err := s.ExpireOnce(ctx)
			if err != nil {
				t.Fatalf("ExpireOnce: %v", err)
			}
			if n != 1 {
				t.Fatalf("ExpireOnce expired %d holds, want 1", n)
			}

			p, err := GetPayment(ctx, pool, id)
			if err != nil {
				t.Fatalf("GetPayment: %v", err)
			}
			wantReleased := tc.authorized - tc.capture
			if p.Status != tc.wantStatus || p.Released != wantReleased ||
				p.Captured != tc.capture || p.Refunded != tc.refund {
				t.Errorf("after expiry: status=%s released=%d captured=%d refunded=%d, want %s/%d/%d/%d",
					p.Status, p.Released, p.Captured, p.Refunded, tc.wantStatus, wantReleased, tc.capture, tc.refund)
			}
			// The expiry txn is one hold -> patient pair for the rest only.
			if got := countLedgerRows(t, pool, expireTxnPrefix+id.String()); got != 2 {
				t.Errorf("expire txn ledger rows = %d, want 2", got)
			}
			var hold, patient int64
			err = pool.QueryRow(ctx,
				`SELECT COALESCE(SUM(amount) FILTER (WHERE account = 'hold'), 0)::bigint,
				        COALESCE(SUM(amount) FILTER (WHERE account = 'patient'), 0)::bigint
				   FROM ledger_entries WHERE txn_id = $1`, expireTxnPrefix+id.String()).Scan(&hold, &patient)
			if err != nil {
				t.Fatalf("sum expire txn: %v", err)
			}
			if hold != -wantReleased || patient != wantReleased {
				t.Errorf("expire txn hold=%d patient=%d, want %d and %d", hold, patient, -wantReleased, wantReleased)
			}
			// S3b: the stored amounts still equal the ledger sums, and the
			// hold account is now empty.
			svcCheckS3b(t, pool, id)

			// The event carries the full state after the release.
			rows := readOutbox(t, pool)
			last := rows[len(rows)-1]
			if last.topic != TopicPaymentExpired || last.event.Status != tc.wantStatus ||
				last.event.Released != wantReleased || last.event.Captured != tc.capture {
				t.Errorf("expired event = %+v", last)
			}

			// Nothing is left on hold, so a second pass finds nothing.
			n, err = s.ExpireOnce(ctx)
			if err != nil || n != 0 {
				t.Errorf("second ExpireOnce = %d, %v; want 0, nil", n, err)
			}
		})
	}
}

// TestExpirableQueryUsesPartialIndex checks that the finder query and the
// partial index payments_expires_at_idx agree: with sequential scans turned
// off, the plan for selectExpirableSQL must use the index. If the index
// predicate and the query's WHERE clause drift apart, Postgres can no longer
// prove the query is covered and this test fails.
func TestExpirableQueryUsesPartialIndex(t *testing.T) {
	pool := sweepPool(t)
	ctx := context.Background()

	// SET is per session, so pin one connection for both statements.
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SET enable_seqscan = off`); err != nil {
		t.Fatalf("set enable_seqscan: %v", err)
	}
	// Reset the setting before the connection goes back to the pool.
	defer func() { _, _ = conn.Exec(context.Background(), `RESET enable_seqscan`) }()

	rows, err := conn.Query(ctx, `EXPLAIN `+selectExpirableSQL, 10)
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan plan: %v", err)
		}
		plan = append(plan, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("plan rows: %v", err)
	}
	if text := strings.Join(plan, "\n"); !strings.Contains(text, "payments_expires_at_idx") {
		t.Fatalf("finder query does not use payments_expires_at_idx:\n%s", text)
	}
}

// TestCaptureAfterLockWaitPastExpiry checks design fact 7 and S9b when a
// capture waits on the row lock. The capture's transaction starts while the
// hold is still open, then blocks on the row lock held by another
// transaction until the hold has expired by the database clock. When it gets
// the lock, it must decide with the clock read after the lock and refuse
// with hold_expired. A decision with now() (the transaction start) would
// accept it and write a back-dated captured_at.
func TestCaptureAfterLockWaitPastExpiry(t *testing.T) {
	pool := svcPool(t)
	ctx := context.Background()
	svc := NewService(pool, time.Hour)

	auth, err := svc.Authorize(ctx, "k-auth", 1000, time.Second)
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}
	id := auth.PaymentID

	// The blocker holds the row lock the way any concurrent writer would.
	blocker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin blocker: %v", err)
	}
	defer func() { _ = blocker.Rollback(context.Background()) }()
	if _, err := lockPayment(ctx, blocker, id); err != nil {
		t.Fatalf("blocker lock: %v", err)
	}

	// Start the capture while the hold is open. It claims its key and then
	// waits on the row lock.
	type capResult struct {
		res Result
		err error
	}
	done := make(chan capResult, 1)
	go func() {
		r, err := svc.Capture(ctx, "k-cap", id, 400)
		done <- capResult{res: r, err: err}
	}()
	waitForLockWaiter(t, pool)

	// Hold the lock until the hold is past expires_at, then let go.
	waitPastExpiry(t, pool, id)
	if err := blocker.Commit(ctx); err != nil {
		t.Fatalf("blocker commit: %v", err)
	}

	var got capResult
	select {
	case got = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("capture did not finish")
	}
	if got.err != nil {
		t.Fatalf("Capture: %v", got.err)
	}
	if !got.res.Rejected || got.res.Reason != reasonHoldExpired {
		t.Fatalf("Capture after lock wait past expiry = %+v, want rejected hold_expired", got.res)
	}
	if n := svcTxnRows(t, pool, "k-cap"); n != 0 {
		t.Errorf("ledger rows for refused capture = %d, want 0", n)
	}
	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}
	if p.Captured != 0 || p.CapturedAt != nil || p.Status != StatusAuthorized {
		t.Errorf("payment after refused capture = %+v, want untouched", p)
	}
}

// TestCapturedAtIsLockTime checks that captured_at is the real time the
// capture ran under the lock, not the start of its transaction. The capture
// starts, waits on the row lock for a while, and then succeeds (the hold is
// long). captured_at must be after the moment the blocker released the lock.
func TestCapturedAtIsLockTime(t *testing.T) {
	pool := svcPool(t)
	ctx := context.Background()
	svc := NewService(pool, time.Hour)
	auth := svcMustAuthorize(t, svc, "k-auth", 1000)
	id := auth.PaymentID

	blocker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin blocker: %v", err)
	}
	defer func() { _ = blocker.Rollback(context.Background()) }()
	if _, err := lockPayment(ctx, blocker, id); err != nil {
		t.Fatalf("blocker lock: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := svc.Capture(ctx, "k-cap", id, 400)
		done <- err
	}()
	waitForLockWaiter(t, pool)

	// Keep the capture waiting, then read the database clock just before
	// the lock is released. captured_at must not be earlier than this.
	time.Sleep(200 * time.Millisecond)
	var released time.Time
	if err := pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&released); err != nil {
		t.Fatalf("read clock: %v", err)
	}
	if err := blocker.Commit(ctx); err != nil {
		t.Fatalf("blocker commit: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("capture did not finish")
	}

	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}
	if p.CapturedAt == nil || p.CapturedAt.Before(released) {
		t.Fatalf("captured_at = %v, want at or after the lock release %v (not the transaction start)", p.CapturedAt, released)
	}
}

// TestSweepExpireAfterLockWaitPastExpiry checks design fact 7 for the
// sweeper. ExpireHold starts while the hold is open and waits on the row
// lock until the hold has expired. With the clock read after the lock it
// must release the hold. A check against now() (its transaction start)
// would wrongly see the hold as still open and skip it.
func TestSweepExpireAfterLockWaitPastExpiry(t *testing.T) {
	pool := sweepPool(t)
	ctx := context.Background()
	id := mustNewID(t)
	insertHold(t, pool, id, 1000, "1 second")

	blocker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin blocker: %v", err)
	}
	defer func() { _ = blocker.Rollback(context.Background()) }()
	if _, err := lockPayment(ctx, blocker, id); err != nil {
		t.Fatalf("blocker lock: %v", err)
	}

	type sweepResult struct {
		ok  bool
		err error
	}
	done := make(chan sweepResult, 1)
	s := NewSweeper(pool, 10, quietLogger())
	go func() {
		ok, err := s.ExpireHold(ctx, id)
		done <- sweepResult{ok: ok, err: err}
	}()
	waitForLockWaiter(t, pool)
	waitPastExpiry(t, pool, id)
	if err := blocker.Commit(ctx); err != nil {
		t.Fatalf("blocker commit: %v", err)
	}

	var got sweepResult
	select {
	case got = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("ExpireHold did not finish")
	}
	if got.err != nil || !got.ok {
		t.Fatalf("ExpireHold after lock wait past expiry = %v, %v; want true, nil", got.ok, got.err)
	}
	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}
	if p.Status != StatusExpired || p.Released != 1000 {
		t.Errorf("after expiry: status=%s released=%d, want expired/1000", p.Status, p.Released)
	}
}
