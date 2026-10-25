package remittance

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// These are integration tests for the S10b adjust job. They run against real
// Postgres through testdb.Pool and skip unless SIGNA_TEST_REMITTANCE_DSN is set.
// They check that a reversed claim with settled money ends at zero, that the
// job is idempotent, and that it leaves billed claims alone.

// setReversed flips a claim to reversed with a raw UPDATE. It stands in for the
// projection, so the adjust tests need not run the consumer.
func setReversed(t testing.TB, pool *pgxpool.Pool, id ClaimID) {
	t.Helper()
	if _, err := pool.Exec(context.Background(),
		`UPDATE remit_claims SET status = 'reversed' WHERE claim_id = $1`, [16]byte(id)); err != nil {
		t.Fatalf("reverse claim %s: %v", id, err)
	}
}

// adjustLineCount counts the adjustment lines of one claim, the ones whose txn id
// starts with the adjust prefix.
func adjustLineCount(t testing.TB, pool *pgxpool.Pool, id ClaimID) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM remit_lines WHERE claim_id = $1 AND txn_id = $2`,
		[16]byte(id), adjustTxnPrefix+id.String()).Scan(&n); err != nil {
		t.Fatalf("count adjustment lines of %s: %v", id, err)
	}
	return n
}

// TestAdjustReversedClaim checks S10b. A claim billed 1000 with 600 settled is
// reversed. One pass writes a single adjustment of -600 with the txn id
// adjust:<claim id>, the settled total becomes zero, and the adjusted event is
// published. A second pass finds nothing to do.
func TestAdjustReversedClaim(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)
	mustRecord(t, svc, "adj-remit", id, 600)
	setReversed(t, pool, id)

	a := NewAdjuster(pool, 10, quietLogger())
	n, err := a.AdjustOnce(ctx)
	if err != nil {
		t.Fatalf("AdjustOnce: %v", err)
	}
	if n != 1 {
		t.Fatalf("AdjustOnce = %d, want 1", n)
	}

	got, err := GetSettlement(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetSettlement: %v", err)
	}
	if got.Settled != 0 {
		t.Fatalf("settled after adjust = %d, want 0 (S10b)", got.Settled)
	}
	if len(got.Lines) != 2 || got.Lines[1].Amount != -600 {
		t.Fatalf("lines = %+v, want the 600 remit then a -600 adjustment", got.Lines)
	}
	if got.Lines[1].TxnID != "adjust:"+id.String() {
		t.Fatalf("adjustment txn id = %q, want adjust:%s", got.Lines[1].TxnID, id)
	}
	if n := countOutbox(t, pool, TopicSettlementAdjusted); n != 1 {
		t.Fatalf("adjusted events = %d, want 1", n)
	}

	again, err := a.AdjustOnce(ctx)
	if err != nil {
		t.Fatalf("second AdjustOnce: %v", err)
	}
	if again != 0 {
		t.Fatalf("second AdjustOnce = %d, want 0 (idempotent)", again)
	}
	if n := adjustLineCount(t, pool, id); n != 1 {
		t.Fatalf("adjustment lines = %d, want 1", n)
	}
}

// TestAdjustLeavesBilledAlone checks that the job touches only reversed claims. A
// billed claim with money settled is not adjusted, so its settled total and its
// lines stay as they are.
func TestAdjustLeavesBilledAlone(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)
	mustRecord(t, svc, "billed-remit", id, 600)

	n, err := NewAdjuster(pool, 10, quietLogger()).AdjustOnce(ctx)
	if err != nil {
		t.Fatalf("AdjustOnce: %v", err)
	}
	if n != 0 {
		t.Fatalf("AdjustOnce = %d, want 0 for a billed claim", n)
	}
	got, err := GetSettlement(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetSettlement: %v", err)
	}
	if got.Settled != 600 || len(got.Lines) != 1 {
		t.Fatalf("billed claim settled = %d with %d lines, want 600 and 1", got.Settled, len(got.Lines))
	}
}

// TestAdjustBatchOne checks the batch bound with two reversed claims. Each pass
// reads at most one candidate, so the passes adjust one claim, then the other,
// then find nothing. This shows the backlog is worked off in bounded steps.
func TestAdjustBatchOne(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		id := mustNewClaimID(t)
		insertClaim(t, pool, id, 1000, StatusBilled)
		mustRecord(t, svc, "batch-remit-"+id.String(), id, 100)
		setReversed(t, pool, id)
	}

	a := NewAdjuster(pool, 1, quietLogger())
	for i, want := range []int{1, 1, 0} {
		got, err := a.AdjustOnce(ctx)
		if err != nil {
			t.Fatalf("pass %d: AdjustOnce: %v", i+1, err)
		}
		if got != want {
			t.Fatalf("pass %d: AdjustOnce = %d, want %d", i+1, got, want)
		}
	}
	if n := countOutbox(t, pool, TopicSettlementAdjusted); n != 2 {
		t.Fatalf("adjusted events = %d, want 2", n)
	}
}

// TestAdjustRejectsBadBatch checks that a batch that is not positive is reported
// by AdjustOnce, before any query runs.
func TestAdjustRejectsBadBatch(t *testing.T) {
	pool := remitPool(t)
	if _, err := NewAdjuster(pool, 0, quietLogger()).AdjustOnce(context.Background()); err == nil {
		t.Fatal("AdjustOnce with batch 0 returned nil error")
	}
}

// TestAdjustRunLoop checks the liveness loop. Run performs a pass at once, so a
// reversed claim is cleared without waiting for the first tick. Run stops with the
// context error on shutdown.
func TestAdjustRunLoop(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)
	mustRecord(t, svc, "loop-remit", id, 250)
	setReversed(t, pool, id)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := NewAdjuster(pool, 10, quietLogger()).Run(ctx, time.Hour)
	if err == nil || ctx.Err() == nil {
		t.Fatalf("Run returned %v, want the context error after shutdown", err)
	}

	got, gerr := GetSettlement(context.Background(), pool, id)
	if gerr != nil {
		t.Fatalf("GetSettlement: %v", gerr)
	}
	if got.Settled != 0 {
		t.Fatalf("settled after Run = %d, want 0 (the first pass runs at once)", got.Settled)
	}
}

// TestAdjustContinuesPastFailingClaim checks S10b liveness. Two reversed claims
// have money settled. A trigger makes the outbox insert fail for the first claim
// in candidate order (ORDER BY claim_id), which is a realistic stand-in for a
// row that keeps failing. One pass must still adjust the second claim, must
// return the error of the first, and must leave the first as a candidate for the
// next pass. Before the fix the pass stopped at the first error and the second
// claim was never reached.
func TestAdjustContinuesPastFailingClaim(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	// Order the two ids the way candidatesSQL does, so bad is always tried first.
	bad, good := mustNewClaimID(t), mustNewClaimID(t)
	if bad.String() > good.String() {
		bad, good = good, bad
	}
	for _, id := range []ClaimID{bad, good} {
		insertClaim(t, pool, id, 1000, StatusBilled)
		mustRecord(t, svc, "fail-remit-"+id.String(), id, 100)
		setReversed(t, pool, id)
	}

	// The trigger raises for the adjusted event of the bad claim only. The
	// function name is unique to this test and is removed at the end, so other
	// tests that share the database never see it.
	_, err := pool.Exec(ctx, `
CREATE FUNCTION adjust_test_fail() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.aggregate_id = '`+bad.String()+`' AND NEW.topic = '`+TopicSettlementAdjusted+`' THEN
        RAISE EXCEPTION 'forced failure for the adjust test';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER adjust_test_fail_trg BEFORE INSERT ON outbox
    FOR EACH ROW EXECUTE FUNCTION adjust_test_fail();`)
	if err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DROP TRIGGER IF EXISTS adjust_test_fail_trg ON outbox;
DROP FUNCTION IF EXISTS adjust_test_fail();`)
	})

	a := NewAdjuster(pool, 10, quietLogger())
	got, err := a.AdjustOnce(ctx)
	if err == nil {
		t.Fatal("AdjustOnce returned nil, want the error of the failing claim")
	}
	if !strings.Contains(err.Error(), bad.String()) {
		t.Fatalf("error %q does not name the failing claim %s", err, bad)
	}
	if got != 1 {
		t.Fatalf("adjusted = %d, want 1 (the good claim)", got)
	}
	if n := adjustLineCount(t, pool, good); n != 1 {
		t.Fatalf("good claim adjustment lines = %d, want 1", n)
	}
	if n := adjustLineCount(t, pool, bad); n != 0 {
		t.Fatalf("bad claim adjustment lines = %d, want 0 (rolled back)", n)
	}
}
