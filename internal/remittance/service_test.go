package remittance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/idempotency"
	"github.com/wonbyte/signa/internal/testdb"
	"github.com/wonbyte/signa/internal/uuid"
)

// These are integration tests for RecordRemittance and GetSettlement. They run
// against real Postgres through testdb.Pool, so they skip unless
// SIGNA_TEST_REMITTANCE_DSN is set. They check rules S1, S2, S10 and S10b from
// spec/README.md.

// remitTables is the truncation list for every test in this package that uses
// the database. It names every table the code writes.
var remitTables = []string{"remit_lines", "remit_claims", "idempotency_keys", "outbox", "inbox"}

// remitPool returns a migrated test pool with every remittance table emptied.
func remitPool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	return testdb.Pool(t, "remittance", remitTables...)
}

// mustNewClaimID returns a fresh claim id or fails the test.
func mustNewClaimID(t testing.TB) ClaimID {
	t.Helper()
	// Remittance never mints claim ids (claims does), so tests make a random
	// one with the shared uuid package.
	id, err := uuid.New()
	if err != nil {
		t.Fatalf("uuid.New: %v", err)
	}
	return ClaimID(id)
}

// insertClaim writes one remit_claims row directly with SQL, so a test can start
// from a claim in any state without going through the projection. The member id
// and service date are fixed, because the tests here do not look at them.
func insertClaim(t testing.TB, pool *pgxpool.Pool, id ClaimID, billed int64, status Status) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO remit_claims (claim_id, member_id, service_date, status, billed_minor, last_event_id)
		 VALUES ($1, 'member-1', '2026-03-01', $2, $3, $4)`,
		[16]byte(id), string(status), billed, [16]byte(mustNewClaimID(t)))
	if err != nil {
		t.Fatalf("insert claim %s: %v", id, err)
	}
}

// remitLineCount counts the settlement lines of one claim.
func remitLineCount(t testing.TB, pool *pgxpool.Pool, id ClaimID) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM remit_lines WHERE claim_id = $1`, [16]byte(id)).Scan(&n); err != nil {
		t.Fatalf("count lines of %s: %v", id, err)
	}
	return n
}

// countOutbox counts the outbox rows written with one topic.
func countOutbox(t testing.TB, pool *pgxpool.Pool, topic string) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox WHERE topic = $1`, topic).Scan(&n); err != nil {
		t.Fatalf("count outbox %s: %v", topic, err)
	}
	return n
}

// countKeys counts the idempotency rows for one key. Zero means the key was never
// claimed, which is what a Go-side input error must leave behind.
func countKeys(t testing.TB, pool *pgxpool.Pool, key string) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM idempotency_keys WHERE key = $1`, key).Scan(&n); err != nil {
		t.Fatalf("count keys %q: %v", key, err)
	}
	return n
}

// mustRecord calls RecordRemittance and fails the test on a Go error. It is for
// setup steps where the call is expected to succeed or be refused, not to error.
func mustRecord(t testing.TB, svc *Service, key string, id ClaimID, amount int64) Result {
	t.Helper()
	res, err := svc.RecordRemittance(context.Background(), key, id, amount)
	if err != nil {
		t.Fatalf("RecordRemittance(%q, %d): %v", key, amount, err)
	}
	return res
}

// sameResult reports whether two Results carry the same decision and the same
// settlement state. Times are compared by the caller only where it matters, so
// the check does not depend on the location a JSON replay gives a time value.
func sameResult(a, b Result) bool {
	if a.Rejected != b.Rejected || a.Reason != b.Reason {
		return false
	}
	if (a.Settlement == nil) != (b.Settlement == nil) {
		return false
	}
	if a.Settlement == nil {
		return true
	}
	x, y := a.Settlement, b.Settlement
	if x.ClaimID != y.ClaimID || x.MemberID != y.MemberID || x.Status != y.Status ||
		x.Billed != y.Billed || x.Settled != y.Settled || len(x.Lines) != len(y.Lines) {
		return false
	}
	for i := range x.Lines {
		if x.Lines[i].ID != y.Lines[i].ID || x.Lines[i].Amount != y.Lines[i].Amount ||
			x.Lines[i].TxnID != y.Lines[i].TxnID {
			return false
		}
	}
	return true
}

// TestClaimIDRoundTrip checks the ClaimID helpers. Ids are version 4 with the RFC
// 4122 variant, they are distinct, and String and ParseClaimID are inverses. A
// malformed string is refused. It is a unit test, with no database.
func TestClaimIDRoundTrip(t *testing.T) {
	seen := map[ClaimID]bool{}
	for i := 0; i < 50; i++ {
		id := mustNewClaimID(t)
		if seen[id] {
			t.Fatalf("duplicate id %s", id)
		}
		seen[id] = true
		if id[6]>>4 != 4 {
			t.Errorf("version nibble of %s = %x, want 4", id, id[6]>>4)
		}
		if id[8]>>6 != 2 {
			t.Errorf("variant bits of %s = %b, want 10", id, id[8]>>6)
		}
		back, err := ParseClaimID(id.String())
		if err != nil || back != id {
			t.Fatalf("round trip of %s = %s, %v", id, back, err)
		}
	}

	bad := []string{
		"",
		"3f2504e0-4f89-41d3-9a0c-0305e82c330",  // too short
		"3f2504e04-f89-41d3-9a0c-0305e82c3301", // dash in the wrong place
		"3f2504e0-4f89-41d3-9a0c-0305e82c330g", // not hex
	}
	for _, s := range bad {
		if _, err := ParseClaimID(s); err == nil {
			t.Errorf("ParseClaimID(%q) returned no error", s)
		}
	}
}

// TestRecordAccumulates records 300 and then 700 on a claim billed 1000. Both
// are accepted, the settled total reaches 1000, and the two lines are kept in
// the order they were written (S10).
func TestRecordAccumulates(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)

	first := mustRecord(t, svc, "rec-300", id, 300)
	second := mustRecord(t, svc, "rec-700", id, 700)
	if first.Rejected || second.Rejected {
		t.Fatalf("accepted records were refused: first=%+v second=%+v", first, second)
	}
	if second.Settlement == nil || second.Settlement.Settled != 1000 {
		t.Fatalf("settled after 300 and 700 = %+v, want 1000", second.Settlement)
	}

	got, err := GetSettlement(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetSettlement: %v", err)
	}
	if got.Settled != 1000 || got.Billed != 1000 || got.Status != StatusBilled {
		t.Fatalf("settlement = settled %d billed %d status %s, want 1000 1000 billed",
			got.Settled, got.Billed, got.Status)
	}
	if len(got.Lines) != 2 || got.Lines[0].Amount != 300 || got.Lines[1].Amount != 700 {
		t.Fatalf("lines = %+v, want amounts 300 then 700", got.Lines)
	}
	if got.Lines[0].TxnID != "rec-300" || got.Lines[1].TxnID != "rec-700" {
		t.Fatalf("txn ids = %q, %q; want the idempotency keys", got.Lines[0].TxnID, got.Lines[1].TxnID)
	}
}

// TestRecordOverBilled checks the S10 guard. After 1000 is settled on a claim
// billed 1000, one more minor unit is refused with over_billed, and no line is
// written.
func TestRecordOverBilled(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)
	mustRecord(t, svc, "fill-300", id, 300)
	mustRecord(t, svc, "fill-700", id, 700)

	res := mustRecord(t, svc, "over-1", id, 1)
	if !res.Rejected || res.Reason != "over_billed" {
		t.Fatalf("over-billed record = %+v, want rejected over_billed", res)
	}
	if res.Settlement == nil || res.Settlement.Settled != 1000 {
		t.Fatalf("refusal settlement = %+v, want the state at refusal (settled 1000)", res.Settlement)
	}
	if n := remitLineCount(t, pool, id); n != 2 {
		t.Fatalf("lines after refusal = %d, want 2 (S10: refusal writes nothing)", n)
	}
}

// TestRecordRefusals covers the other refusal reasons. A reversed claim refuses
// with claim_reversed and a claim that does not exist refuses with not_found. A
// refusal reports the state it found, and not_found reports no state.
func TestRecordRefusals(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	reversed := mustNewClaimID(t)
	insertClaim(t, pool, reversed, 1000, StatusReversed)

	tests := []struct {
		name       string
		id         ClaimID
		wantReason string
	}{
		{name: "reversed claim", id: reversed, wantReason: "claim_reversed"},
		{name: "unknown claim", id: mustNewClaimID(t), wantReason: "not_found"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res, err := svc.RecordRemittance(ctx, "refuse-"+tc.name, tc.id, 100)
			if err != nil {
				t.Fatalf("RecordRemittance: Go error %v, want a refusal", err)
			}
			if !res.Rejected || res.Reason != tc.wantReason {
				t.Fatalf("result = %+v, want rejected %s", res, tc.wantReason)
			}
			if n := remitLineCount(t, pool, tc.id); n != 0 {
				t.Fatalf("lines = %d, want 0 after a refusal", n)
			}
		})
	}

	// The reversed claim still reports its own state; the unknown one has none.
	res, _ := svc.RecordRemittance(ctx, "refuse-state", reversed, 1)
	if res.Settlement == nil || res.Settlement.Status != StatusReversed {
		t.Fatalf("reversed refusal settlement = %+v, want status reversed", res.Settlement)
	}
	res, _ = svc.RecordRemittance(ctx, "refuse-none", mustNewClaimID(t), 1)
	if res.Settlement != nil {
		t.Fatalf("not_found refusal settlement = %+v, want nil", res.Settlement)
	}
}

// TestRecordInvalidAmount checks that a zero or negative amount is refused with
// ErrInvalidAmount before anything is claimed. The key row must not exist after
// the call, so the same key can be used later with a valid amount.
func TestRecordInvalidAmount(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)

	for _, amount := range []int64{0, -1, -500} {
		key := fmt.Sprintf("bad-%d", amount)
		_, err := svc.RecordRemittance(context.Background(), key, id, amount)
		if !errors.Is(err, ErrInvalidAmount) {
			t.Fatalf("amount %d: err = %v, want ErrInvalidAmount", amount, err)
		}
		if n := countKeys(t, pool, key); n != 0 {
			t.Fatalf("amount %d: %d key rows, want 0 (input error claims nothing)", amount, n)
		}
	}
	if n := remitLineCount(t, pool, id); n != 0 {
		t.Fatalf("lines = %d, want 0", n)
	}
}

// TestRecordReplay checks S1 for RecordRemittance. A retry with the same key and
// the same amount returns the same Result and writes no second line. The rule
// holds for a stored refusal too, so an over_billed answer is replayed as
// over_billed.
func TestRecordReplay(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)

	accepted := mustRecord(t, svc, "replay-acc", id, 400)
	again, err := svc.RecordRemittance(ctx, "replay-acc", id, 400)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if !sameResult(accepted, again) {
		t.Fatalf("replay = %+v, first = %+v; want the same Result (S1)", again, accepted)
	}
	if n := remitLineCount(t, pool, id); n != 1 {
		t.Fatalf("lines after replay = %d, want 1 (S1)", n)
	}

	// Fill the claim, so the next key is refused, then replay the refusal.
	mustRecord(t, svc, "replay-fill", id, 600)
	refused := mustRecord(t, svc, "replay-over", id, 50)
	if !refused.Rejected || refused.Reason != "over_billed" {
		t.Fatalf("setup refusal = %+v, want over_billed", refused)
	}
	replayed, err := svc.RecordRemittance(ctx, "replay-over", id, 50)
	if err != nil {
		t.Fatalf("replay of refusal: %v", err)
	}
	if !sameResult(refused, replayed) {
		t.Fatalf("replayed refusal = %+v, want %+v (S1, design fact 2)", replayed, refused)
	}
	if n := remitLineCount(t, pool, id); n != 2 {
		t.Fatalf("lines = %d, want 2 (the refusal replay wrote nothing)", n)
	}
}

// TestRecordRequestMismatch checks that reusing a key with a different amount is
// a Go error, not a second write. The first request stands and the claim keeps
// one line.
func TestRecordRequestMismatch(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)

	mustRecord(t, svc, "mismatch", id, 300)
	_, err := svc.RecordRemittance(ctx, "mismatch", id, 301)
	if !errors.Is(err, idempotency.ErrRequestMismatch) {
		t.Fatalf("err = %v, want idempotency.ErrRequestMismatch", err)
	}
	if n := remitLineCount(t, pool, id); n != 1 {
		t.Fatalf("lines = %d, want 1", n)
	}
}

// TestRecordConcurrent runs ten calls of 200 at the same time on a claim billed
// 1000, each with its own key. Exactly five fit under the bound. The other five
// are refused with over_billed, and the settled total is 1000 (S10). The claim
// row lock is what keeps two calls from both reading 800 and both accepting.
func TestRecordConcurrent(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)

	const n = 10
	results := make([]Result, n)
	errs := make([]error, n)

	// start holds every goroutine until all are ready, so they contend together.
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = svc.RecordRemittance(ctx, fmt.Sprintf("conc-%d", i), id, 200)
		}(i)
	}
	close(start)
	wg.Wait()

	accepted, refused := 0, 0
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Errorf("record %d: Go error %v", i, errs[i])
			continue
		}
		if results[i].Rejected {
			if results[i].Reason != "over_billed" {
				t.Errorf("record %d: reason %q, want over_billed", i, results[i].Reason)
			}
			refused++
			continue
		}
		accepted++
	}
	if accepted != 5 || refused != 5 {
		t.Fatalf("accepted = %d, refused = %d; want 5 and 5", accepted, refused)
	}

	got, err := GetSettlement(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetSettlement: %v", err)
	}
	if got.Settled != 1000 || len(got.Lines) != 5 {
		t.Fatalf("settled = %d, lines = %d; want 1000 and 5", got.Settled, len(got.Lines))
	}
}

// TestRecordOutboxEvents checks that each accepted record writes one
// remittance.settlement.recorded event in the outbox, and a refusal writes none
// (S5). The payloads carry the settled total after each accepted call.
func TestRecordOutboxEvents(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)

	mustRecord(t, svc, "ev-1", id, 300)
	mustRecord(t, svc, "ev-2", id, 600)
	mustRecord(t, svc, "ev-refused", id, 500) // 300 + 600 + 500 > 1000

	if n := countOutbox(t, pool, TopicSettlementRecorded); n != 2 {
		t.Fatalf("recorded events = %d, want 2 (one per accepted record, none for the refusal)", n)
	}

	rows, err := pool.Query(ctx,
		`SELECT payload FROM outbox WHERE topic = $1 ORDER BY id`, TopicSettlementRecorded)
	if err != nil {
		t.Fatalf("read outbox: %v", err)
	}
	defer rows.Close()
	var settled []int64
	for rows.Next() {
		var body []byte
		if err := rows.Scan(&body); err != nil {
			t.Fatalf("scan payload: %v", err)
		}
		var ev SettlementEvent
		if err := json.Unmarshal(body, &ev); err != nil {
			t.Fatalf("decode event: %v", err)
		}
		if ev.Op != "record" || ev.ClaimID != id.String() {
			t.Errorf("event = %+v, want op record for %s", ev, id)
		}
		settled = append(settled, ev.Settled)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate outbox: %v", err)
	}
	if len(settled) != 2 || settled[0] != 300 || settled[1] != 900 {
		t.Fatalf("event settled totals = %v, want [300 900]", settled)
	}
}

// TestS2RemitLinesAppendOnly checks the S2 backstop: after a line is committed, a
// raw UPDATE and a raw DELETE on remit_lines must both fail with an error that
// names S2, and the line must be unchanged afterward.
func TestS2RemitLinesAppendOnly(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	id := mustNewClaimID(t)
	insertClaim(t, pool, id, 1000, StatusBilled)
	mustRecord(t, svc, "s2-line", id, 300)

	for _, tc := range []struct{ name, sql string }{
		{name: "update", sql: `UPDATE remit_lines SET amount = 1`},
		{name: "delete", sql: `DELETE FROM remit_lines`},
	} {
		_, err := pool.Exec(ctx, tc.sql)
		if err == nil {
			t.Fatalf("%s succeeded on remit_lines; S2 trigger missing", tc.name)
		}
		if !strings.Contains(err.Error(), "S2") {
			t.Fatalf("%s error = %v, want it to mention S2", tc.name, err)
		}
	}

	got, err := GetSettlement(ctx, pool, id)
	if err != nil {
		t.Fatalf("GetSettlement: %v", err)
	}
	if got.Settled != 300 || len(got.Lines) != 1 {
		t.Fatalf("settlement after rejected UPDATE/DELETE = settled %d, %d lines; want 300 and 1",
			got.Settled, len(got.Lines))
	}
}

// TestS10DBBackstop checks the S10 backstop in the database, not in Go. A raw
// transaction that pushes settled above billed must fail at COMMIT with an error
// naming S10, even though each INSERT on its own succeeds. A negative total is
// refused the same way. This is the path that protects the bound when a bug skips
// the Go guard.
func TestS10DBBackstop(t *testing.T) {
	pool := remitPool(t)
	ctx := context.Background()

	tests := []struct {
		name    string
		amounts []int64
	}{
		{name: "one line over billed", amounts: []int64{1001}},
		{name: "two lines over billed", amounts: []int64{600, 600}},
		{name: "negative total", amounts: []int64{-1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			id := mustNewClaimID(t)
			insertClaim(t, pool, id, 1000, StatusBilled)

			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			for i, amt := range tc.amounts {
				if _, err := tx.Exec(ctx,
					`INSERT INTO remit_lines (claim_id, txn_id, amount) VALUES ($1, $2, $3)`,
					[16]byte(id), fmt.Sprintf("raw-%d", i), amt); err != nil {
					t.Fatalf("raw insert %d should succeed until commit: %v", amt, err)
				}
			}
			err = tx.Commit(ctx)
			if err == nil {
				t.Fatal("commit succeeded; S10 backstop missing")
			}
			if !strings.Contains(err.Error(), "S10") {
				t.Fatalf("commit error = %v, want it to mention S10", err)
			}
		})
	}
}

// TestGetSettlementNotFound checks that GetSettlement reports an unknown claim
// with ErrNotFound, so callers can tell it apart from a database failure.
func TestGetSettlementNotFound(t *testing.T) {
	pool := remitPool(t)
	_, err := GetSettlement(context.Background(), pool, mustNewClaimID(t))
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

// TestRecordNotFoundIsNotStored checks the one refusal that is not stored under
// the idempotency key (S1, design fact 2). remit_claims is a lagging projection,
// so not_found can be temporary. The first call is refused and leaves no key row.
// After the projection lands (the claim row appears), a retry with the same key
// and the same request is decided again and succeeds. Other refusals stay stored;
// that is covered by TestRecordReplay and TestRecordRefusals.
func TestRecordNotFoundIsNotStored(t *testing.T) {
	pool := remitPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	id := mustNewClaimID(t)
	const key = "late-projection"

	res, err := svc.RecordRemittance(ctx, key, id, 100)
	if err != nil {
		t.Fatalf("first call: %v", err)
	}
	if !res.Rejected || res.Reason != "not_found" {
		t.Fatalf("first call = %+v, want rejected not_found", res)
	}
	if n := countKeys(t, pool, key); n != 0 {
		t.Fatalf("key rows after not_found = %d, want 0 (key must be released)", n)
	}

	// The claims event is consumed: the projection row appears.
	insertClaim(t, pool, id, 1000, StatusBilled)

	res, err = svc.RecordRemittance(ctx, key, id, 100)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if res.Rejected || res.Settlement == nil || res.Settlement.Settled != 100 {
		t.Fatalf("retry = %+v, want accepted with settled 100", res)
	}
	if n := remitLineCount(t, pool, id); n != 1 {
		t.Fatalf("lines = %d, want 1", n)
	}
	if n := countKeys(t, pool, key); n != 1 {
		t.Fatalf("key rows after success = %d, want 1", n)
	}
}
