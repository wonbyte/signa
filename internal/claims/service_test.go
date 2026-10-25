package claims

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/idempotency"
	"github.com/wonbyte/signa/internal/testdb"
)

// These are integration tests for the claims operations. They run against real
// Postgres through testdb.Pool, so they skip unless SIGNA_TEST_CLAIMS_DSN is set.
// They check rules C1 to C4 and S1 from spec/README.md.

// svcPool returns a migrated test pool with every claims table emptied, so each
// test starts with no members, claims, keys or events. Call it once per test:
// testdb.Pool holds an advisory lock for the whole test.
func svcPool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	return testdb.Pool(t, "claims", "claims", "members", "idempotency_keys", "outbox", "inbox")
}

// day returns the calendar date at UTC midnight, the form the service stores.
func day(y int, m time.Month, d int) time.Time {
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// insertMember writes one member row through raw SQL, so the test does not depend
// on the service under test to create its own fixtures.
func insertMember(t testing.TB, pool *pgxpool.Pool, m Member) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO members (member_id, plan_id, active, copay_minor, coverage_start, coverage_end)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		m.MemberID, m.PlanID, m.Active, m.Copay, m.CoverageStart, m.CoverageEnd)
	if err != nil {
		t.Fatalf("insert member %s: %v", m.MemberID, err)
	}
}

// seedMembers writes the four fixture members the tests use:
//
//	m-active    active, open ended coverage from 2020-01-01, copay 1000
//	m-inactive  inactive, otherwise like m-active
//	m-expired   coverage ends 2024-12-31
//	m-future    coverage starts 2030-01-01
func seedMembers(t testing.TB, pool *pgxpool.Pool) {
	t.Helper()
	start := day(2020, 1, 1)
	end := day(2024, 12, 31)
	insertMember(t, pool, Member{MemberID: "m-active", PlanID: "plan-a", Active: true, Copay: 1000, CoverageStart: start})
	insertMember(t, pool, Member{MemberID: "m-inactive", PlanID: "plan-a", Active: false, Copay: 1000, CoverageStart: start})
	insertMember(t, pool, Member{MemberID: "m-expired", PlanID: "plan-a", Active: true, Copay: 1000, CoverageStart: start, CoverageEnd: &end})
	insertMember(t, pool, Member{MemberID: "m-future", PlanID: "plan-a", Active: true, Copay: 1000, CoverageStart: day(2030, 1, 1)})
}

// billReq builds a valid Bill request with a fixed quantity.
func billReq(memberID, ndc string, serviceDate time.Time, cost int64) BillRequest {
	return BillRequest{MemberID: memberID, NDC: ndc, Quantity: 30, ServiceDate: serviceDate, IngredientCost: cost}
}

// countRows runs a count query and returns the number. It fails the test on error.
func countRows(t testing.TB, pool *pgxpool.Pool, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", sql, err)
	}
	return n
}

// eventRow is one outbox row with its payload decoded.
type eventRow struct {
	Topic string
	Event ClaimEvent
}

// outboxEvents returns every outbox row in insert order, with the payload
// decoded. The order matters for the tests that check which event came last.
func outboxEvents(t testing.TB, pool *pgxpool.Pool) []eventRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT topic, payload FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatalf("query outbox: %v", err)
	}
	defer rows.Close()
	var out []eventRow
	for rows.Next() {
		var topic string
		var payload []byte
		if err := rows.Scan(&topic, &payload); err != nil {
			t.Fatalf("scan outbox: %v", err)
		}
		var ev ClaimEvent
		if err := json.Unmarshal(payload, &ev); err != nil {
			t.Fatalf("decode outbox payload %s: %v", payload, err)
		}
		out = append(out, eventRow{Topic: topic, Event: ev})
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate outbox: %v", err)
	}
	return out
}

// assertZeroAmounts fails the test unless a claim owes nothing (C3).
func assertZeroAmounts(t testing.TB, c *Claim) {
	t.Helper()
	if c.PatientPay != 0 || c.PlanPaid != 0 {
		t.Fatalf("claim %s: patient_pay=%d plan_paid=%d, want both 0", c.ID, c.PatientPay, c.PlanPaid)
	}
}

// assertSameRow fails the test unless the claim returned by the service matches
// the row the database holds. This checks that the Result reports what was stored.
func assertSameRow(t testing.TB, pool *pgxpool.Pool, got *Claim) {
	t.Helper()
	row, err := GetClaim(context.Background(), pool, got.ID)
	if err != nil {
		t.Fatalf("GetClaim %s: %v", got.ID, err)
	}
	if row.Status != got.Status || row.PatientPay != got.PatientPay || row.PlanPaid != got.PlanPaid ||
		row.RejectReason != got.RejectReason || row.BillKey != got.BillKey || row.ReverseKey != got.ReverseKey {
		t.Fatalf("result %+v does not match row %+v", got, row)
	}
}

// TestCheckEligibility is E1. Each case is one member and date, with the covered
// answer and reason the rule gives. The boundary cases use the coverage ends,
// which are inclusive.
func TestCheckEligibility(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	today := dateOnly(time.Now())

	tests := []struct {
		name        string
		memberID    string
		date        time.Time
		wantCovered bool
		wantReason  string
	}{
		{name: "active today is covered", memberID: "m-active", date: today, wantCovered: true},
		{name: "inactive is member_inactive", memberID: "m-inactive", date: today, wantReason: "member_inactive"},
		{name: "expired is outside_coverage", memberID: "m-expired", date: today, wantReason: "outside_coverage"},
		{name: "future is outside_coverage", memberID: "m-future", date: today, wantReason: "outside_coverage"},
		{name: "unknown is member_not_found", memberID: "m-nobody", date: today, wantReason: "member_not_found"},
		{name: "service date equal to coverage end is covered", memberID: "m-expired", date: day(2024, 12, 31), wantCovered: true},
		{name: "service date equal to coverage start is covered", memberID: "m-active", date: day(2020, 1, 1), wantCovered: true},
		{name: "day before start is outside", memberID: "m-active", date: day(2019, 12, 31), wantReason: "outside_coverage"},
		{name: "day after end is outside", memberID: "m-expired", date: day(2025, 1, 1), wantReason: "outside_coverage"},
		{name: "time of day does not move the date", memberID: "m-expired", date: time.Date(2024, 12, 31, 23, 59, 0, 0, time.UTC), wantCovered: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			el, err := svc.CheckEligibility(ctx, tc.memberID, tc.date)
			if err != nil {
				t.Fatalf("CheckEligibility: %v", err)
			}
			if el.Covered != tc.wantCovered || el.Reason != tc.wantReason {
				t.Fatalf("got covered=%v reason=%q, want covered=%v reason=%q",
					el.Covered, el.Reason, tc.wantCovered, tc.wantReason)
			}
			// PlanID and Copay are set whenever the member exists, so check them
			// for every case that is not unknown.
			if tc.memberID != "m-nobody" && (el.PlanID != "plan-a" || el.Copay != 1000) {
				t.Fatalf("plan=%q copay=%d, want plan-a and 1000", el.PlanID, el.Copay)
			}
		})
	}
}

// TestCheckEligibilityRejectsBadInput covers the validation of E1.
func TestCheckEligibilityRejectsBadInput(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	if _, err := svc.CheckEligibility(ctx, "", day(2026, 10, 1)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("empty member: err = %v, want ErrInvalidRequest", err)
	}
	if _, err := svc.CheckEligibility(ctx, "m-active", time.Time{}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("zero date: err = %v, want ErrInvalidRequest", err)
	}
}

// TestBillPaidSplit is B1 on a covered member (C1). The copay is 1000. A cost above
// the copay splits as copay plus the rest, and a cost at or below it is all
// patient pay. Each case uses its own NDC, so no two cases are the same fill.
func TestBillPaidSplit(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	serviceDate := day(2026, 10, 1)

	cases := []struct {
		name        string
		cost        int64
		wantPatient int64
		wantPlan    int64
	}{
		{name: "cost above copay", cost: 2500, wantPatient: 1000, wantPlan: 1500},
		{name: "cost below copay", cost: 400, wantPatient: 400, wantPlan: 0},
		{name: "cost equal to copay", cost: 1000, wantPatient: 1000, wantPlan: 0},
	}
	for i, tc := range cases {
		ndc := fmt.Sprintf("NDC-PAID-%d", i)
		key := fmt.Sprintf("paid-%d", i)
		res, err := svc.Bill(ctx, key, billReq("m-active", ndc, serviceDate, tc.cost))
		if err != nil {
			t.Fatalf("%s: Bill: %v", tc.name, err)
		}
		if res.Rejected || res.Claim == nil {
			t.Fatalf("%s: result = %+v, want paid", tc.name, res)
		}
		c := res.Claim
		if c.Status != StatusPaid || c.PatientPay != tc.wantPatient || c.PlanPaid != tc.wantPlan {
			t.Fatalf("%s: status=%s patient=%d plan=%d, want paid patient=%d plan=%d",
				tc.name, c.Status, c.PatientPay, c.PlanPaid, tc.wantPatient, tc.wantPlan)
		}
		if c.PatientPay+c.PlanPaid != tc.cost {
			t.Fatalf("%s: split %d + %d does not sum to cost %d (C1)", tc.name, c.PatientPay, c.PlanPaid, tc.cost)
		}
		if c.BillKey != key || c.RejectReason != "" {
			t.Fatalf("%s: bill_key=%q reject_reason=%q", tc.name, c.BillKey, c.RejectReason)
		}
		// The stored row matches the Result, and the fill fields are right.
		row, err := GetClaim(ctx, pool, c.ID)
		if err != nil {
			t.Fatalf("%s: GetClaim: %v", tc.name, err)
		}
		if row.MemberID != "m-active" || row.NDC != ndc || row.IngredientCost != tc.cost ||
			row.Quantity != 30 || !row.ServiceDate.Equal(serviceDate) || row.Status != StatusPaid {
			t.Fatalf("%s: stored row %+v does not match request", tc.name, row)
		}
		assertSameRow(t, pool, c)
	}

	// Every paid Bill writes one paid event, and its payload carries the same
	// numbers as the row.
	evs := outboxEvents(t, pool)
	if len(evs) != len(cases) {
		t.Fatalf("outbox rows = %d, want %d", len(evs), len(cases))
	}
	for i, tc := range cases {
		ev := evs[i]
		if ev.Topic != "claims.claim.paid" {
			t.Fatalf("%s: topic = %q, want claims.claim.paid", tc.name, ev.Topic)
		}
		if ev.Event.Op != "bill" || ev.Event.Status != StatusPaid ||
			ev.Event.PatientPay != tc.wantPatient || ev.Event.PlanPaid != tc.wantPlan ||
			ev.Event.Cost != tc.cost || ev.Event.MemberID != "m-active" ||
			ev.Event.ServiceDate != "2026-10-01" || ev.Event.IdempotencyKey != fmt.Sprintf("paid-%d", i) {
			t.Fatalf("%s: event payload %+v does not match", tc.name, ev.Event)
		}
	}
}

// TestBillNotCovered is B1 on a member who is not covered (C2, C3). Each refusal
// writes one rejected row with zero amounts and publishes one rejected event. The
// unknown member is the exception: claims.member_id is a foreign key, so no row
// can be written, and the Result has no claim and no event is published.
func TestBillNotCovered(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	serviceDate := day(2026, 10, 1)

	tests := []struct {
		name       string
		memberID   string
		wantReason string
		wantRow    bool
	}{
		{name: "inactive member", memberID: "m-inactive", wantReason: "member_inactive", wantRow: true},
		{name: "expired coverage", memberID: "m-expired", wantReason: "outside_coverage", wantRow: true},
		{name: "future coverage", memberID: "m-future", wantReason: "outside_coverage", wantRow: true},
		{name: "unknown member", memberID: "m-nobody", wantReason: "member_not_found", wantRow: false},
	}
	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ndc := fmt.Sprintf("NDC-REJ-%d", i)
			res, err := svc.Bill(ctx, fmt.Sprintf("rej-%d", i), billReq(tc.memberID, ndc, serviceDate, 2500))
			if err != nil {
				t.Fatalf("Bill: %v", err)
			}
			if !res.Rejected || res.Reason != tc.wantReason {
				t.Fatalf("result = %+v, want rejected with %q", res, tc.wantReason)
			}
			if !tc.wantRow {
				if res.Claim != nil {
					t.Fatalf("unknown member: Claim = %+v, want nil", res.Claim)
				}
				if n := countRows(t, pool, `SELECT count(*) FROM claims WHERE member_id = 'm-nobody'`); n != 0 {
					t.Fatalf("claim rows = %d, want 0 for unknown member", n)
				}
				return
			}
			c := res.Claim
			if c == nil {
				t.Fatal("Claim is nil, want the rejected row")
			}
			if c.Status != StatusRejected || c.RejectReason != tc.wantReason {
				t.Fatalf("claim status=%s reject_reason=%q, want rejected %q", c.Status, c.RejectReason, tc.wantReason)
			}
			assertZeroAmounts(t, c) // C2, C3
			assertSameRow(t, pool, c)
		})
	}

	// No paid row exists, and the three rejected rows have rejected events.
	if n := countRows(t, pool, `SELECT count(*) FROM claims WHERE status = 'paid'`); n != 0 {
		t.Fatalf("paid rows = %d, want 0 (C2)", n)
	}
	evs := outboxEvents(t, pool)
	if len(evs) != 3 {
		t.Fatalf("outbox rows = %d, want 3 rejected events", len(evs))
	}
	for _, ev := range evs {
		if ev.Topic != "claims.claim.rejected" {
			t.Fatalf("topic = %q, want claims.claim.rejected", ev.Topic)
		}
	}
}

// TestBillDuplicateFill is C4 end to end: a second B1 for a paid fill is refused
// with a rejected row, and a reversed fill can be billed again.
func TestBillDuplicateFill(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	serviceDate := day(2026, 10, 2)
	req := billReq("m-active", "NDC-DUP", serviceDate, 2500)

	first, err := svc.Bill(ctx, "dup-1", req)
	if err != nil || first.Rejected || first.Claim.Status != StatusPaid {
		t.Fatalf("first bill: res=%+v err=%v, want paid", first, err)
	}

	second, err := svc.Bill(ctx, "dup-2", req)
	if err != nil {
		t.Fatalf("second bill: %v", err)
	}
	if !second.Rejected || second.Reason != "duplicate_fill" {
		t.Fatalf("second bill = %+v, want rejected duplicate_fill", second)
	}
	if second.Claim == nil || second.Claim.Status != StatusRejected || second.Claim.RejectReason != "duplicate_fill" {
		t.Fatalf("second claim = %+v, want a rejected row", second.Claim)
	}
	assertZeroAmounts(t, second.Claim)

	// The rejected attempt is recorded (C2 style), and exactly one paid row exists
	// for the fill (C4).
	const fill = `SELECT count(*) FROM claims
	                WHERE member_id = 'm-active' AND ndc = 'NDC-DUP'
	                  AND service_date = $1 AND status = $2`
	if n := countRows(t, pool, fill, serviceDate, "paid"); n != 1 {
		t.Fatalf("paid rows for fill = %d, want 1 (C4)", n)
	}
	if n := countRows(t, pool, fill, serviceDate, "rejected"); n != 1 {
		t.Fatalf("rejected rows for fill = %d, want 1", n)
	}

	// Reverse the paid claim. Its paid status leaves the partial index, so the
	// same fill can now be billed again.
	rev, err := svc.Reverse(ctx, "dup-rev", first.Claim.ID)
	if err != nil || rev.Rejected || rev.Claim.Status != StatusReversed {
		t.Fatalf("reverse: res=%+v err=%v, want reversed", rev, err)
	}
	third, err := svc.Bill(ctx, "dup-3", req)
	if err != nil {
		t.Fatalf("third bill: %v", err)
	}
	if third.Rejected || third.Claim.Status != StatusPaid {
		t.Fatalf("third bill = %+v, want paid after reversal (partial index)", third)
	}
	if third.Claim.ID == first.Claim.ID {
		t.Fatal("third bill reused the reversed claim id, want a new claim")
	}
	if n := countRows(t, pool, fill, serviceDate, "paid"); n != 1 {
		t.Fatalf("paid rows after re-bill = %d, want 1", n)
	}

	// Events in order: paid, rejected duplicate, reversed, paid again.
	want := []string{"claims.claim.paid", "claims.claim.rejected", "claims.claim.reversed", "claims.claim.paid"}
	evs := outboxEvents(t, pool)
	if len(evs) != len(want) {
		t.Fatalf("outbox rows = %d, want %d", len(evs), len(want))
	}
	for i, topic := range want {
		if evs[i].Topic != topic {
			t.Fatalf("event %d topic = %q, want %q", i, evs[i].Topic, topic)
		}
	}
}

// TestBillReplay is S1. A retry with the same key returns the stored Result and
// writes nothing. A key reused for a different request is refused. A stored
// rejection replays too (design fact 2).
func TestBillReplay(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	serviceDate := day(2026, 10, 3)

	req := billReq("m-active", "NDC-R1", serviceDate, 2500)
	first, err := svc.Bill(ctx, "replay-paid", req)
	if err != nil {
		t.Fatalf("first bill: %v", err)
	}
	second, err := svc.Bill(ctx, "replay-paid", req)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if second.Claim == nil || second.Claim.ID != first.Claim.ID || second.Claim.PatientPay != first.Claim.PatientPay {
		t.Fatalf("replay = %+v, want the same claim as %+v", second.Claim, first.Claim)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM claims`); n != 1 {
		t.Fatalf("claim rows after replay = %d, want 1", n)
	}
	if n := len(outboxEvents(t, pool)); n != 1 {
		t.Fatalf("outbox rows after replay = %d, want 1", n)
	}

	// Same key, different cost: a client bug, refused, nothing written.
	_, err = svc.Bill(ctx, "replay-paid", billReq("m-active", "NDC-R1", serviceDate, 3000))
	if !errors.Is(err, idempotency.ErrRequestMismatch) {
		t.Fatalf("same key different cost: err = %v, want ErrRequestMismatch", err)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM claims`); n != 1 {
		t.Fatalf("claim rows after mismatch = %d, want 1", n)
	}

	// A rejection is stored too, so its retry gets the same rejected claim.
	rej1, err := svc.Bill(ctx, "replay-rej", billReq("m-inactive", "NDC-R2", serviceDate, 2500))
	if err != nil {
		t.Fatalf("rejected bill: %v", err)
	}
	rej2, err := svc.Bill(ctx, "replay-rej", billReq("m-inactive", "NDC-R2", serviceDate, 2500))
	if err != nil {
		t.Fatalf("rejected replay: %v", err)
	}
	if !rej2.Rejected || rej2.Reason != "member_inactive" || rej2.Claim == nil || rej2.Claim.ID != rej1.Claim.ID {
		t.Fatalf("rejected replay = %+v, want the same member_inactive claim", rej2)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM claims`); n != 2 {
		t.Fatalf("claim rows = %d, want 2 (one paid, one rejected)", n)
	}
	if n := len(outboxEvents(t, pool)); n != 2 {
		t.Fatalf("outbox rows = %d, want 2", n)
	}
}

// TestReverse is B2 (C3). A paid claim becomes reversed with zero amounts. A
// reversed, rejected or unknown claim is refused, and a refusal publishes nothing.
func TestReverse(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	serviceDate := day(2026, 10, 4)

	paid, err := svc.Bill(ctx, "rev-bill", billReq("m-active", "NDC-REV", serviceDate, 2500))
	if err != nil || paid.Claim.Status != StatusPaid {
		t.Fatalf("setup bill: res=%+v err=%v", paid, err)
	}
	rejected, err := svc.Bill(ctx, "rev-rej-bill", billReq("m-inactive", "NDC-REV", serviceDate, 2500))
	if err != nil || !rejected.Rejected {
		t.Fatalf("setup rejected bill: res=%+v err=%v", rejected, err)
	}

	// Paid -> reversed (C3).
	rev, err := svc.Reverse(ctx, "rev-1", paid.Claim.ID)
	if err != nil {
		t.Fatalf("reverse: %v", err)
	}
	c := rev.Claim
	if rev.Rejected || c == nil || c.Status != StatusReversed {
		t.Fatalf("reverse result = %+v, want reversed", rev)
	}
	assertZeroAmounts(t, c)
	if c.ReversedAt == nil || c.ReverseKey != "rev-1" || c.BillKey != "rev-bill" {
		t.Fatalf("reversed claim: reversed_at=%v reverse_key=%q bill_key=%q", c.ReversedAt, c.ReverseKey, c.BillKey)
	}
	assertSameRow(t, pool, c)

	// Replay of the same B2 returns the stored answer and publishes nothing new.
	replay, err := svc.Reverse(ctx, "rev-1", paid.Claim.ID)
	if err != nil || replay.Rejected || replay.Claim.ReverseKey != "rev-1" {
		t.Fatalf("reverse replay = %+v err=%v, want the stored reversal", replay, err)
	}

	// A new key on a reversed claim is refused as wrong_status (C3), no event.
	again, err := svc.Reverse(ctx, "rev-2", paid.Claim.ID)
	if err != nil {
		t.Fatalf("reverse again: %v", err)
	}
	if !again.Rejected || again.Reason != "wrong_status" || again.Claim == nil || again.Claim.Status != StatusReversed {
		t.Fatalf("reverse again = %+v, want rejected wrong_status", again)
	}

	// Unknown id: not_found, no claim in the answer.
	unknown, err := NewClaimID()
	if err != nil {
		t.Fatalf("NewClaimID: %v", err)
	}
	nf, err := svc.Reverse(ctx, "rev-3", unknown)
	if err != nil {
		t.Fatalf("reverse unknown: %v", err)
	}
	if !nf.Rejected || nf.Reason != "not_found" || nf.Claim != nil {
		t.Fatalf("reverse unknown = %+v, want rejected not_found with nil claim", nf)
	}

	// A rejected claim cannot be reversed either: it never owed anything.
	wrong, err := svc.Reverse(ctx, "rev-4", rejected.Claim.ID)
	if err != nil {
		t.Fatalf("reverse rejected: %v", err)
	}
	if !wrong.Rejected || wrong.Reason != "wrong_status" || wrong.Claim.Status != StatusRejected {
		t.Fatalf("reverse rejected = %+v, want rejected wrong_status", wrong)
	}

	// Events: paid, the rejected bill, and one reversed. The refusals added none.
	want := []string{"claims.claim.paid", "claims.claim.rejected", "claims.claim.reversed"}
	evs := outboxEvents(t, pool)
	if len(evs) != len(want) {
		t.Fatalf("outbox rows = %d, want %d", len(evs), len(want))
	}
	for i, topic := range want {
		if evs[i].Topic != topic {
			t.Fatalf("event %d topic = %q, want %q", i, evs[i].Topic, topic)
		}
	}

	// A malformed request is refused before any key is claimed.
	if _, err := svc.Reverse(ctx, "", paid.Claim.ID); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("empty key: err = %v, want ErrInvalidRequest", err)
	}
}

// TestBillRejectsBadInput is the validation table for B1 (ErrInvalidRequest). Each
// bad request is refused before any key is claimed, so no key row and no claim
// row are written.
func TestBillRejectsBadInput(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	valid := billReq("m-active", "NDC-V", day(2026, 10, 5), 2500)
	tests := []struct {
		name string
		key  string
		mut  func(r *BillRequest)
	}{
		{name: "empty idempotency key", key: "", mut: func(r *BillRequest) {}},
		{name: "empty member", key: "bad-1", mut: func(r *BillRequest) { r.MemberID = "" }},
		{name: "empty ndc", key: "bad-2", mut: func(r *BillRequest) { r.NDC = "" }},
		{name: "zero quantity", key: "bad-3", mut: func(r *BillRequest) { r.Quantity = 0 }},
		{name: "negative quantity", key: "bad-4", mut: func(r *BillRequest) { r.Quantity = -1 }},
		{name: "zero cost", key: "bad-5", mut: func(r *BillRequest) { r.IngredientCost = 0 }},
		{name: "negative cost", key: "bad-6", mut: func(r *BillRequest) { r.IngredientCost = -5 }},
		{name: "zero service date", key: "bad-7", mut: func(r *BillRequest) { r.ServiceDate = time.Time{} }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := valid
			tc.mut(&req)
			_, err := svc.Bill(ctx, tc.key, req)
			if !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if tc.key != "" && countRows(t, pool, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, tc.key) != 0 {
				t.Fatalf("key %q was claimed for an invalid request", tc.key)
			}
		})
	}
	if n := countRows(t, pool, `SELECT count(*) FROM claims WHERE member_id = 'm-nobody'`); n != 0 {
		t.Fatalf("claim rows = %d after invalid requests, want 0", n)
	}
}

// TestBillConcurrentDuplicateFill is C4 under contention. Eight goroutines bill the
// same fill with eight different keys at the same moment. The unique index on the
// paid status makes the losers wait for the winner to commit, then fail with 23505.
// The result must be one paid claim and seven duplicate_fill refusals, with no error.
func TestBillConcurrentDuplicateFill(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	serviceDate := day(2026, 10, 6)
	req := billReq("m-active", "NDC-CONC", serviceDate, 2500)

	const n = 8
	results := make([]Result, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start // all goroutines are released together
			results[i], errs[i] = svc.Bill(ctx, fmt.Sprintf("conc-%d", i), req)
		}(i)
	}
	close(start)
	wg.Wait()

	paid, dup := 0, 0
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("bill %d: unexpected error: %v", i, errs[i])
		}
		switch {
		case !results[i].Rejected && results[i].Claim != nil && results[i].Claim.Status == StatusPaid:
			paid++
		case results[i].Rejected && results[i].Reason == "duplicate_fill":
			dup++
		default:
			t.Fatalf("bill %d: result %+v is neither paid nor duplicate_fill", i, results[i])
		}
	}
	if paid != 1 || dup != n-1 {
		t.Fatalf("paid=%d duplicate_fill=%d, want 1 and %d", paid, dup, n-1)
	}

	const fill = `SELECT count(*) FROM claims
	               WHERE member_id = 'm-active' AND ndc = 'NDC-CONC'
	                 AND service_date = $1 AND status = $2`
	if got := countRows(t, pool, fill, serviceDate, "paid"); got != 1 {
		t.Fatalf("paid rows = %d, want 1 (C4)", got)
	}
	if got := countRows(t, pool, fill, serviceDate, "rejected"); got != n-1 {
		t.Fatalf("rejected rows = %d, want %d", got, n-1)
	}
	evs := outboxEvents(t, pool)
	if len(evs) != n {
		t.Fatalf("outbox rows = %d, want %d", len(evs), n)
	}
}

// TestClaimsSplitBackstop checks that the database refuses a split that does not
// add up (C1), even when the Go code is bypassed by a raw UPDATE.
func TestClaimsSplitBackstop(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	res, err := svc.Bill(ctx, "backstop", billReq("m-active", "NDC-BS", day(2026, 10, 7), 2500))
	if err != nil || res.Claim == nil {
		t.Fatalf("setup bill: res=%+v err=%v", res, err)
	}

	_, err = pool.Exec(ctx,
		`UPDATE claims SET patient_pay_minor = patient_pay_minor + 1 WHERE id = $1`, [16]byte(res.Claim.ID))
	if err == nil {
		t.Fatal("raw UPDATE that breaks the split succeeded, want claims_split_chk (C1)")
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != "claims_split_chk" {
		t.Fatalf("err = %v, want constraint claims_split_chk", err)
	}

	// The row is unchanged after the refused update.
	row, err := GetClaim(ctx, pool, res.Claim.ID)
	if err != nil {
		t.Fatalf("GetClaim: %v", err)
	}
	if row.PatientPay != 1000 || row.PlanPaid != 1500 {
		t.Fatalf("row after refused update: patient=%d plan=%d, want 1000 and 1500", row.PatientPay, row.PlanPaid)
	}
}

// TestBillDurableDedupeAfterKeyTTL checks the durable half of S1. Bill runs with
// key K, the idempotency row for K is deleted (what the TTL sweep does), and Bill
// runs again with K. The second call must answer with the first claim: same
// claim id, same outcome, no second claims row, no second outbox event. Before
// the bill_key lookup, the second call billed again, got duplicate_fill against
// its own paid claim and returned a new rejected row. The table covers a paid
// claim, a duplicate_fill rejection (its own rejected row is found by bill_key),
// an eligibility rejection, and a paid claim that was reversed before the retry.
func TestBillDurableDedupeAfterKeyTTL(t *testing.T) {
	tests := []struct {
		name       string
		member     string
		setup      func(t *testing.T, svc *Service) // runs before the first Bill
		reverse    bool                             // reverse the claim between the two Bills
		wantReject bool
		wantReason string
		wantStatus Status
	}{
		{name: "paid", member: "m-active", wantStatus: StatusPaid},
		{
			name: "duplicate_fill", member: "m-active",
			setup: func(t *testing.T, svc *Service) {
				// A paid claim for the same fill exists, under another key.
				if _, err := svc.Bill(context.Background(), "first-owner", billReq("m-active", "ndc-1", day(2026, 3, 1), 5000)); err != nil {
					t.Fatalf("setup Bill: %v", err)
				}
			},
			wantReject: true, wantReason: reasonDuplicateFill, wantStatus: StatusRejected,
		},
		{name: "not covered", member: "m-inactive", wantReject: true, wantReason: reasonMemberInactive, wantStatus: StatusRejected},
		{name: "reversed since", member: "m-active", reverse: true, wantStatus: StatusReversed},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := svcPool(t)
			seedMembers(t, pool)
			svc := NewService(pool, time.Hour)
			ctx := context.Background()
			if tc.setup != nil {
				tc.setup(t, svc)
			}
			const key = "checkout-1:bill"
			req := billReq(tc.member, "ndc-1", day(2026, 3, 1), 5000)

			first, err := svc.Bill(ctx, key, req)
			if err != nil {
				t.Fatalf("first Bill: %v", err)
			}
			if first.Claim == nil || first.Rejected != tc.wantReject {
				t.Fatalf("first Bill = %+v, want rejected=%v with a claim", first, tc.wantReject)
			}
			if tc.reverse {
				if _, err := svc.Reverse(ctx, "rev-1", first.Claim.ID); err != nil {
					t.Fatalf("Reverse: %v", err)
				}
			}
			claimsBefore := countRows(t, pool, `SELECT count(*) FROM claims`)
			eventsBefore := countRows(t, pool, `SELECT count(*) FROM outbox`)

			// The TTL sweep: the key row is gone, the claim row stays.
			tag, err := pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE key = $1`, key)
			if err != nil || tag.RowsAffected() != 1 {
				t.Fatalf("delete key row: %v (rows %d)", err, tag.RowsAffected())
			}

			again, err := svc.Bill(ctx, key, req)
			if err != nil {
				t.Fatalf("second Bill: %v", err)
			}
			if again.Claim == nil || again.Claim.ID != first.Claim.ID {
				t.Fatalf("second Bill claim = %+v, want id %s", again.Claim, first.Claim.ID)
			}
			if again.Rejected != tc.wantReject || again.Reason != tc.wantReason || again.Claim.Status != tc.wantStatus {
				t.Fatalf("second Bill = rejected %v reason %q status %q, want %v %q %q",
					again.Rejected, again.Reason, again.Claim.Status, tc.wantReject, tc.wantReason, tc.wantStatus)
			}
			if n := countRows(t, pool, `SELECT count(*) FROM claims`); n != claimsBefore {
				t.Fatalf("claims rows = %d, want %d (no new claim)", n, claimsBefore)
			}
			if n := countRows(t, pool, `SELECT count(*) FROM outbox`); n != eventsBefore {
				t.Fatalf("outbox rows = %d, want %d (no new event)", n, eventsBefore)
			}
			// The reply is stored under the key again, so a third call is a plain replay.
			if n := countRows(t, pool, `SELECT count(*) FROM idempotency_keys WHERE key = $1 AND status IN ('ok','rejected')`, key); n != 1 {
				t.Fatalf("finished key rows = %d, want 1", n)
			}
			third, err := svc.Bill(ctx, key, req)
			if err != nil || third.Claim == nil || third.Claim.ID != first.Claim.ID {
				t.Fatalf("third Bill = %+v, %v, want the same claim", third, err)
			}
		})
	}
}

// TestBillKeyReuseAfterTTLMismatch checks that after the key row is swept, the
// same key sent with a different request is still refused (S1). The idempotency
// hash is gone, so the service compares the request with the stored claim.
func TestBillKeyReuseAfterTTLMismatch(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	if _, err := svc.Bill(ctx, "k-mismatch", billReq("m-active", "ndc-1", day(2026, 3, 1), 5000)); err != nil {
		t.Fatalf("first Bill: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE key = 'k-mismatch'`); err != nil {
		t.Fatalf("delete key: %v", err)
	}
	_, err := svc.Bill(ctx, "k-mismatch", billReq("m-active", "ndc-1", day(2026, 3, 1), 6000))
	if !errors.Is(err, idempotency.ErrRequestMismatch) {
		t.Fatalf("Bill with a different cost = %v, want ErrRequestMismatch", err)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM claims`); n != 1 {
		t.Fatalf("claims rows = %d, want 1", n)
	}
}

// TestBillKeyUniqueIndex checks the database side of the durable dedupe: a second
// claims row with the same bill_key is refused by claims_bill_key_idx, and
// billInsertError turns that into errBillKeyRace, which makes Bill retry and
// replay the winner. Other insert errors are not turned into the race error.
func TestBillKeyUniqueIndex(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	if _, err := svc.Bill(ctx, "k-unique", billReq("m-active", "ndc-1", day(2026, 3, 1), 5000)); err != nil {
		t.Fatalf("Bill: %v", err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = insertRejected(ctx, tx, "k-unique", billReq("m-active", "ndc-1", day(2026, 3, 1), 5000), day(2026, 3, 1), reasonDuplicateFill)
	if err == nil {
		t.Fatal("second claim with the same bill_key was accepted")
	}
	if got := billInsertError("insert", err); !errors.Is(got, errBillKeyRace) {
		t.Fatalf("billInsertError = %v, want errBillKeyRace", got)
	}
	if got := billInsertError("insert", errors.New("other")); errors.Is(got, errBillKeyRace) {
		t.Fatalf("billInsertError(other) = %v, must not be errBillKeyRace", got)
	}
}

// TestBillRefusalFencesLateCopy locks in why an eligibility refusal is stored
// under its key and kept as a rejected row (design fact 2, NoLateExec in
// Saga.tla). The checkout saga can retry Bill while an earlier copy of the
// same request is still in flight. If the retry is refused and the saga
// finishes, a late copy that arrives after the member was fixed must NOT bill
// a paid claim that nobody will ever reverse. So the same key answers with the
// same refusal for ever: while the key row lives (replay), and after the key
// sweep too (the rejected row's bill_key). A fixed member is billed under a
// new key, which is what a new checkout sends.
func TestBillRefusalFencesLateCopy(t *testing.T) {
	pool := svcPool(t)
	seedMembers(t, pool)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()
	const key = "checkout-9:bill"
	req := billReq("m-inactive", "NDC-LATE", day(2022, 6, 1), 2500)

	first, err := svc.Bill(ctx, key, req)
	if err != nil || !first.Rejected || first.Reason != reasonMemberInactive {
		t.Fatalf("first Bill = %+v, %v, want rejected member_inactive", first, err)
	}

	// The member is fixed after the saga gave up.
	if _, err := pool.Exec(ctx, `UPDATE members SET active = true WHERE member_id = 'm-inactive'`); err != nil {
		t.Fatalf("activate member: %v", err)
	}

	steps := []struct {
		name   string
		before func()
	}{
		{"late copy while the key row lives", func() {}},
		{"late copy after the key sweep", func() {
			if _, err := pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE key = $1`, key); err != nil {
				t.Fatalf("sweep key: %v", err)
			}
		}},
	}
	for _, s := range steps {
		s.before()
		late, err := svc.Bill(ctx, key, req)
		if err != nil {
			t.Fatalf("%s: Bill: %v", s.name, err)
		}
		if !late.Rejected || late.Reason != reasonMemberInactive {
			t.Fatalf("%s: Bill = %+v, want the stored member_inactive refusal", s.name, late)
		}
		if n := countRows(t, pool, `SELECT count(*) FROM claims WHERE status = 'paid'`); n != 0 {
			t.Fatalf("%s: paid claims = %d, want 0: a late copy billed after the saga finished", s.name, n)
		}
	}

	// A new key (a new checkout) is decided on the current member and is paid.
	fresh, err := svc.Bill(ctx, "checkout-10:bill", req)
	if err != nil || fresh.Rejected || fresh.Claim == nil || fresh.Claim.Status != StatusPaid {
		t.Fatalf("new key Bill = %+v, %v, want paid", fresh, err)
	}
}
