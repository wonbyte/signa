package payments

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/testdb"
)

// outboxRow is the slice of an outbox row these tests look at.
type outboxRow struct {
	topic       string
	aggregateID string
	event       PaymentEvent
}

// readOutbox returns every outbox row in insert order with the payload
// decoded. It reads the table directly because the outbox package has no
// read API on purpose: only the publisher reads it in production.
func readOutbox(t *testing.T, pool *pgxpool.Pool) []outboxRow {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT topic, aggregate_id, payload FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatalf("query outbox: %v", err)
	}
	defer rows.Close()
	var out []outboxRow
	for rows.Next() {
		var r outboxRow
		var payload []byte
		if err := rows.Scan(&r.topic, &r.aggregateID, &payload); err != nil {
			t.Fatalf("scan outbox: %v", err)
		}
		if err := json.Unmarshal(payload, &r.event); err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

// TestEventsFollowStateChanges checks design fact 3 end to end: every
// successful change leaves exactly one outbox row in the same transaction,
// a rejection leaves none, and a replayed key does not add a second one.
func TestEventsFollowStateChanges(t *testing.T) {
	pool := testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys", "outbox", "inbox")
	ctx := context.Background()
	svc := NewService(pool, time.Hour)

	auth, err := svc.Authorize(ctx, "k-auth", 1000, time.Hour)
	if err != nil {
		t.Fatalf("authorize: %v", err)
	}
	id := auth.PaymentID

	// Replay: same key, no new event.
	if _, err := svc.Authorize(ctx, "k-auth", 1000, time.Hour); err != nil {
		t.Fatalf("authorize replay: %v", err)
	}
	// Rejection: no event.
	rej, err := svc.Capture(ctx, "k-too-much", id, 5000)
	if err != nil || !rej.Rejected {
		t.Fatalf("capture 5000: res=%+v err=%v, want rejected", rej, err)
	}
	if _, err := svc.Capture(ctx, "k-cap", id, 400); err != nil {
		t.Fatalf("capture: %v", err)
	}
	if _, err := svc.Refund(ctx, "k-ref", id, 100); err != nil {
		t.Fatalf("refund: %v", err)
	}

	got := readOutbox(t, pool)
	want := []struct {
		topic, op, key              string
		status                      Status
		authorized, captured, refun int64
	}{
		{TopicPaymentAuthorized, "authorize", "k-auth", StatusAuthorized, 1000, 0, 0},
		{TopicPaymentCaptured, "capture", "k-cap", StatusCaptured, 1000, 400, 0},
		{TopicPaymentRefunded, "refund", "k-ref", StatusRefunded, 1000, 400, 100},
	}
	if len(got) != len(want) {
		t.Fatalf("outbox rows = %d, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		g := got[i]
		if g.topic != w.topic || g.aggregateID != id.String() ||
			g.event.Op != w.op || g.event.IdempotencyKey != w.key ||
			g.event.PaymentID != id.String() || g.event.Status != w.status ||
			g.event.Authorized != w.authorized || g.event.Captured != w.captured ||
			g.event.Refunded != w.refun {
			t.Errorf("row %d = %+v, want %+v", i, g, w)
		}
	}
}

// TestExpireEvent checks that the sweeper's expiry also leaves one event,
// with the released amount filled in.
func TestExpireEvent(t *testing.T) {
	pool := testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys", "outbox", "inbox")
	ctx := context.Background()
	svc := NewService(pool, time.Hour)

	auth, err := svc.Authorize(ctx, "k-auth", 700, time.Millisecond)
	if err != nil {
		t.Fatalf("authorize: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	sw := NewSweeper(pool, 10, nil)
	ok, err := sw.ExpireHold(ctx, auth.PaymentID)
	if err != nil || !ok {
		t.Fatalf("ExpireHold = %v, %v; want true, nil", ok, err)
	}

	got := readOutbox(t, pool)
	if len(got) != 2 {
		t.Fatalf("outbox rows = %d, want 2 (authorized, expired): %+v", len(got), got)
	}
	e := got[1]
	if e.topic != TopicPaymentExpired || e.event.Op != "expire" ||
		e.event.Status != StatusExpired || e.event.Released != 700 ||
		e.event.IdempotencyKey != "expire:"+auth.PaymentID.String() {
		t.Errorf("expired event = %+v", e)
	}
}

// TestEventsCarryReleased checks design fact 9 for released: every event
// carries the full state after the change, so the voided event of a payment
// that was partly captured reports the released rest, and the expired event
// is not the only one with a released amount. Before Result carried
// Released, client events always said released 0.
func TestEventsCarryReleased(t *testing.T) {
	pool := testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys", "outbox", "inbox")
	ctx := context.Background()
	svc := NewService(pool, time.Hour)

	auth, err := svc.Authorize(ctx, "k-auth", 1000, time.Hour)
	if err != nil {
		t.Fatalf("authorize: %v", err)
	}
	id := auth.PaymentID
	if _, err := svc.Capture(ctx, "k-cap", id, 300); err != nil {
		t.Fatalf("capture: %v", err)
	}
	if _, err := svc.Void(ctx, "k-void", id); err != nil {
		t.Fatalf("void: %v", err)
	}
	// A refund after the void: released must still be in its event.
	if _, err := svc.Refund(ctx, "k-ref", id, 100); err != nil {
		t.Fatalf("refund: %v", err)
	}

	got := readOutbox(t, pool)
	want := []struct {
		topic    string
		status   Status
		captured int64
		refunded int64
		released int64
	}{
		{TopicPaymentAuthorized, StatusAuthorized, 0, 0, 0},
		{TopicPaymentCaptured, StatusCaptured, 300, 0, 0},
		{TopicPaymentVoided, StatusCaptured, 300, 0, 700},
		{TopicPaymentRefunded, StatusRefunded, 300, 100, 700},
	}
	if len(got) != len(want) {
		t.Fatalf("outbox rows = %d, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		e := got[i].event
		if got[i].topic != w.topic || e.Status != w.status || e.Authorized != 1000 ||
			e.Captured != w.captured || e.Refunded != w.refunded || e.Released != w.released {
			t.Errorf("event %d = %s %+v, want %+v", i, got[i].topic, e, w)
		}
	}

	// The raw payload also carries expires_at on every event and captured_at
	// once the payment was captured, so a consumer never has to read the
	// payment back to learn the deadline.
	rows, err := pool.Query(ctx, `SELECT payload FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatalf("query payloads: %v", err)
	}
	defer rows.Close()
	i := 0
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatalf("scan payload: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		if _, ok := m["expires_at"]; !ok {
			t.Errorf("event %d has no expires_at: %s", i, raw)
		}
		_, hasCapturedAt := m["captured_at"]
		if wantCapturedAt := i > 0; hasCapturedAt != wantCapturedAt {
			t.Errorf("event %d captured_at present = %v, want %v: %s", i, hasCapturedAt, wantCapturedAt, raw)
		}
		i++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("payload rows: %v", err)
	}
}

// TestVoidNoChangeNoEvent checks that a Void that releases nothing (the hold
// is already gone) publishes no event, and is still a success, not a
// rejection, so a compensation can be repeated safely (design fact 6). Each
// case leaves nothing on hold in a different way, then voids with a fresh
// key.
func TestVoidNoChangeNoEvent(t *testing.T) {
	tests := []struct {
		name       string
		setup      func(t *testing.T, svc *Service, id PaymentID)
		wantStatus Status
	}{
		{
			name: "already voided",
			setup: func(t *testing.T, svc *Service, id PaymentID) {
				if _, err := svc.Void(context.Background(), "k-void-1", id); err != nil {
					t.Fatalf("first void: %v", err)
				}
			},
			wantStatus: StatusVoided,
		},
		{
			name: "captured in full",
			setup: func(t *testing.T, svc *Service, id PaymentID) {
				svcMustCapture(t, svc, "k-cap", id, 1000)
			},
			wantStatus: StatusCaptured,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys", "outbox", "inbox")
			ctx := context.Background()
			svc := NewService(pool, time.Hour)
			auth := svcMustAuthorize(t, svc, "k-auth", 1000)
			tc.setup(t, svc, auth.PaymentID)
			before := len(readOutbox(t, pool))

			v, err := svc.Void(ctx, "k-void-noop", auth.PaymentID)
			if err != nil || v.Rejected || v.Status != tc.wantStatus {
				t.Fatalf("no-op void = %+v, %v; want success with status %s", v, err, tc.wantStatus)
			}
			if after := len(readOutbox(t, pool)); after != before {
				t.Errorf("outbox rows after no-op void = %d, want %d (no event)", after, before)
			}
			if n := svcTxnRows(t, pool, "k-void-noop"); n != 0 {
				t.Errorf("ledger rows for no-op void = %d, want 0", n)
			}
			// A retry of the same key replays the same success.
			again, err := svc.Void(ctx, "k-void-noop", auth.PaymentID)
			if err != nil || again != v {
				t.Errorf("replayed no-op void = %+v, %v; want %+v", again, err, v)
			}
		})
	}
}

// TestResultCarriesFullState checks that every Result, success or
// rejection, carries the full state of the payment: released, expires_at
// and captured_at as well as the amounts. The gRPC reply and the stored
// idempotency reply are built from the Result alone, so a missing field
// would be missing on the wire too. The times are in UTC so a replay
// decodes to an equal Result.
func TestResultCarriesFullState(t *testing.T) {
	pool := svcPool(t)
	ctx := context.Background()
	svc := NewService(pool, time.Hour)

	auth := svcMustAuthorize(t, svc, "k-auth", 1000)
	p, err := GetPayment(ctx, pool, auth.PaymentID)
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}
	if !auth.ExpiresAt.Equal(p.ExpiresAt) || auth.ExpiresAt.Location() != time.UTC {
		t.Errorf("authorize ExpiresAt = %v, want %v in UTC", auth.ExpiresAt, p.ExpiresAt)
	}
	if !auth.CapturedAt.IsZero() || auth.Released != 0 {
		t.Errorf("authorize Result = %+v, want no captured_at and released 0", auth)
	}

	c := svcMustCapture(t, svc, "k-cap", auth.PaymentID, 300)
	v, err := svc.Void(ctx, "k-void", auth.PaymentID)
	if err != nil {
		t.Fatalf("Void: %v", err)
	}
	// A rejection of a known payment carries the state at refusal time.
	rej, err := svc.Capture(ctx, "k-cap-2", auth.PaymentID, 1)
	if err != nil {
		t.Fatalf("Capture after void: %v", err)
	}
	p, err = GetPayment(ctx, pool, auth.PaymentID)
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}

	tests := []struct {
		name string
		got  Result
		want Result
	}{
		{"capture", c, Result{PaymentID: p.ID, Status: StatusCaptured, Authorized: 1000, Captured: 300,
			ExpiresAt: p.ExpiresAt.UTC(), CapturedAt: p.CapturedAt.UTC()}},
		{"void", v, Result{PaymentID: p.ID, Status: StatusCaptured, Authorized: 1000, Captured: 300, Released: 700,
			ExpiresAt: p.ExpiresAt.UTC(), CapturedAt: p.CapturedAt.UTC()}},
		{"rejected capture", rej, Result{PaymentID: p.ID, Status: StatusCaptured, Authorized: 1000, Captured: 300, Released: 700,
			ExpiresAt: p.ExpiresAt.UTC(), CapturedAt: p.CapturedAt.UTC(), Rejected: true, Reason: reasonInsufficientAuthorization}},
	}
	for _, tc := range tests {
		if tc.got != tc.want {
			t.Errorf("%s Result = %+v, want %+v", tc.name, tc.got, tc.want)
		}
	}

	// The stored reply decodes to the same Result (S1).
	for key, want := range map[string]Result{"k-cap": c, "k-void": v, "k-cap-2": rej} {
		var raw []byte
		if err := pool.QueryRow(ctx, `SELECT response FROM idempotency_keys WHERE key = $1`, key).Scan(&raw); err != nil {
			t.Fatalf("read stored reply %s: %v", key, err)
		}
		got, err := decodeResult(raw)
		if err != nil {
			t.Fatalf("decode stored reply %s: %v", key, err)
		}
		if got != want {
			t.Errorf("stored reply %s = %+v, want %+v", key, got, want)
		}
	}
}
