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
