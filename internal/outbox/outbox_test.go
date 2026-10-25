package outbox

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/testdb"
)

// uuidRE matches the 8-4-4-4-12 lowercase hex form with the version 4 and
// RFC 4122 variant bits that newEventID sets.
var uuidRE = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// testPool returns a migrated test pool with the outbox and inbox tables
// truncated. It is shared by every test in this package.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return testdb.Pool(t, "payments", "outbox", "inbox")
}

// countOutbox returns how many outbox rows exist, published or not. It reads
// through the pool, so it sees only committed rows.
func countOutbox(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox`).Scan(&n); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	return n
}

// mustEnqueueCommit runs Enqueue for e in its own transaction and commits it.
// It fails the test on any error. It is the normal path for seeding rows.
func mustEnqueueCommit(t *testing.T, pool *pgxpool.Pool, e Event) Event {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	got, err := Enqueue(ctx, tx, e)
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	return got
}

// TestEnqueueRollbackLeavesNoRow checks S5 at the write side. A business change
// rolls back, so its outbox row must roll back with it.
func TestEnqueueRollbackLeavesNoRow(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := Enqueue(ctx, tx, Event{Topic: "test.a", AggregateID: "p1", Payload: []byte("x")}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	if n := countOutbox(t, pool); n != 0 {
		t.Fatalf("rows after rollback = %d, want 0 (S5)", n)
	}
}

// TestEnqueueCommitWritesUnpublishedRow checks that a committed enqueue creates
// a row the publisher will pick up. published_at must be NULL, and the stored
// fields must match what was enqueued.
func TestEnqueueCommitWritesUnpublishedRow(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()

	want := Event{Topic: "test.captured", AggregateID: "pay_1", Payload: []byte(`{"amount":100}`)}
	got := mustEnqueueCommit(t, pool, want)

	var (
		eventID, topic, aggregateID string
		payload                     []byte
		publishedNull               bool
		attempts                    int
	)
	err := pool.QueryRow(ctx,
		`SELECT event_id::text, topic, aggregate_id, payload, published_at IS NULL, attempts
		   FROM outbox`).Scan(&eventID, &topic, &aggregateID, &payload, &publishedNull, &attempts)
	if err != nil {
		t.Fatalf("read row: %v", err)
	}
	if eventID != got.EventID {
		t.Errorf("event_id = %q, want %q", eventID, got.EventID)
	}
	if topic != want.Topic || aggregateID != want.AggregateID || string(payload) != string(want.Payload) {
		t.Errorf("row = (%q, %q, %q), want (%q, %q, %q)",
			topic, aggregateID, payload, want.Topic, want.AggregateID, want.Payload)
	}
	if !publishedNull {
		t.Error("published_at is set, want NULL on a new row")
	}
	if attempts != 0 {
		t.Errorf("attempts = %d, want 0", attempts)
	}
}

// TestEnqueueValidation checks the refusals that run before any SQL. A refused
// event must not reach the table, so the check is run on a transaction that is
// rolled back.
func TestEnqueueValidation(t *testing.T) {
	tests := []struct {
		name    string
		event   Event
		wantErr error
	}{
		{name: "empty topic", event: Event{Topic: "", Payload: []byte("x")}, wantErr: ErrEmptyTopic},
		{name: "nil payload", event: Event{Topic: "test.a", Payload: nil}, wantErr: ErrNilPayload},
		{name: "empty payload is allowed", event: Event{Topic: "test.a", Payload: []byte{}}, wantErr: nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := testPool(t)
			ctx := context.Background()
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			defer func() { _ = tx.Rollback(ctx) }()

			_, err = Enqueue(ctx, tx, tc.event)
			if tc.wantErr == nil && err != nil {
				t.Fatalf("Enqueue: unexpected error %v", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("Enqueue error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// TestEnqueueKeepsCallerEventID checks that an EventID set by the caller is
// stored as given, not replaced by a generated one. Callers that need a stable
// id across retries depend on this.
func TestEnqueueKeepsCallerEventID(t *testing.T) {
	pool := testPool(t)
	const id = "0190a5f0-1111-4222-8333-444455556666"
	got := mustEnqueueCommit(t, pool, Event{EventID: id, Topic: "test.a", Payload: []byte("x")})
	if got.EventID != id {
		t.Fatalf("EventID = %q, want caller value %q", got.EventID, id)
	}
}

// TestNewEventIDWellFormedAndUnique checks the generated ids. They must match
// the UUID form, and 1000 of them must not collide. This test does not need the
// database.
func TestNewEventIDWellFormedAndUnique(t *testing.T) {
	seen := make(map[string]bool, 1000)
	for i := 0; i < 1000; i++ {
		id, err := newEventID()
		if err != nil {
			t.Fatalf("newEventID: %v", err)
		}
		if !uuidRE.MatchString(id) {
			t.Fatalf("newEventID() = %q, not a version 4 UUID", id)
		}
		if seen[id] {
			t.Fatalf("newEventID() repeated %q", id)
		}
		seen[id] = true
	}
}

// TestEnqueueGeneratesEventID checks that an empty EventID is replaced by a
// well-formed id, and that the returned Event carries it.
func TestEnqueueGeneratesEventID(t *testing.T) {
	pool := testPool(t)
	got := mustEnqueueCommit(t, pool, Event{Topic: "test.a", Payload: []byte("x")})
	if !uuidRE.MatchString(got.EventID) {
		t.Fatalf("generated EventID = %q, not a version 4 UUID", got.EventID)
	}
	// The stored row must hold the same id the caller got back, so the broker
	// dedupe key and the outbox row agree.
	var stored string
	if err := pool.QueryRow(context.Background(), `SELECT event_id::text FROM outbox`).Scan(&stored); err != nil {
		t.Fatalf("read event_id: %v", err)
	}
	if stored != got.EventID {
		t.Fatalf("stored event_id = %q, returned %q", stored, got.EventID)
	}
}

// Compile-time check that pgx.Tx is what Enqueue and MarkApplied accept. The
// signatures are the public contract, so a change to them fails the build here.
var (
	_ func(context.Context, pgx.Tx, Event) (Event, error)         = Enqueue
	_ func(context.Context, pgx.Tx, string, string) (bool, error) = MarkApplied
)
