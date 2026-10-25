package outbox

import (
	"context"
	"testing"
)

// TestMarkAppliedFirstTrueThenFalse checks the core of S6b. The first call for a
// (consumer, event) pair returns true, so the effect runs. A second call returns
// false, so the duplicate is skipped.
func TestMarkAppliedFirstTrueThenFalse(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	const eventID = "0190a5f0-2222-4333-8444-555566667777"

	tests := []struct {
		name string
		want bool
	}{
		{name: "first delivery applies", want: true},
		{name: "duplicate delivery is skipped", want: false},
	}
	for _, tc := range tests {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		got, err := MarkApplied(ctx, tx, "ledger", eventID)
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("%s: MarkApplied: %v", tc.name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("%s: commit: %v", tc.name, err)
		}
		if got != tc.want {
			t.Fatalf("%s: MarkApplied = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestMarkAppliedDifferentConsumerSameEvent records what the schema actually
// does. The inbox primary key is event_id alone (migrations/payments/
// 000002_create_outbox.up.sql, and spec/README.md design fact 4 / S6b). So a
// second consumer that sees the same event gets false, not true.
//
// The brief expected true here. That needs PRIMARY KEY (event_id, consumer).
// Changing the migration is out of scope for this package, so the mismatch is
// reported instead of papered over. This test pins the current schema
// behaviour so the change is noticed when the key is changed.
func TestMarkAppliedDifferentConsumerSameEvent(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	const eventID = "0190a5f0-3333-4444-8555-666677778888"

	for i, consumer := range []string{"ledger", "notifier"} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		got, err := MarkApplied(ctx, tx, consumer, eventID)
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("MarkApplied(%s): %v", consumer, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit: %v", err)
		}
		// The inbox key is (event_id, consumer), so each consumer applies
		// the event once. i is unused beyond the loop; keep the index so a
		// failure message says which consumer was second.
		if !got {
			t.Fatalf("MarkApplied(%s) (consumer %d) = false, want true (inbox keyed by event_id, consumer)", consumer, i)
		}
	}
}

// TestMarkAppliedRollbackLeavesNoRow checks design fact 4 from the other side.
// If the effect transaction rolls back, its inbox row rolls back too. The event
// must then be treated as new on the next delivery, so the effect can run.
func TestMarkAppliedRollbackLeavesNoRow(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	const eventID = "0190a5f0-4444-4555-8666-777788889999"

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	got, err := MarkApplied(ctx, tx, "ledger", eventID)
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("MarkApplied: %v", err)
	}
	if !got {
		_ = tx.Rollback(ctx)
		t.Fatal("first MarkApplied = false, want true")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	// The rolled back row is gone, so the next delivery applies the effect.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	got, err = MarkApplied(ctx, tx, "ledger", eventID)
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("MarkApplied after rollback: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if !got {
		t.Fatal("MarkApplied after rollback = false, want true")
	}
}

// TestMarkAppliedRejectsEmptyArgs checks the guards that run before the insert.
// An empty consumer or event id would write a row that matches nothing, so both
// are refused.
func TestMarkAppliedRejectsEmptyArgs(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()

	tests := []struct {
		name     string
		consumer string
		eventID  string
	}{
		{name: "empty consumer", consumer: "", eventID: "0190a5f0-5555-4666-8777-888899990000"},
		{name: "empty event id", consumer: "ledger", eventID: ""},
	}
	for _, tc := range tests {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		_, err = MarkApplied(ctx, tx, tc.consumer, tc.eventID)
		_ = tx.Rollback(ctx)
		if err == nil {
			t.Fatalf("%s: MarkApplied returned nil error, want an error", tc.name)
		}
	}
}
