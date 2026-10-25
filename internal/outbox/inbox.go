package outbox

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// markAppliedSQL inserts the inbox row for one event and consumer. ON
// CONFLICT (event_id, consumer) DO NOTHING makes a second insert of the
// same pair a no-op instead of an error. The inbox primary key is
// (event_id, consumer) (migrations/payments/000002_create_outbox.up.sql),
// so each consumer applies an event once and different consumers do not
// block each other.
const markAppliedSQL = `
INSERT INTO inbox (event_id, consumer)
VALUES ($1, $2)
ON CONFLICT (event_id, consumer) DO NOTHING`

// MarkApplied records that consumer has applied event eventID, inside the
// caller's transaction (design fact 4, S6b). It returns:
//
//   - (true, nil) the first time. The caller runs the effect of the event.
//   - (false, nil) when the row already exists. This is a duplicate delivery.
//     The caller must skip the effect and ack the message. The effect has
//     already run once, so running it again would apply it twice (S6b).
//
// The caller must call MarkApplied in the same transaction as the effect, and
// commit both together (design fact 4). If the effect were committed first, a
// crash between the two would apply the effect with no inbox row, and the
// redelivery would apply it a second time.
//
// The insert uses ON CONFLICT DO NOTHING and reads RowsAffected. Postgres
// reports 0 rows for a conflict and 1 for a new row, which is simpler and
// safer than catching a unique violation error.
func MarkApplied(ctx context.Context, tx pgx.Tx, consumer, eventID string) (bool, error) {
	if consumer == "" {
		return false, errors.New("outbox.MarkApplied: consumer is empty")
	}
	if eventID == "" {
		return false, errors.New("outbox.MarkApplied: eventID is empty")
	}
	tag, err := tx.Exec(ctx, markAppliedSQL, eventID, consumer)
	if err != nil {
		return false, fmt.Errorf("outbox.MarkApplied: insert inbox row for event %s: %w", eventID, err)
	}
	// RowsAffected is 1 when the row was new and 0 when the conflict clause
	// skipped it. Any other value means the statement changed something it
	// should not have, so it is reported instead of being guessed at.
	switch n := tag.RowsAffected(); n {
	case 1:
		return true, nil
	case 0:
		return false, nil
	default:
		return false, fmt.Errorf("outbox.MarkApplied: expected 0 or 1 rows, got %d", n)
	}
}
