// Package outbox moves business events to the message broker without losing
// them and without a dual write.
//
// The problem: a payment is captured in Postgres and an event must go to NATS.
// If the service writes to Postgres and then publishes, a crash between the
// two loses the event. If it publishes first, a rollback announces a change
// that never happened. The outbox fixes both. The event is a row in the
// outbox table, written in the SAME transaction as the business change
// (design fact 3). A separate publisher reads committed rows and sends them.
//
// This package enforces rules in spec/README.md:
//
//   - S5 (an event reaches the broker only if its business change committed):
//     Enqueue writes the row inside the caller's transaction. A rolled back
//     transaction leaves no row, and the publisher reads only committed rows.
//   - S6 (every committed event is eventually applied): the publisher retries
//     unpublished rows on every run. See publisher.go.
//   - S6b (a duplicate delivery never applies the effect twice): every event
//     carries a stable EventID. The sink sends it as the broker dedupe key, and
//     the consumer records it in the inbox (inbox.go).
//
// The proofs are in spec/Outbox.tla. The design facts the caller must keep:
//
//   - Enqueue runs inside the same pgx.Tx as the business write. If it runs
//     after commit instead, a crash in between loses the event, and S5 no
//     longer holds.
//   - The event row is written by Enqueue only, never by the publisher. The
//     publisher only marks rows published.
package outbox

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrEmptyTopic means the event has no NATS subject. Without a subject the
	// publisher has nowhere to send it, so the row is refused up front instead
	// of sitting unpublished forever.
	ErrEmptyTopic = errors.New("outbox: event topic is empty")

	// ErrNilPayload means the event payload is nil. The outbox payload column is
	// NOT NULL. A nil slice would be stored as NULL, and the insert would fail
	// later in a less clear place, so the check runs first.
	ErrNilPayload = errors.New("outbox: event payload is nil")
)

// Event is one row to publish. It is written by Enqueue and read back by the
// publisher.
//
// EventID is a UUID string in the 8-4-4-4-12 hex form. It is the stable
// identity of the event. The same EventID is sent with every delivery, so a
// duplicate send can be recognised by the broker (Nats-Msg-Id) and by the
// consumer (inbox), which is what S6b needs.
//
// Topic is the NATS subject, for example "payments.payment.captured".
// AggregateID is the business id the event is about, for example a payment
// id. Payload is opaque bytes. The caller chooses JSON or protobuf.
type Event struct {
	// EventID is the UUID of the event. Enqueue generates one when it is empty.
	EventID string

	// Topic is the NATS subject the event is published to.
	Topic string

	// AggregateID is the business id the event belongs to.
	AggregateID string

	// Payload is the encoded event body. It must not be nil.
	Payload []byte
}

// enqueueSQL writes one unpublished outbox row. published_at and attempts take
// their defaults (NULL and 0), so a new row is always eligible for the
// publisher. The insert uses the caller's transaction, so the row commits or
// rolls back together with the business change (S5).
const enqueueSQL = `
INSERT INTO outbox (event_id, topic, aggregate_id, payload)
VALUES ($1, $2, $3, $4)`

// Enqueue writes one event row inside the caller's transaction (design fact 3,
// S5). The row is visible to the publisher only after tx commits. If tx rolls
// back, the row is never seen and the event is never published.
//
// The business write and Enqueue must share tx. Calling Enqueue on a separate
// connection or after commit breaks S5.
//
// If e.EventID is empty, Enqueue generates a random UUID and returns the Event
// with that EventID set. The returned Event is the one to log or return to the
// caller, because it carries the id that the broker will dedupe on. Topic must
// be non-empty and Payload must be non-nil, or Enqueue returns ErrEmptyTopic or
// ErrNilPayload without touching the database.
func Enqueue(ctx context.Context, tx pgx.Tx, e Event) (Event, error) {
	// Validate before the insert. A bad row is refused here instead of being
	// stored and then blocking the publisher.
	if e.Topic == "" {
		return Event{}, fmt.Errorf("outbox.Enqueue: %w", ErrEmptyTopic)
	}
	if e.Payload == nil {
		return Event{}, fmt.Errorf("outbox.Enqueue: %w", ErrNilPayload)
	}

	// The id must exist before the insert, because the broker dedupe key and the
	// consumer inbox both rely on it. Generating it here, inside the business
	// transaction, means it is part of the same write.
	if e.EventID == "" {
		id, err := newEventID()
		if err != nil {
			return Event{}, fmt.Errorf("outbox.Enqueue: %w", err)
		}
		e.EventID = id
	}

	if _, err := tx.Exec(ctx, enqueueSQL, e.EventID, e.Topic, e.AggregateID, e.Payload); err != nil {
		return Event{}, fmt.Errorf("outbox.Enqueue: insert event %s: %w", e.EventID, err)
	}
	return e, nil
}

// newEventID returns a random version 4 UUID in the 8-4-4-4-12 hex form. It is
// built from 16 bytes of crypto/rand, so the package needs no uuid library.
//
// The version and variant bits are set as RFC 4122 requires. A UUID with the
// wrong bits is still accepted by Postgres, but other tools reject it, and a
// well-formed id is part of the event contract.
func newEventID() (string, error) {
	var b [16]byte
	// crypto/rand is used, not math/rand. Two services must not generate the
	// same id, because the broker and the inbox would drop the second event as
	// a duplicate.
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("outbox.newEventID: read random bytes: %w", err)
	}
	// Byte 6 holds the version in its high nibble. 0x40 means version 4.
	b[6] = (b[6] & 0x0f) | 0x40
	// Byte 8 holds the variant in its two high bits. 0x80 means RFC 4122.
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}
