package remittance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/outbox"
)

// This file is the consumer of the claims events. It is the first consumer in
// the system. It pulls messages from JetStream and applies each one exactly once
// per consumer name, using the inbox table as the record of what was applied
// (rule S6b, design fact 4).
//
// For each message the handler does, in order:
//
//  1. Reads the event id from the Nats-Msg-Id header. The outbox sets that
//     header to the event id on every publish, so it is the stable identity of
//     the event.
//  2. Opens a transaction and records the event in the inbox with
//     outbox.MarkApplied. The insert is a no-op when the row exists.
//  3. If the row already existed, the event was applied before: it rolls back
//     the empty transaction and acks the message (a duplicate, S6b).
//  4. Otherwise applies the event to the projection (ApplyClaimEvent) in the same
//     transaction, so the inbox row and the effect commit together.
//  5. Commits, then acks. Any error before the commit rolls back, so no inbox row
//     is left without its effect, and the message is Naked for redelivery (S6).

// consumerAckWait is how long the server waits for an ack before it redelivers a
// message. It is longer than a normal apply, so a slow transaction is not
// redelivered while it is still running.
const consumerAckWait = 30 * time.Second

// consumerFilter is the subject filter of the consumer. It matches every claims
// event (claims.claim.paid, claims.claim.rejected, claims.claim.reversed, and any
// later claims.claim.* topic).
const consumerFilter = "claims.claim.>"

// consumerRetryDelay is the pause before Run asks for messages again after a
// Fetch error. It stops a broken connection from turning into a busy loop.
const consumerRetryDelay = time.Second

// fetchWait is how long one Fetch waits for messages before it returns an empty
// batch. It is short so Run notices a cancelled context quickly.
const fetchWait = time.Second

// Consumer pulls claims events from one JetStream stream and applies them with
// the exactly-once rule above. name is the durable consumer name and also the
// key the inbox uses, so two consumers never block each other.
type Consumer struct {
	// pool is the connection pool the handler begins transactions on.
	pool *pgxpool.Pool
	// js is the JetStream context used to create the consumer and to pull.
	js jetstream.JetStream
	// stream is the stream that holds the claims events, normally CLAIMS.
	stream string
	// name is the durable consumer name and the inbox consumer key.
	name string
	// logger receives the warnings the consumer writes. It is never nil.
	logger *slog.Logger
}

// NewConsumer returns a Consumer that reads stream through js and applies the
// events to the database in pool. name is the durable consumer name. A nil logger
// is replaced by slog.Default, so the consumer never logs through a nil value.
func NewConsumer(pool *pgxpool.Pool, js jetstream.JetStream, stream, name string, logger *slog.Logger) *Consumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Consumer{pool: pool, js: js, stream: stream, name: name, logger: logger}
}

// Run creates or updates the durable consumer and then pulls batches of up to
// batch messages until ctx is done. It returns ctx.Err() on shutdown.
//
// The consumer config is written with CreateOrUpdate, so a restart reuses the
// same durable position. Each pull waits up to one second. A message whose
// Handle fails is Naked by Handle and redelivered later, and the loop keeps
// going with the rest of the batch, so one bad message does not stop the stream.
//
// It returns an error when batch is not positive, or when the consumer cannot be
// created. A Fetch error is logged and retried after a short pause.
func (c *Consumer) Run(ctx context.Context, batch int) error {
	if batch <= 0 {
		return fmt.Errorf("remittance.Consumer.Run: batch must be positive, got %d", batch)
	}

	// AckExplicitPolicy means every message must be acked or naked. Nothing is
	// acked implicitly by the pull, so a message that is never handled is
	// redelivered. AckWait gives a slow apply time before a redelivery.
	cons, err := c.js.CreateOrUpdateConsumer(ctx, c.stream, jetstream.ConsumerConfig{
		Durable:       c.name,
		FilterSubject: consumerFilter,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       consumerAckWait,
	})
	if err != nil {
		return fmt.Errorf("remittance.Consumer.Run: create consumer %s on %s: %w", c.name, c.stream, err)
	}

	for {
		// Check the context before each pull. Fetch does not take a context, so this
		// is the point where shutdown is noticed.
		if err := ctx.Err(); err != nil {
			return err
		}

		msgs, err := cons.Fetch(batch, jetstream.FetchMaxWait(fetchWait))
		if err != nil {
			c.logger.WarnContext(ctx, "remittance: fetch failed", "consumer", c.name, "err", err)
			// Wait before retrying, but wake up at once on shutdown.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(consumerRetryDelay):
			}
			continue
		}

		// Handle each message in the batch. Handle does its own ack or nak, so the
		// loop only logs the error and moves on.
		for msg := range msgs.Messages() {
			if err := c.Handle(ctx, msg); err != nil {
				c.logger.WarnContext(ctx, "remittance: message not applied, will be redelivered",
					"consumer", c.name, "subject", msg.Subject(), "err", err)
			}
		}

		// A timeout ends a batch that had fewer messages than asked for. That is
		// normal, so it is not logged. Any other batch error is worth a log line.
		if err := msgs.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) {
			c.logger.WarnContext(ctx, "remittance: batch ended with error", "consumer", c.name, "err", err)
		}
	}
}

// Handle processes one message: it records the event in the inbox, applies it
// when the record is new, and then acks. It is exported so a test can feed
// messages without the pull loop, and it takes the jetstream.Msg interface so a
// fake message can stand in for a real one.
//
// The result of each path:
//   - no Nats-Msg-Id header: the event cannot be deduped, so it is Terminated (no
//     redelivery) and Handle returns nil after the Term succeeds;
//   - the inbox row already exists: a duplicate. The transaction is rolled back,
//     the message is acked and Handle returns nil;
//   - the effect applies and the commit succeeds: the message is acked and
//     Handle returns nil;
//   - any error before the commit (a bad payload, a database error, a failed
//     commit): the transaction rolls back, the message is Naked for redelivery and
//     Handle returns the error. No inbox row is kept, so the redelivery is applied
//     as if it were new (S6).
//
// The ack after the commit is what makes this safe in both directions. A crash
// between commit and ack redelivers the message, which then finds the inbox row
// and is acked as a duplicate (S6b).
func (c *Consumer) Handle(ctx context.Context, msg jetstream.Msg) error {
	// The event id is the dedupe key. Without it the inbox cannot record the event,
	// so a redelivery could apply it twice. Such a message cannot be processed
	// safely, so it is terminated instead of being retried forever.
	// A header that is not a uuid is just as bad: the inbox column is uuid, so
	// the insert would fail and a Nak would redeliver it forever (a poison
	// message). Both cases are terminated.
	eventID := msg.Headers().Get("Nats-Msg-Id")
	if _, perr := parseUUID(eventID); eventID == "" || perr != nil {
		c.logger.WarnContext(ctx, "remittance: message has no usable Nats-Msg-Id, terminating",
			"consumer", c.name, "subject", msg.Subject(), "msg_id", eventID)
		if err := msg.Term(); err != nil {
			return fmt.Errorf("remittance.Consumer.Handle: term message without event id: %w", err)
		}
		return nil
	}

	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return c.nak(msg, fmt.Errorf("remittance.Consumer.Handle: begin: %w", err))
	}
	// Rollback is deferred on every path. After a successful Commit it returns
	// ErrTxClosed, which is ignored, so the defer is always safe.
	defer func() { _ = tx.Rollback(ctx) }()

	// Record the event first. The inbox insert is the claim on the effect: only the
	// first delivery gets true back and runs the effect.
	applied, err := outbox.MarkApplied(ctx, tx, c.name, eventID)
	if err != nil {
		return c.nak(msg, fmt.Errorf("remittance.Consumer.Handle: mark applied %s: %w", eventID, err))
	}
	if !applied {
		// A duplicate delivery. The effect ran on the first delivery, so the empty
		// transaction is rolled back and the message is acked so it stops coming back.
		_ = tx.Rollback(ctx)
		if err := msg.Ack(); err != nil {
			return fmt.Errorf("remittance.Consumer.Handle: ack duplicate %s: %w", eventID, err)
		}
		return nil
	}

	// The first delivery: apply the effect in the same transaction as the inbox
	// row (design fact 4).
	if err := ApplyClaimEvent(ctx, tx, eventID, msg.Subject(), msg.Data()); err != nil {
		return c.nak(msg, fmt.Errorf("remittance.Consumer.Handle: apply %s: %w", eventID, err))
	}

	// Commit makes the inbox row and the effect visible together.
	if err := tx.Commit(ctx); err != nil {
		return c.nak(msg, fmt.Errorf("remittance.Consumer.Handle: commit %s: %w", eventID, err))
	}

	// Ack only after the commit, so an ack never outlives a rolled back effect.
	if err := msg.Ack(); err != nil {
		return fmt.Errorf("remittance.Consumer.Handle: ack %s: %w", eventID, err)
	}
	return nil
}

// nak asks JetStream to redeliver msg and returns cause, so the caller can write
// `return c.nak(msg, err)`. If the Nak itself fails, the Nak error is joined to
// cause, so neither failure is lost. The message is then redelivered after AckWait
// by the server, which is the same outcome as a Nak that never arrived.
func (c *Consumer) nak(msg jetstream.Msg, cause error) error {
	if err := msg.Nak(); err != nil {
		return errors.Join(cause, fmt.Errorf("remittance.Consumer: nak: %w", err))
	}
	return cause
}
