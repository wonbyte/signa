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

	"github.com/wonbyte/signa/internal/health"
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

// DefaultNakBaseDelay is the Nak delay after the first failed delivery. The
// delay doubles with each further delivery (see nakDelay).
const DefaultNakBaseDelay = time.Second

// DefaultNakMaxDelay caps the Nak delay. A transient failure such as a database
// outage is retried at this pace for as long as it lasts, with no delivery cap,
// because S6 requires every committed event to be applied eventually.
const DefaultNakMaxDelay = 30 * time.Second

// DefaultBackOff returns the server-side redelivery intervals for a message that
// was delivered but neither acked nor naked (a crashed or hung handler). The
// server uses BackOff instead of AckWait for those; the last interval repeats.
// A Nak with a delay does not use it; Handle sets that delay itself. The slice is
// a copy, so a caller may change it.
func DefaultBackOff() []time.Duration {
	return []time.Duration{consumerAckWait, 2 * time.Minute, 10 * time.Minute}
}

// Limits tunes the redelivery of a message that failed for a transient reason.
// There is deliberately no delivery cap: MaxDeliver is not set on the consumer,
// because a cap would eventually drop a real event after a long outage and break
// S6. Only a poison payload (see ParseClaimEvent) is ever dropped.
// NewConsumer starts with the Default* values; WithLimits replaces them, which
// tests use to keep delays short.
type Limits struct {
	// BackOff is the server redelivery schedule for unacknowledged messages. It may
	// be empty, in which case AckWait alone applies.
	BackOff []time.Duration
	// NakBaseDelay is the Nak delay after the first failed delivery. The delay
	// doubles for each later delivery, up to NakMaxDelay.
	NakBaseDelay time.Duration
	// NakMaxDelay is the largest Nak delay.
	NakMaxDelay time.Duration
}

// DefaultLimits returns the production redelivery limits.
func DefaultLimits() Limits {
	return Limits{
		BackOff:      DefaultBackOff(),
		NakBaseDelay: DefaultNakBaseDelay,
		NakMaxDelay:  DefaultNakMaxDelay,
	}
}

// validate reports a Limits value the delay math cannot use.
func (l Limits) validate() error {
	if l.NakBaseDelay <= 0 || l.NakMaxDelay < l.NakBaseDelay {
		return fmt.Errorf("need 0 < NakBaseDelay <= NakMaxDelay, got %s and %s", l.NakBaseDelay, l.NakMaxDelay)
	}
	return nil
}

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
	// limits bound the redelivery of a failing message. Never the zero value
	// after NewConsumer.
	limits Limits

	// beat is the liveness heartbeat of Run. Nil means no heartbeat.
	beat *health.Heartbeat
}

// WithHeartbeat makes Run beat h once per fetch cycle and returns c. An idle
// stream still beats, because each Fetch returns after fetchWait with or
// without messages. S6 assumes the consumer keeps running; the liveness probe
// that watches h restarts a consumer stuck on a hung call. Call it before Run.
func (c *Consumer) WithHeartbeat(h *health.Heartbeat) *Consumer {
	c.beat = h
	return c
}

// NewConsumer returns a Consumer that reads stream through js and applies the
// events to the database in pool. name is the durable consumer name. A nil logger
// is replaced by slog.Default, so the consumer never logs through a nil value.
func NewConsumer(pool *pgxpool.Pool, js jetstream.JetStream, stream, name string, logger *slog.Logger) *Consumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Consumer{pool: pool, js: js, stream: stream, name: name, logger: logger, limits: DefaultLimits()}
}

// WithLimits replaces the redelivery limits and returns c, so it chains after
// NewConsumer. Call it before Run or Handle. The limits are checked when Run
// creates the consumer, so a bad value is reported there.
func (c *Consumer) WithLimits(l Limits) *Consumer {
	c.limits = l
	return c
}

// Run creates or updates the durable consumer and then pulls batches of up to
// batch messages until ctx is done. It returns ctx.Err() on shutdown.
//
// The consumer config is written with CreateOrUpdate, so a restart reuses the
// same durable position. Each pull waits up to one second. A message whose
// Handle fails for a transient reason is Naked with a growing delay by Handle and
// redelivered later, without a limit (S6). A poison message is Terminated by
// Handle. The loop keeps going with the rest of the batch, so one bad message
// does not stop the stream.
//
// It returns an error when batch is not positive, or when the consumer cannot be
// created. A Fetch error is logged and retried after a short pause.
func (c *Consumer) Run(ctx context.Context, batch int) error {
	if batch <= 0 {
		return fmt.Errorf("remittance.Consumer.Run: batch must be positive, got %d", batch)
	}
	if err := c.limits.validate(); err != nil {
		return fmt.Errorf("remittance.Consumer.Run: limits: %w", err)
	}

	// AckExplicitPolicy means every message must be acked or naked. Nothing is
	// acked implicitly by the pull, so a message that is never handled is
	// redelivered. AckWait gives a slow apply time before a redelivery.
	//
	// MaxDeliver is left unset (unlimited) on purpose. S6 says every committed
	// event is eventually applied, so a database outage of any length must not
	// use up a message's deliveries. Poison messages are Terminated by Handle
	// instead. BackOff spaces out redeliveries of a message that was never acked
	// or naked, and overrides AckWait for them. It does not apply to a Nak:
	// Handle delays those itself with NakWithDelay.
	cons, err := c.js.CreateOrUpdateConsumer(ctx, c.stream, jetstream.ConsumerConfig{
		Durable:       c.name,
		FilterSubject: consumerFilter,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       consumerAckWait,
		BackOff:       c.limits.BackOff,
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
		// One more cycle started: the loop is turning (see WithHeartbeat). A
		// failed fetch also beats, after its short retry wait: a broker outage is
		// not a wedged loop, and a restart would not fix it.
		c.beat.Beat()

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
//   - a payload that can never apply (bad JSON, bad ids or dates, a status that
//     does not match the topic, a negative amount; see ParseClaimEvent): checked
//     before any transaction. The identical bytes would fail on every delivery,
//     so the message is logged as dead-lettered and Terminated at once, and
//     Handle returns the error;
//   - any error after that check (begin, inbox insert, apply SQL, commit): these
//     are transient, for example the database is down. The transaction rolls
//     back, the message is Naked with a delay that grows with the delivery count
//     up to NakMaxDelay (NakWithDelay) and Handle returns the error. No inbox row
//     is kept, so the redelivery is applied as if it were new. There is no
//     delivery cap and no Term on this path: S6 requires every committed event to
//     be applied eventually, so only bytes that can never apply are dropped.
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

	// Validate the payload before any database work. This is a pure function of the
	// bytes, so a failure is permanent and the message is dropped. Everything after
	// this point depends on the database and is retried without limit (S6).
	proj, perr := ParseClaimEvent(eventID, msg.Subject(), msg.Data())
	if perr != nil {
		return c.deadLetter(ctx, msg, eventID, perr)
	}

	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return c.nak(ctx, msg, eventID, fmt.Errorf("remittance.Consumer.Handle: begin: %w", err))
	}
	// Rollback is deferred on every path. After a successful Commit it returns
	// ErrTxClosed, which is ignored, so the defer is always safe.
	defer func() { _ = tx.Rollback(ctx) }()

	// Record the event first. The inbox insert is the claim on the effect: only the
	// first delivery gets true back and runs the effect.
	applied, err := outbox.MarkApplied(ctx, tx, c.name, eventID)
	if err != nil {
		return c.nak(ctx, msg, eventID, fmt.Errorf("remittance.Consumer.Handle: mark applied %s: %w", eventID, err))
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
	if err := proj.apply(ctx, tx); err != nil {
		return c.nak(ctx, msg, eventID, fmt.Errorf("remittance.Consumer.Handle: apply %s: %w", eventID, err))
	}

	// Commit makes the inbox row and the effect visible together.
	if err := tx.Commit(ctx); err != nil {
		return c.nak(ctx, msg, eventID, fmt.Errorf("remittance.Consumer.Handle: commit %s: %w", eventID, err))
	}

	// Ack only after the commit, so an ack never outlives a rolled back effect.
	if err := msg.Ack(); err != nil {
		return fmt.Errorf("remittance.Consumer.Handle: ack %s: %w", eventID, err)
	}
	return nil
}

// meta returns the stream sequence and delivery count of msg for logs and delay
// math. When the metadata cannot be read it reports delivery 1 and sequence 0.
func meta(msg jetstream.Msg) (streamSeq, delivered uint64) {
	if md, err := msg.Metadata(); err == nil && md != nil {
		return md.Sequence.Stream, md.NumDelivered
	}
	return 0, 1
}

// nak handles a transient failure of msg and returns cause, so the caller can
// write `return c.nak(ctx, msg, id, err)`. It asks JetStream to redeliver the
// message after nakDelay, a delay that grows with the delivery count up to
// NakMaxDelay, so an outage is retried at a slow steady pace. It never gives up
// and never Terms: S6 requires the event to be applied once the database is back.
// The inbox row was rolled back, so nothing is half applied (S6b). If the Nak
// itself fails, that error is joined to cause; the server then redelivers after
// AckWait or BackOff.
func (c *Consumer) nak(ctx context.Context, msg jetstream.Msg, eventID string, cause error) error {
	_, delivered := meta(msg)
	if err := msg.NakWithDelay(c.nakDelay(delivered)); err != nil {
		return errors.Join(cause, fmt.Errorf("remittance.Consumer: nak: %w", err))
	}
	return cause
}

// deadLetter drops a poison message: it logs an error that says the message is
// dead-lettered, with the subject, stream sequence, event id, delivery count and
// error, and Terminates it so the server never redelivers it. Redelivering the
// same bytes could not succeed. It returns cause, joined with the Term error if
// Term fails (the server then redelivers, and the next delivery tries again).
func (c *Consumer) deadLetter(ctx context.Context, msg jetstream.Msg, eventID string, cause error) error {
	seq, delivered := meta(msg)
	c.logger.ErrorContext(ctx, "remittance: message dead-lettered, giving up",
		"consumer", c.name, "subject", msg.Subject(), "stream_seq", seq,
		"event_id", eventID, "deliveries", delivered, "err", cause)
	if err := msg.Term(); err != nil {
		return errors.Join(cause, fmt.Errorf("remittance.Consumer: term dead letter: %w", err))
	}
	return cause
}

// nakDelay returns the Nak delay after the delivery number delivered (1 for the
// first): NakBaseDelay doubled once per earlier failure, capped at NakMaxDelay.
// The loop stops at the cap, so the shift cannot overflow.
func (c *Consumer) nakDelay(delivered uint64) time.Duration {
	d := c.limits.NakBaseDelay
	for i := uint64(1); i < delivered && d < c.limits.NakMaxDelay; i++ {
		d *= 2
	}
	return min(d, c.limits.NakMaxDelay)
}
