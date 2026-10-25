package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/health"
)

// defaultBatch is used when NewPublisher gets a batch size of zero or less.
// A batch that is too small makes the publisher slow. A batch that is too
// large holds row locks for a long time while the broker is called.
const defaultBatch = 100

// Sink is where the publisher sends events. It is the broker side of the
// outbox.
//
// Publish must be synchronous. It returns nil only after the broker has durably
// acked the message. The publisher marks a row published only after Publish
// returns nil (S6). If Publish returned before the ack, a broker failure would
// mark the row published and lose the event. JetStreamSink satisfies this with
// PublishMsg, and a test fake does too.
type Sink interface {
	// Publish sends e to the broker and returns nil once the broker has acked it.
	Publish(ctx context.Context, e Event) error
}

// Publisher moves committed outbox rows to a Sink and marks them published.
// Several Publisher values may run against the same pool at once. The claim
// query uses FOR UPDATE SKIP LOCKED, so they split the work between them.
type Publisher struct {
	// pool is the database the outbox table lives in. The publisher reads and
	// writes outbox rows only, and never touches business tables.
	pool *pgxpool.Pool

	// sink is the broker that receives the events.
	sink Sink

	// batch is the maximum number of rows claimed by one PublishOnce call.
	batch int

	// logger receives warnings when a publish fails.
	logger *slog.Logger

	// beat is the liveness heartbeat of Run. Nil means no heartbeat
	// (health.Heartbeat.Beat is nil-safe).
	beat *health.Heartbeat
}

// WithHeartbeat makes Run beat h once per pass and returns p, so it chains
// after NewPublisher. The service's liveness probe fails when the beats stop,
// which is how a publisher stuck on a hung broker call gets restarted (S6
// assumes the publisher keeps running). Call it before Run.
func (p *Publisher) WithHeartbeat(h *health.Heartbeat) *Publisher {
	p.beat = h
	return p
}

// NewPublisher returns a publisher that reads from pool and sends to sink,
// claiming at most batch rows per PublishOnce call. A batch of zero or less
// uses defaultBatch. A nil logger uses slog.Default.
func NewPublisher(pool *pgxpool.Pool, sink Sink, batch int, logger *slog.Logger) *Publisher {
	if batch <= 0 {
		batch = defaultBatch
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Publisher{pool: pool, sink: sink, batch: batch, logger: logger}
}

// claimSQL selects up to $1 unpublished rows in insert order and locks them
// for the rest of the transaction.
//
// ORDER BY id keeps the outbox order. Events of one aggregate leave in the
// order they were written, which is the order the consumer expects.
//
// FOR UPDATE takes a row lock, so no other publisher can claim the same row
// while this one is sending it.
//
// SKIP LOCKED makes the query skip rows another publisher already locked,
// instead of waiting for them. Several replicas can therefore publish in
// parallel on different rows without blocking each other. If a replica
// crashes, its connection drops, Postgres releases its locks, and the rows
// are claimed again by another replica (S6).
//
// The partial index outbox_unpublished_idx covers this query, so the scan
// touches only the unpublished rows.
const claimSQL = `
SELECT id, event_id, topic, aggregate_id, payload
  FROM outbox
 WHERE published_at IS NULL
 ORDER BY id
 LIMIT $1
   FOR UPDATE SKIP LOCKED`

// markPublishedSQL records that the broker acked the row. attempts is counted
// on success too, so the column is the number of times the row was sent.
const markPublishedSQL = `
UPDATE outbox
   SET published_at = now(), attempts = attempts + 1
 WHERE id = $1`

// bumpAttemptsSQL records a failed send without marking the row published. The
// row stays unpublished and is tried again on the next run.
const bumpAttemptsSQL = `
UPDATE outbox
   SET attempts = attempts + 1
 WHERE id = $1`

// claimedRow is one row read by claimSQL. id is the outbox primary key used by
// the UPDATE statements. The rest is the Event to send.
type claimedRow struct {
	// id is the outbox primary key. The row is updated by this id.
	id int64

	// event is the event to publish.
	event Event
}

// PublishOnce claims up to batch unpublished rows, sends them to the sink in
// id order, and marks each one published after the broker acks it. It returns
// the number of rows marked published and commits them.
//
// The whole batch runs in one transaction, in this order:
//
//  1. BEGIN, then claim rows with claimSQL (FOR UPDATE SKIP LOCKED).
//  2. For each row, call sink.Publish. On success, mark the row published. On
//     failure, bump attempts, log a warning, and stop the batch.
//  3. COMMIT. Marks and attempt counts are durable only after this.
//
// Why each step is needed:
//
//   - The publisher reads only committed rows (READ COMMITTED, the default).
//     An outbox row from a rolled back business transaction is never seen, so
//     the broker never receives an event whose change did not happen (S5).
//   - A crash between Publish and the mark leaves the row unpublished. It is
//     sent again on the next run. That is the at-least-once duplicate the spec
//     allows. The Nats-Msg-Id header lets the broker drop the re-send, and the
//     inbox lets the consumer skip it (S6b).
//   - The batch stops at the first failure. Later events of the same aggregate
//     must not reach the broker before an earlier one that failed. A failed row
//     blocks the rows after it until it succeeds. A poison row therefore stalls
//     the queue. The attempts column makes that visible.
//   - The rows stay locked until COMMIT, so no other replica sends them in the
//     meantime (SKIP LOCKED above).
//
// On a publish failure, PublishOnce returns the count of rows marked before the
// failure and the error. Those rows are committed, because their marks are
// durable. On a database error the whole batch is rolled back, so the count is
// 0 and every row is sent again next time.
func (p *Publisher) PublishOnce(ctx context.Context) (int, error) {
	// READ COMMITTED is named explicitly. It is the Postgres default, but the
	// publisher depends on it: it must see rows committed after its snapshot
	// started, and never see uncommitted rows (S5).
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("outbox.PublishOnce: begin: %w", err)
	}
	// Rollback after a successful Commit returns ErrTxClosed and does nothing,
	// so this defer is safe on every path. It runs on a context without
	// cancellation so the rollback is sent to the server even when ctx is done.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	rows, err := tx.Query(ctx, claimSQL, p.batch)
	if err != nil {
		return 0, fmt.Errorf("outbox.PublishOnce: claim: %w", err)
	}
	claimed, err := pgx.CollectRows(rows, scanClaimed)
	if err != nil {
		return 0, fmt.Errorf("outbox.PublishOnce: read claimed rows: %w", err)
	}

	// n counts rows whose mark is inside this transaction. It is returned only
	// when the commit succeeds.
	n := 0
	var pubErr error
	for _, row := range claimed {
		if err := p.sink.Publish(ctx, row.event); err != nil {
			// Stop here, so a later event of the same aggregate is not sent before
			// this one. Count the failure in attempts, and keep the row unpublished
			// so it is retried.
			pubErr = fmt.Errorf("outbox.PublishOnce: publish event %s on %s: %w",
				row.event.EventID, row.event.Topic, err)
			p.logger.WarnContext(ctx, "outbox publish failed",
				"event_id", row.event.EventID,
				"topic", row.event.Topic,
				"aggregate_id", row.event.AggregateID,
				"err", err)
			if _, uerr := tx.Exec(ctx, bumpAttemptsSQL, row.id); uerr != nil {
				// The failure could not be recorded, so the batch is rolled back and
				// the rows already sent in it are sent again. That is safe (S6b).
				return 0, fmt.Errorf("outbox.PublishOnce: record failed attempt for event %s: %w",
					row.event.EventID, uerr)
			}
			break
		}

		// The broker acked the event, so mark the row published. Marking is
		// inside the transaction, so the mark and the other marks commit together.
		if _, err := tx.Exec(ctx, markPublishedSQL, row.id); err != nil {
			// The event was sent but the mark is rolled back. The row is sent
			// again next run. That is the at-least-once duplicate, not a loss.
			return 0, fmt.Errorf("outbox.PublishOnce: mark event %s published: %w",
				row.event.EventID, err)
		}
		n++
	}

	// Commit the marks and attempt counts. Until this succeeds, nothing is
	// recorded as published. A failed commit means every row will be sent again,
	// so the count is reported as 0.
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("outbox.PublishOnce: commit: %w", err)
	}
	return n, pubErr
}

// scanClaimed converts one row of claimSQL into a claimedRow. It is the
// RowToFunc used by pgx.CollectRows.
//
// event_id is a uuid column. pgx returns it as a string in the 8-4-4-4-12
// form, which is what Event.EventID holds.
func scanClaimed(row pgx.CollectableRow) (claimedRow, error) {
	var (
		r       claimedRow
		eventID string
	)
	if err := row.Scan(&r.id, &eventID, &r.event.Topic, &r.event.AggregateID, &r.event.Payload); err != nil {
		return claimedRow{}, fmt.Errorf("outbox.scanClaimed: %w", err)
	}
	r.event.EventID = eventID
	return r, nil
}

// Run calls PublishOnce every interval until ctx is done. It returns ctx.Err(),
// which is context.Canceled or context.DeadlineExceeded. It never returns a
// publish error. A failed batch is logged and the loop continues, so one broker
// outage does not stop the publisher for good. Rows that failed are retried on
// the next tick (S6).
//
// The first run starts at once. Later runs wait interval after each run ends.
// Run is the liveness loop assumed by S6 (spec/README.md, fairness). If it
// stops, S6 cannot hold, so the caller should give it a liveness probe. An
// interval of zero or less is an error, because a ticker cannot use it.
func (p *Publisher) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("outbox.Run: interval must be positive, got %s", interval)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if _, err := p.PublishOnce(ctx); err != nil && ctx.Err() == nil {
			// Log and keep going. A cancelled context also makes PublishOnce fail,
			// but that is the normal shutdown path, so it is not logged here.
			p.logger.WarnContext(ctx, "outbox publish run failed", "err", err)
		}
		// A pass ended, failed or not: the loop is turning. A pass that hangs
		// never gets here, and the heartbeat goes stale.
		p.beat.Beat()

		// Waiting in select lets shutdown interrupt the wait right away. Checking
		// ctx.Done() only at the top of the loop would delay shutdown by a full
		// interval.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
