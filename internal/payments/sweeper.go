package payments

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/health"
	"github.com/wonbyte/signa/internal/idempotency"
)

// expireTxnPrefix is the fixed prefix of the ledger txn_id for an expiry.
// A system operation (not a client request) has no idempotency key, so its
// txn_id is this prefix followed by the payment id. The ledger groups rows
// by txn_id, so each payment's expiry is one group of rows. An expiry
// releases the whole remaining hold, after which nothing is on hold, so a
// payment is expired at most once and its expire txn_id gets one group.
//
// The prefix is reserved: a client key that starts with it is refused with
// ErrReservedKey (see systemTxnPrefixes in service.go), so this txn_id can
// never be taken for the effect of a client request by the ledger fence of
// runOperation (S1).
const expireTxnPrefix = "expire:"

// selectExpirableSQL finds payments that still have money on hold and are
// past their deadline, whatever their status (S9). A payment that was partly
// captured (status captured) or partly captured and refunded (status
// refunded) can still hold the rest of its authorization, and that rest must
// be released too.
//
// "captured + released < authorized" is "the remaining hold is > 0". It is
// the exact predicate of the partial index payments_expires_at_idx
// (migrations/payments/000003_expire_any_remaining_hold.up.sql), so Postgres
// can use the index and read only the rows that can expire. Keep the two in
// step.
//
// now() is used here on purpose, not clock_timestamp(). This query only
// picks candidates outside any lock; the real decision is made by ExpireHold
// with the row locked and the clock read after the lock. now() is STABLE, so
// the planner can use it in an index condition; clock_timestamp() is
// VOLATILE and would force a filter on every row. ORDER BY expires_at expires
// the oldest holds first.
const selectExpirableSQL = `SELECT id
  FROM payments
 WHERE captured + released < authorized
   AND expires_at < now()
 ORDER BY expires_at
 LIMIT $1`

// expireSQL releases the remaining hold of one payment back to the patient
// and returns the row as it is after the write. The guards are repeated in
// the WHERE clause (design fact 7):
//   - id = $1: the row this transaction locked.
//   - status IN ('authorized', 'captured', 'refunded'): the statuses that can
//     still hold money. Expired and voided rows released everything.
//   - captured + released + $2 = authorized: $2 is exactly the remaining
//     hold computed in Go from the locked row, so the release can neither
//     leave money on hold nor release more than is held (payments_hold_chk).
//   - expires_at < $3: $3 is clock_timestamp() read after the row lock, the
//     same value the Go check in ExpireHold used, so Go and SQL agree on
//     whether the hold is past its deadline.
//
// Status rule: an authorized payment (nothing captured, because the first
// capture moves the status to captured) becomes expired. A captured or
// refunded payment keeps its status: the money already moved to the
// pharmacy stays moved, and only released grows.
const expireSQL = `UPDATE payments
   SET status     = CASE WHEN status = 'authorized' THEN 'expired' ELSE status END,
       released   = released + $2,
       updated_at = $3::timestamptz
 WHERE id = $1
   AND status IN ('authorized', 'captured', 'refunded')
   AND captured + released + $2 = authorized
   AND expires_at < $3::timestamptz` + returningPayment

// Sweeper expires holds past expires_at and deletes old idempotency keys
// (rule S9 in spec/README.md). It is a background loop: Run calls ExpireOnce
// and idempotency.DeleteExpired on a fixed interval. The S9 liveness rule
// assumes this loop keeps running (see the fairness section of the spec).
//
// A Sweeper is safe for concurrent use. It holds no per-run state; every
// decision is made inside a database transaction.
type Sweeper struct {
	// pool is the connection pool used for every query and transaction.
	pool *pgxpool.Pool
	// batch is the most holds ExpireOnce looks at in one call. It bounds the
	// size of one sweep so a backlog cannot hold a lot of locks at once.
	batch int
	// logger receives the per-tick counts. NewSweeper replaces a nil logger
	// with slog.Default().
	logger *slog.Logger
	// beat is the liveness heartbeat of Run. Nil means no heartbeat.
	beat *health.Heartbeat
}

// WithHeartbeat makes Run beat h once per pass and returns s. S9 assumes the
// sweeper keeps running; the liveness probe that watches h restarts a sweeper
// stuck in a pass. Call it before Run.
func (s *Sweeper) WithHeartbeat(h *health.Heartbeat) *Sweeper {
	s.beat = h
	return s
}

// NewSweeper returns a Sweeper that expires at most batch holds per
// ExpireOnce call. A nil logger means slog.Default().
//
// batch is not checked here. ExpireOnce returns an error for a batch that is
// not positive, so a bad value shows up on the first sweep, not as a silent
// no-op.
func NewSweeper(pool *pgxpool.Pool, batch int, logger *slog.Logger) *Sweeper {
	if logger == nil {
		logger = slog.Default()
	}
	return &Sweeper{pool: pool, batch: batch, logger: logger}
}

// ExpireOnce expires up to batch holds and returns how many it expired.
//
// It first reads the ids of the expirable holds in one query, and closes that
// query before any hold is changed. Then it calls ExpireHold once per id, and
// each call is its own transaction. One bad row cannot block the rest: an
// error for one hold is collected, and the loop goes on to the next id. The
// returned error joins every per-hold error (nil when there were none).
//
// The loop stops early when ctx is done. It then returns the count so far and
// ctx.Err(), so the caller can tell a partial sweep from a finished one.
//
// Rule S9: a pending hold past expires_at is eventually expired. Repeated
// calls drain a backlog, because every call takes the oldest expirable holds
// first.
func (s *Sweeper) ExpireOnce(ctx context.Context) (int, error) {
	if s.batch <= 0 {
		return 0, fmt.Errorf("payments.Sweeper.ExpireOnce: batch must be positive, got %d", s.batch)
	}

	ids, err := s.findExpirable(ctx)
	if err != nil {
		return 0, err
	}

	expired := 0
	var errs []error
	for _, id := range ids {
		// Check the context between holds, so a shutdown does not wait for
		// the whole batch.
		if err := ctx.Err(); err != nil {
			return expired, err
		}

		ok, err := s.ExpireHold(ctx, id)
		if err != nil {
			// Keep going: this hold is retried on a later sweep, and the
			// other holds in this batch are independent of it.
			errs = append(errs, err)
			continue
		}
		if ok {
			expired++
		}
	}
	return expired, errors.Join(errs...)
}

// findExpirable returns the ids of up to batch payments that still have
// money on hold and are past expires_at, in any status. The query uses the
// database clock. The rows are read and closed before the function returns,
// so no connection is held while the caller expires the holds.
func (s *Sweeper) findExpirable(ctx context.Context) ([]PaymentID, error) {
	rows, err := s.pool.Query(ctx, selectExpirableSQL, s.batch)
	if err != nil {
		return nil, fmt.Errorf("payments.Sweeper.findExpirable: query: %w", err)
	}
	// Close on every path. Closing early also frees the connection before
	// ExpireHold takes one from the pool.
	defer rows.Close()

	var ids []PaymentID
	for rows.Next() {
		// The uuid is scanned into [16]byte, the same form the rest of the
		// package uses, so no uuid library is needed.
		var raw [16]byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("payments.Sweeper.findExpirable: scan: %w", err)
		}
		ids = append(ids, PaymentID(raw))
	}
	// Next returns false at the end and on error. Err tells them apart.
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("payments.Sweeper.findExpirable: rows: %w", err)
	}
	return ids, nil
}

// ExpireHold releases the remaining hold of one payment by id, once the
// payment is past expires_at (S9). It returns true when this call released
// money, and false, nil when the payment was not eligible: nothing is left on
// hold (it was captured in full, voided or already expired), or it is not
// past expires_at by the database clock read under the lock. An unknown id
// returns an error that wraps ErrPaymentNotFound.
//
// Exported so a test or an operator tool can target one row.
//
// It handles every status that can still hold money. An authorized payment
// becomes expired. A captured or refunded payment (a partial capture,
// possibly followed by a refund) keeps its status, and only the rest of its
// hold is released: released grows by authorized - captured - released.
//
// The whole decision runs in one transaction:
//
//  1. lockPayment reads the row with SELECT ... FOR UPDATE. Any capture or
//     other write to the same payment waits on this lock until we commit.
//  2. remaining = authorized - captured - released is the money still on
//     hold. When it is zero, return false. Nothing was written.
//  3. Read clock_timestamp() from Postgres, AFTER the lock was granted. If
//     the clock is not past expires_at, return false; the next sweep tries
//     again. now() would be wrong here: it is the transaction start, and the
//     lock wait in step 1 can be long, so a hold that expired during the
//     wait would look unexpired.
//  4. The UPDATE repeats the status, amount and expiry guards in its WHERE
//     clause with the same clock value (design fact 7) and returns the new
//     row. No row back means the row was not eligible, so return false.
//  5. The ledger gets two rows that net to zero (rule S3): the hold account
//     gives up remaining, and the patient account gets it back. txn_id is
//     "expire:" plus the payment id.
//  6. The expired event is queued with the full new state (design fact 9).
//  7. Commit. The function returns true only after the commit succeeds.
//
// Why one transaction per hold, and why FOR UPDATE (rule S9b): a capture also
// locks the row, then checks clock <= expires_at under that lock, with the
// clock read after its lock. The two writers are serialized by the row lock,
// so for the open part of the hold exactly one of them wins:
//   - If the capture commits first, the hold is smaller (or gone), and this
//     function releases only what is left (or returns false).
//   - If the expiry commits first, nothing is left on hold (and an authorized
//     payment is expired), so the capture is refused.
//
// Each side reads its clock after it holds the lock, so neither decides with
// a time from before a lock wait. A late capture never lands after
// expires_at.
func (s *Sweeper) ExpireHold(ctx context.Context, id PaymentID) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: begin: %w", err)
	}
	// Roll back on every path that does not commit. After a successful Commit
	// this returns ErrTxClosed, which is ignored. WithoutCancel means a
	// cancelled ctx cannot skip the rollback and leave the lock held.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	// Step 1: lock the row. Concurrent captures, voids and expiries of this
	// payment wait here until this transaction ends.
	p, err := lockPayment(ctx, tx, id)
	if err != nil {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: lock %s: %w", id, err)
	}

	// Step 2: the money still on hold, whatever the status. The CHECK
	// payments_hold_chk keeps captured + released <= authorized, so remaining
	// is never negative. Check it anyway: a negative value would flip the
	// signs of the ledger rows below. Zero means there is nothing to release
	// (fully captured, voided, or already expired).
	remaining := p.Authorized - p.Captured - p.Released
	if remaining < 0 {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: hold %s has negative remaining %d (payments_hold_chk)", id, remaining)
	}
	if remaining == 0 {
		return false, nil
	}

	// Step 3: read the Postgres clock now that the lock is held. The same
	// value goes to the UPDATE below, so the Go check and the SQL guard make
	// one decision (design fact 7).
	clock, err := readDBClock(ctx, tx)
	if err != nil {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: clock %s: %w", id, err)
	}
	// expires_at < clock, the same boundary as the SQL guard: a hold at its
	// exact expiry instant is still open (a capture is still allowed then).
	if !clock.After(p.ExpiresAt) {
		return false, nil
	}

	// Step 4: release the remaining hold and read the new row back. No row
	// back means a guard failed. Under the lock and with the checks above
	// that should not happen, so it is a safe "not eligible", not an error.
	np, err := scanPayment(tx.QueryRow(ctx, expireSQL, [16]byte(id), remaining, clock))
	if err != nil {
		if isNoRows(err) {
			return false, nil
		}
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: update %s: %w", id, err)
	}

	// Step 5: the ledger records the money moving back to the patient. The
	// two rows net to zero (S3). After this release nothing is on hold, so
	// step 2 stops a second expiry and the expire txn_id gets one group.
	txnID := expireTxnPrefix + id.String()
	entries := []Entry{
		{PaymentID: id, TxnID: txnID, Account: AccountHold, Amount: -remaining},
		{PaymentID: id, TxnID: txnID, Account: AccountPatient, Amount: remaining},
	}
	if err := AppendEntries(ctx, tx, entries); err != nil {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: ledger %s: %w", id, err)
	}

	// Step 6: queue the expired event in the same transaction (design fact
	// 3). It is built from the row the UPDATE returned, so it carries the
	// full state after the change: the status (expired, or the unchanged
	// captured/refunded) and the grown released amount (design fact 9).
	ev := newPaymentEvent("expire", txnID, resultFromPayment(np))
	if err := enqueuePaymentEvent(ctx, tx, TopicPaymentExpired, ev); err != nil {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: %w", err)
	}

	// Step 7: commit. The status change, the released amount, the ledger
	// rows and the event become visible together, or not at all (design
	// fact 1).
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: commit %s: %w", id, err)
	}
	return true, nil
}

// Run loops ExpireOnce and idempotency.DeleteExpired every interval until ctx
// is done. It runs one pass right away, then one pass on each tick.
//
// A failed pass is logged and the loop goes on. A sweeper that exits on a
// transient database error would stop S9 from making progress, so the next
// tick is the retry. Counts are logged only when they are above zero, so an
// idle loop does not write a log line on every tick.
//
// Run returns ctx.Err() when ctx is done. It returns an error without
// starting when interval is not positive, because time.NewTicker panics on a
// non-positive interval.
func (s *Sweeper) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("payments.Sweeper.Run: interval must be positive, got %s", interval)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		// Check before the pass so a context that is already done does not
		// start new work.
		if err := ctx.Err(); err != nil {
			return err
		}
		s.tick(ctx)
		// The pass ended: the loop is turning (see WithHeartbeat).
		s.beat.Beat()

		// Wait for the next tick or for shutdown. Either way the loop top
		// checks ctx again.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// tick runs one sweep pass: it expires holds, then deletes expired
// idempotency keys. Both steps use the Postgres clock. Errors are logged, not
// returned, because Run keeps looping. An error caused by a cancelled ctx is
// not logged, so a normal shutdown is quiet.
func (s *Sweeper) tick(ctx context.Context) {
	n, err := s.ExpireOnce(ctx)
	if err != nil && ctx.Err() == nil {
		s.logger.ErrorContext(ctx, "sweeper: expire holds failed", "error", err)
	}
	if n > 0 {
		s.logger.InfoContext(ctx, "sweeper: expired holds", "count", n)
	}

	// The shared key sweep reads the delete boundary from Postgres, so it
	// uses the same clock as the expires_at values the idempotency rows were
	// written with (design fact 7).
	deleted, err := idempotency.SweepOnce(ctx, s.pool)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "sweeper: delete expired idempotency keys failed", "error", err)
		}
		return
	}
	if deleted > 0 {
		s.logger.InfoContext(ctx, "sweeper: deleted idempotency keys", "count", deleted)
	}
}
