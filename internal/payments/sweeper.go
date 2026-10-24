package payments

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/idempotency"
)

// expireTxnPrefix is the fixed prefix of the ledger txn_id for an expiry.
// A system operation (not a client request) has no idempotency key, so its
// txn_id is this prefix followed by the payment id. The ledger groups rows
// by txn_id, so each payment's expiry is one group of rows.
const expireTxnPrefix = "expire:"

// selectExpirableSQL finds authorized holds past their deadline. The WHERE
// clause matches the partial index payments_expires_at_idx exactly
// (status = 'authorized'), so Postgres reads only the rows that can expire.
// ORDER BY expires_at expires the oldest holds first.
const selectExpirableSQL = `SELECT id
  FROM payments
 WHERE status = 'authorized'
   AND expires_at < now()
 ORDER BY expires_at
 LIMIT $1`

// expireSQL moves one hold to status expired and releases its money back to
// the patient. Three guards are repeated in the WHERE clause (design fact 7):
//   - id = $1: the row this transaction locked.
//   - status = 'authorized': a capture that committed first makes this match
//     zero rows.
//   - expires_at < now(): the Postgres clock, not the Go clock, decides
//     whether the hold is past its deadline.
//
// released = released + $2 moves the remaining hold (authorized - captured -
// released, as computed in Go) into the released column. Because the row is
// locked, that value cannot change before this statement runs.
const expireSQL = `UPDATE payments
   SET status = 'expired',
       released = released + $2,
       updated_at = now()
 WHERE id = $1
   AND status = 'authorized'
   AND expires_at < now()`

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

// findExpirable returns the ids of up to batch holds that are authorized and
// past expires_at. The query uses the database clock. The rows are read and
// closed before the function returns, so no connection is held while the
// caller expires the holds.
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

// ExpireHold expires one hold by id. It returns true when this call expired
// the hold, and false, nil when the row was not eligible: someone captured
// it first, it was already expired, or it is not past expires_at by the
// database clock. An unknown id returns an error that wraps ErrPaymentNotFound.
//
// Exported so a test or an operator tool can target one row.
//
// The whole decision runs in one transaction:
//
//  1. lockPayment reads the row with SELECT ... FOR UPDATE. Any capture or
//     other write to the same payment waits on this lock until we commit.
//  2. If the status is not authorized, return false. Nothing was written.
//  3. remaining = authorized - captured - released is the money still on hold.
//     For an authorized row captured is 0, but the formula is kept so the
//     code matches the Balances rule.
//  4. The UPDATE repeats the status and expires_at < now() guards in its WHERE
//     clause and reads RowsAffected. The clock check is in SQL, not in Go, so
//     the answer uses the database clock (design fact 7). If zero rows are
//     affected the hold was not past its deadline, so return false. Nothing
//     was written, and the deferred rollback discards the transaction.
//  5. The ledger gets two rows that net to zero (rule S3): the hold account
//     gives up remaining, and the patient account gets it back. When
//     remaining is zero there is nothing to move, so no ledger rows are
//     written. txn_id is "expire:" plus the payment id.
//  6. Commit. The function returns true only after the commit succeeds.
//
// Why one transaction per hold, and why FOR UPDATE (rule S9b): a capture also
// locks the row, then checks now() <= expires_at under that lock. The two
// writers are serialized by the row lock, so exactly one of them wins:
//   - If capture commits first, status is captured, and this function sees it
//     after the lock wait and returns false.
//   - If expiry commits first, status is expired, and the capture guard fails
//     (status is no longer authorized), so the capture is rejected.
//
// Neither a capture nor an expiry can happen to a hold that was already
// decided by the other. A late capture never lands after expires_at.
//
// The guard in step 4 is not a second chance for a race. Under the lock the
// status cannot change between step 2 and step 4. The guard exists so the
// clock decision is made by Postgres in the same statement that writes.
func (s *Sweeper) ExpireHold(ctx context.Context, id PaymentID) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: begin: %w", err)
	}
	// Roll back on every path that does not commit. After a successful Commit
	// this returns ErrTxClosed, which is ignored. WithoutCancel means a
	// cancelled ctx cannot skip the rollback and leave the lock held.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	// Step 1: lock the row. Concurrent captures and expiries of this payment
	// wait here until this transaction ends.
	p, err := lockPayment(ctx, tx, id)
	if err != nil {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: lock %s: %w", id, err)
	}

	// Step 2: only an authorized hold can expire. Captured, refunded and
	// expired rows are left alone.
	if p.Status != StatusAuthorized {
		return false, nil
	}

	// Step 3: the money still on hold. The S4 CHECK keeps captured + released
	// <= authorized, so remaining is never negative. Check it anyway: a
	// negative value would flip the signs of the ledger rows below.
	remaining := p.Authorized - p.Captured - p.Released
	if remaining < 0 {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: hold %s has negative remaining %d (payments_hold_chk)", id, remaining)
	}

	// Step 4: move the status and the released amount. The clock guard lives
	// in the WHERE clause, and we read RowsAffected instead of comparing
	// times in Go.
	//
	// RowsAffected can be zero here for one reason only. The row lock rules
	// out a capture committing between step 1 and this statement, so the
	// status guard cannot fail in practice. The clock guard can fail: a hold
	// not yet past expires_at by the database clock stays authorized, and
	// this returns false, nil. The next sweep tries again.
	tag, err := tx.Exec(ctx, expireSQL, [16]byte(id), remaining)
	if err != nil {
		return false, fmt.Errorf("payments.Sweeper.ExpireHold: update %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}

	// Step 5: the ledger records the money moving back to the patient. The
	// two rows net to zero (S3). Step 2 guarantees this runs at most once per
	// payment, so the expire txn_id never gets a second group.
	if remaining != 0 {
		txnID := expireTxnPrefix + id.String()
		entries := []Entry{
			{PaymentID: id, TxnID: txnID, Account: AccountHold, Amount: -remaining},
			{PaymentID: id, TxnID: txnID, Account: AccountPatient, Amount: remaining},
		}
		if err := AppendEntries(ctx, tx, entries); err != nil {
			return false, fmt.Errorf("payments.Sweeper.ExpireHold: ledger %s: %w", id, err)
		}
	}

	// Step 6: queue the expired event in the same transaction (design fact
	// 3). Released is the whole remaining hold because step 2 only lets an
	// authorized hold through, and a hold is expired once.
	err = enqueuePaymentEvent(ctx, tx, TopicPaymentExpired, PaymentEvent{
		Op:             "expire",
		IdempotencyKey: expireTxnPrefix + id.String(),
		PaymentID:      id.String(),
		Status:         StatusExpired,
		Authorized:     p.Authorized,
		Captured:       p.Captured,
		Refunded:       p.Refunded,
		Released:       p.Released + remaining,
	})
	if err != nil {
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

// sweepDBNow returns the current time from the Postgres clock, read with
// SELECT now(). Rule S9 and design fact 7 require the sweeper's time to come
// from the database, so it agrees with the expires_at values that Postgres
// wrote. db may be a pool or a transaction.
func sweepDBNow(ctx context.Context, db DBTX) (time.Time, error) {
	var now time.Time
	if err := db.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("payments.sweepDBNow: %w", err)
	}
	return now, nil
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

	// The delete boundary is read from Postgres, so it uses the same clock
	// as the expires_at values the idempotency rows were written with
	// (design fact 7).
	now, err := sweepDBNow(ctx, s.pool)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "sweeper: read database clock failed", "error", err)
		}
		return
	}
	deleted, err := idempotency.DeleteExpired(ctx, s.pool, now)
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
