package remittance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/health"
)

// This file is the adjust job. It enforces S10b: a reversed claim ends with
// settled = 0. Money paid before the reversal stays in remit_lines (S2 forbids
// removing it), so the job appends one negative line that takes it back.
//
// Each claim is handled in its own transaction:
//
//  1. Lock the claim row with FOR UPDATE. A concurrent record on the same claim
//     waits here, and the lock also orders the adjust against the projection.
//  2. Read the settled total under the lock. If it is not positive, another
//     pass already adjusted the claim, so the transaction does nothing.
//  3. Insert one line of -settled with txn_id "adjust:<claim id>" (S2 holds: only
//     an insert).
//  4. Enqueue the remittance.settlement.adjusted event in the same transaction
//     (design fact 3, S5).
//  5. Commit.
//
// The job is idempotent. A second pass finds settled = 0 and writes nothing, so
// running it twice, or after a crash, never takes money back twice.

// candidatesSQL finds reversed claims that still have a positive settled total.
// The join and HAVING are the same test as the S10b liveness rule. LIMIT bounds
// one pass, so a large backlog is worked off over several passes. ORDER BY makes
// the choice of candidates deterministic (S10b liveness): without it Postgres may
// return any batch, and which claims come first would change from pass to pass.
const candidatesSQL = `SELECT c.claim_id
  FROM remit_claims c
  JOIN remit_lines l ON l.claim_id = c.claim_id
 WHERE c.status = 'reversed'
 GROUP BY c.claim_id
HAVING SUM(l.amount) > 0
 ORDER BY c.claim_id
 LIMIT $1`

// adjustTxnPrefix is the txn id prefix of an adjustment line. The full txn id is
// the prefix followed by the claim id, so a line can be traced to the job run that
// wrote it, and the prefix tells an adjustment from a client remit.
const adjustTxnPrefix = "adjust:"

// Adjuster runs the S10b adjust job. batch bounds how many candidate claims one
// AdjustOnce pass reads. It is always positive, after NewAdjuster.
type Adjuster struct {
	// pool is the connection pool each per-claim transaction begins on.
	pool *pgxpool.Pool
	// batch is the LIMIT of the candidate query.
	batch int
	// logger receives the warnings the job writes. It is never nil.
	logger *slog.Logger
	// beat is the liveness heartbeat of Run. Nil means no heartbeat.
	beat *health.Heartbeat
}

// WithHeartbeat makes Run beat h once per pass and returns a. S10b assumes the
// adjust job keeps running; the liveness probe that watches h restarts a job
// stuck in a pass. Call it before Run.
func (a *Adjuster) WithHeartbeat(h *health.Heartbeat) *Adjuster {
	a.beat = h
	return a
}

// NewAdjuster returns an Adjuster that works on pool and reads up to batch
// candidate claims per pass. A nil logger is replaced by slog.Default. A batch
// that is not positive is reported by AdjustOnce, not here, so a bad config is
// seen where the job runs.
func NewAdjuster(pool *pgxpool.Pool, batch int, logger *slog.Logger) *Adjuster {
	if logger == nil {
		logger = slog.Default()
	}
	return &Adjuster{pool: pool, batch: batch, logger: logger}
}

// AdjustOnce runs one pass of the job. It finds up to batch reversed claims with
// a positive settled total and adjusts each one in its own transaction. It returns
// the number of claims it adjusted in this pass.
//
// A claim that another writer changed between the find and the lock is skipped
// without an error, so the count can be less than the number of candidates.
//
// A per-claim error does not stop the pass (S10b liveness). One claim that keeps
// failing, for example because of a bad row or a lock timeout, must not block the
// claims behind it, so the pass logs nothing itself, goes on with the next claim,
// and returns every error joined with errors.Join at the end. The count is the
// number adjusted despite the errors. The failed claims stay candidates, so the
// next pass retries them. A cancelled context stops the pass at once, because
// every remaining claim would fail the same way.
func (a *Adjuster) AdjustOnce(ctx context.Context) (int, error) {
	if a.batch <= 0 {
		return 0, fmt.Errorf("remittance.Adjuster.AdjustOnce: batch must be positive, got %d", a.batch)
	}

	ids, err := a.candidates(ctx)
	if err != nil {
		return 0, err
	}

	adjusted := 0
	var errs []error
	for _, id := range ids {
		ok, err := a.adjustOne(ctx, id)
		if err != nil {
			errs = append(errs, fmt.Errorf("remittance.Adjuster.AdjustOnce: claim %s: %w", id, err))
			// Shutdown or a deadline: the rest would fail with the same error, so
			// stop instead of collecting one copy of it per claim.
			if ctx.Err() != nil {
				break
			}
			continue
		}
		if ok {
			adjusted++
		}
	}
	return adjusted, errors.Join(errs...)
}

// candidates runs candidatesSQL on the pool and returns the claim ids. The rows
// are read fully and closed before any adjust starts, so the pool connection is
// not held while the per-claim transactions run.
func (a *Adjuster) candidates(ctx context.Context) ([]ClaimID, error) {
	rows, err := a.pool.Query(ctx, candidatesSQL, a.batch)
	if err != nil {
		return nil, fmt.Errorf("remittance.Adjuster.candidates: query: %w", err)
	}
	defer rows.Close()

	var ids []ClaimID
	for rows.Next() {
		var raw [16]byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("remittance.Adjuster.candidates: scan: %w", err)
		}
		ids = append(ids, ClaimID(raw))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("remittance.Adjuster.candidates: iterate: %w", err)
	}
	return ids, nil
}

// adjustOne takes back the settled amount of one reversed claim. It returns true
// when it wrote the adjustment line and false when there was nothing to do: the
// claim is gone, no longer reversed, or already at zero. Those are normal races
// with other passes, so they are not errors.
func (a *Adjuster) adjustOne(ctx context.Context, id ClaimID) (bool, error) {
	tx, err := a.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("remittance.Adjuster.adjustOne: begin: %w", err)
	}
	// Rollback is deferred on every path. After a successful Commit it returns
	// ErrTxClosed, which is ignored, so the defer is always safe.
	defer func() { _ = tx.Rollback(ctx) }()

	// Lock the claim, then read the state the decision depends on. The status is
	// read under the lock, so a reversal that is still in flight cannot slip past.
	st, err := lockedStatus(ctx, tx, id)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	if st.status != StatusReversed {
		return false, nil
	}

	// Read the settled total under the lock. Only a positive total needs a line.
	var settled int64
	if err := tx.QueryRow(ctx, settledSQL, [16]byte(id)).Scan(&settled); err != nil {
		return false, fmt.Errorf("remittance.Adjuster.adjustOne: read settled: %w", err)
	}
	if settled <= 0 {
		return false, nil
	}

	// Insert the negative line. The total of the claim's lines becomes zero, so the
	// S10 trigger at commit sees 0 <= 0 <= billed and accepts it.
	txn := adjustTxnPrefix + id.String()
	if _, err := tx.Exec(ctx, insertLineSQL, [16]byte(id), txn, -settled); err != nil {
		return false, fmt.Errorf("remittance.Adjuster.adjustOne: insert adjustment: %w", err)
	}

	// The event carries the state after the change. Settled is zero by construction
	// of the line just written.
	ev := SettlementEvent{
		Op:             "adjust",
		IdempotencyKey: txn,
		ClaimID:        id.String(),
		Amount:         -settled,
		Billed:         st.billed,
		Settled:        0,
		Status:         StatusReversed,
	}
	if err := enqueueSettlementEvent(ctx, tx, TopicSettlementAdjusted, ev); err != nil {
		return false, fmt.Errorf("remittance.Adjuster.adjustOne: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("remittance.Adjuster.adjustOne: commit: %w", err)
	}
	return true, nil
}

// settledSQL reads the sum of the settlement lines of one claim. It is run inside
// the adjust transaction after the claim row is locked, so the sum is the total
// of every committed line.
const settledSQL = `SELECT COALESCE(SUM(amount), 0)::bigint
  FROM remit_lines
 WHERE claim_id = $1`

// claimState is the part of the claim the adjust job reads under the lock.
type claimState struct {
	// status is the claim status at the time of the lock.
	status Status
	// billed is the plan's share of the claim, kept for the event payload.
	billed int64
}

// lockedStatusSQL reads the status and billed amount of one claim with FOR UPDATE,
// so the caller holds the row lock until its transaction ends.
const lockedStatusSQL = `SELECT status, billed_minor
  FROM remit_claims
 WHERE claim_id = $1
   FOR UPDATE`

// lockedStatus locks the claim row for id in tx and returns its status and billed
// amount. It returns ErrNotFound when no row has the id. The lock is held until
// the transaction ends.
func lockedStatus(ctx context.Context, tx pgx.Tx, id ClaimID) (claimState, error) {
	var (
		status string
		out    claimState
	)
	err := tx.QueryRow(ctx, lockedStatusSQL, [16]byte(id)).Scan(&status, &out.billed)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return claimState{}, ErrNotFound
		}
		return claimState{}, fmt.Errorf("remittance.lockedStatus: %w", err)
	}
	out.status = Status(status)
	return out, nil
}

// Run calls AdjustOnce every interval until ctx is done, and returns ctx.Err() on
// shutdown. It is the liveness loop assumed by S10b (spec/README.md, fairness):
// if it stops, a reversed claim with money settled is never cleared. The first
// pass starts at once. An error in one pass is logged and the loop goes on, so a
// database blip does not stop the job. An interval that is not positive is an
// error, because a ticker cannot use it.
func (a *Adjuster) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("remittance.Adjuster.Run: interval must be positive, got %s", interval)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if n, err := a.AdjustOnce(ctx); err != nil && ctx.Err() == nil {
			a.logger.WarnContext(ctx, "remittance: adjust pass failed", "adjusted", n, "err", err)
		}
		// The pass ended: the loop is turning (see WithHeartbeat).
		a.beat.Beat()

		// Waiting in select lets shutdown interrupt the wait at once, instead of
		// after a full interval.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
