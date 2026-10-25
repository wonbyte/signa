package checkout

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wonbyte/signa/internal/health"
	claimsv1 "github.com/wonbyte/signa/internal/pb/claims/v1"
	paymentsv1 "github.com/wonbyte/signa/internal/pb/payments/v1"
)

// This file is the saga orchestrator. It moves one checkout forward or backward
// by one step per Advance call. The transition rules follow spec/Saga.tla:
//
//	Invoke(i)     -> callBill / callAuthorize / callCapture (forward, in order)
//	Exec(i)       -> the downstream service runs the call (not in this file)
//	Observe(i)    -> the reply is written to the step record (rec); after a
//	                 crash the same call is sent again and replays the reply
//	Complete      -> forward: every step done, state = done
//	Abort         -> a forward step refused, state = compensating
//	Timeout       -> a running saga past deadline_at, state = compensating
//	Compensate(i) -> undoCapture, undoAuthorize, undoBill (highest index first)
//	Finish        -> every step undone, state = compensated
//
// Design facts this file must keep (spec/README.md):
//
//   - Fact 1: a step and its record are written in one Postgres transaction.
//   - Fact 3: every state change writes its outbox event in that transaction.
//   - Fact 5: compensation writes a fence even when the step never ran. The
//     fence is written by pinning the step: the same idempotency key is sent
//     again, and the service either replays the first outcome or runs the
//     step now, so afterwards the service knows the outcome for ever.
//   - Fact 6: every step and every compensation is idempotent under the
//     saga id, because each call key is "<checkout id>:<step>".
//
// Rule S7 (the saga ends) relies on compensation never giving up: a transport
// error only sets a backoff, and the next pass tries again.

// Downstream idempotency key suffixes. The key of a call is the checkout id, a
// colon and one of these. Because the downstream services are idempotent per
// key (their rule S1), re-sending a key replays the first outcome, and the saga
// learns the outcome of a call it lost (Observe) by asking again.
const (
	keyBill      = "bill"
	keyAuthorize = "authorize"
	keyCapture   = "capture"
	keyReverse   = "reverse"
	keyVoid      = "void"
	keyRefund    = "refund"
)

// Refusal reasons from the payments service that matter to compensation. They
// are the stable codes of payments.Result.Reason (see internal/payments).
const (
	// reasonWrongStatus means the payment is not in a state the operation accepts.
	reasonWrongStatus = "wrong_status"

	// reasonInsufficientCapture means a refund would exceed what was captured.
	reasonInsufficientCapture = "insufficient_capture"

	// reasonNotFound means the claim or payment id is unknown.
	reasonNotFound = "not_found"
)

// Backoff for a call with an unknown outcome: 100ms * 2^attempts, capped at
// 10s. The cap keeps a recovering service from being hit with long waits, and
// compensation never stops, so the cap also bounds how long S7 takes.
const (
	backoffBase = 100 * time.Millisecond
	backoffMax  = 10 * time.Second
)

// authorizeGrace is added to the saga deadline to get the hold lifetime. A hold
// must outlive the saga, so a compensation that runs at the deadline can still
// void it. The sweeper releases it later if no compensation runs.
const authorizeGrace = time.Hour

// minHoldTTL is the shortest hold we ask for. A compensation that runs long
// after the deadline would otherwise ask for a non-positive ttl, which the
// payments service refuses. The hold is voided right after, so the value only
// has to be positive.
const minHoldTTL = time.Minute

// errUnexpectedReply means a service answered, but the answer does not fit the
// protocol: an ok reply without the id we need, or a refusal for which the
// saga has no rule. The attempt is retried with backoff and logged as an error.
var errUnexpectedReply = errors.New("checkout: unexpected reply from downstream service")

// Clients are the downstream gRPC clients. They are interfaces from the
// generated code, so tests substitute fakes (fakes_test.go).
type Clients struct {
	// Payments runs Authorize, Capture, Refund and Void on the copay hold.
	Payments paymentsv1.PaymentsServiceClient

	// Claims runs Bill and Reverse on the fill.
	Claims claimsv1.ClaimsServiceClient
}

// Runner drives checkout sagas. One Runner can serve many goroutines and many
// replicas: each saga is locked in Postgres while one step runs.
type Runner struct {
	// pool is the connection pool. Each step is one transaction on it.
	pool *pgxpool.Pool

	// clients are the downstream services.
	clients Clients

	// batch is the most sagas RunOnce advances in one pass.
	batch int

	// parallel is the most sagas RunOnce advances at the same time. Each one
	// holds a row lock and a pooled connection across a downstream call, so
	// this also bounds how many pool connections the runner uses.
	parallel int

	// callTimeout bounds every downstream call. A call that runs longer is
	// treated as an unknown outcome and retried, so no row lock is held
	// for longer than one callTimeout per call.
	callTimeout time.Duration

	// logger receives the retries and the unexpected replies.
	logger *slog.Logger

	// beat is the liveness heartbeat of Run. Nil means no heartbeat.
	beat *health.Heartbeat
}

// NewRunner returns a Runner. batch is the most sagas RunOnce advances in one
// pass; values below 1 become 1. callTimeout bounds each downstream call; zero
// or negative becomes 5s. A nil logger uses slog.Default.
func NewRunner(pool *pgxpool.Pool, clients Clients, batch int, callTimeout time.Duration, logger *slog.Logger) *Runner {
	if batch < 1 {
		batch = 1
	}
	if callTimeout <= 0 {
		callTimeout = 5 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Runner{pool: pool, clients: clients, batch: batch, parallel: defaultParallel, callTimeout: callTimeout, logger: logger}
}

// defaultParallel is the parallel value of a new Runner. Four keeps a slow
// downstream service from holding up the whole batch, and stays far below
// the default pgxpool size (the larger of 4 and the number of CPUs).
const defaultParallel = 4

// WithHeartbeat makes Run beat h once per pass and returns r, so it chains
// after NewRunner. S7 assumes the orchestrator keeps running; the liveness
// probe that watches h restarts a runner stuck in a pass. Call it before Run.
func (r *Runner) WithHeartbeat(h *health.Heartbeat) *Runner {
	r.beat = h
	return r
}

// WithParallel sets how many sagas one RunOnce pass advances at the same time
// and returns r, so it chains after NewRunner. Values below 1 become 1. Call it
// before Run starts; it is not safe to change while a pass runs.
func (r *Runner) WithParallel(n int) *Runner {
	if n < 1 {
		n = 1
	}
	r.parallel = n
	return r
}

// runnableSQL picks the sagas that have work. It is a plain read: the lock is
// taken later by Advance, so two runners that pick the same row are safe. The
// index checkouts_runnable_idx covers this query.
const runnableSQL = `SELECT id
  FROM checkouts
 WHERE state IN ('running', 'compensating')
   AND next_attempt_at <= now()
 ORDER BY next_attempt_at
 LIMIT $1`

// updateCheckoutSQL writes the mutable columns of one saga. next_attempt_at is
// now() plus the backoff, so a success sets it to now() (picked up at once) and
// an unknown outcome sets it in the future. The column CHECK constraints (done
// needs every step done, compensated needs every step undone, a compensating
// saga needs a failure reason) are enforced by the database as well.
const updateCheckoutSQL = `UPDATE checkouts
   SET state             = $2,
       bill_step         = $3,
       authorize_step    = $4,
       capture_step      = $5,
       claim_id          = $6::uuid,
       patient_pay_minor = $7,
       payment_id        = $8::uuid,
       failure_reason    = $9,
       attempts          = $10,
       next_attempt_at   = now() + $11::interval,
       updated_at        = now()
 WHERE id = $1`

// RunOnce advances up to batch sagas by one step each. It returns how many of
// them it locked, which is how many it actually moved. A saga locked by another
// runner is skipped and not counted. Errors from single sagas do not stop the
// pass; they are joined and returned after every saga was tried.
func (r *Runner) RunOnce(ctx context.Context) (int, error) {
	rows, err := r.pool.Query(ctx, runnableSQL, r.batch)
	if err != nil {
		return 0, fmt.Errorf("checkout.Runner.RunOnce: select runnable: %w", err)
	}
	var ids []CheckoutID
	for rows.Next() {
		var id [16]byte
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, fmt.Errorf("checkout.Runner.RunOnce: scan id: %w", err)
		}
		ids = append(ids, CheckoutID(id))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("checkout.Runner.RunOnce: rows: %w", err)
	}

	// Each saga has its own transaction, so one failing saga cannot roll back
	// another. Advance takes the row lock with SKIP LOCKED, so two runners that
	// share this batch never step the same saga twice at once.
	//
	// Up to r.parallel sagas run at once. Each advance holds a row lock and a
	// connection across one downstream call (up to callTimeout), so running
	// them one after another would let one slow service stall every saga in
	// the batch for batch * callTimeout. The semaphore is a buffered channel:
	// a send takes a slot and blocks while all slots are busy.
	var (
		mu      sync.Mutex
		touched int
		errs    []error
		wg      sync.WaitGroup
	)
	sem := make(chan struct{}, r.parallel)
	for _, id := range ids {
		sem <- struct{}{}
		wg.Add(1)
		go func(id CheckoutID) {
			defer wg.Done()
			defer func() { <-sem }()
			_, locked, err := r.advance(ctx, id)
			// Beat after each saga, not only after the pass. A pass over a
			// full batch while a downstream service is down takes about
			// batch / parallel * callTimeout, which can be longer than the
			// liveness limit; per-saga beats keep the heartbeat fresh every
			// callTimeout or so, so an outage elsewhere never looks like a
			// wedged runner and never restarts checkout.
			r.beat.Beat()
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, fmt.Errorf("checkout.Runner.RunOnce: %s: %w", id, err))
				return
			}
			if locked {
				touched++
			}
		}(id)
	}
	wg.Wait()
	return touched, errors.Join(errs...)
}

// AdvanceUntilBlocked calls Advance on one saga again and again, so a new
// checkout can run all its steps at once instead of one step per runner tick.
// It stops at the first of:
//
//   - a terminal state (done or compensated);
//   - an unknown outcome (attempts > 0): the backoff decides the next try, and
//     the runner makes it;
//   - no progress: the row did not change, which is what Advance returns when
//     another runner holds the lock;
//   - maxSteps calls (values below 1 become 1), a bound for safety;
//   - ctx ending.
//
// It returns the last checkout seen. Every call is a full Advance, so this is
// exactly as safe as the runner calling Advance maxSteps times in a row.
func (r *Runner) AdvanceUntilBlocked(ctx context.Context, id CheckoutID, maxSteps int) (*Checkout, error) {
	if maxSteps < 1 {
		maxSteps = 1
	}
	var last *Checkout
	for i := 0; i < maxSteps; i++ {
		if err := ctx.Err(); err != nil {
			return last, err
		}
		co, err := r.Advance(ctx, id)
		if err != nil {
			return last, err
		}
		if co.State == StateDone || co.State == StateCompensated || co.Attempts > 0 {
			return co, nil
		}
		// updated_at changes on every saved step, so an equal value means this
		// call did not get the lock and changed nothing.
		if last != nil && co.UpdatedAt.Equal(last.UpdatedAt) {
			return co, nil
		}
		last = co
	}
	return last, nil
}

// Advance drives one saga by one step and returns the checkout after the step.
// Tests and the HTTP layer use it to push a saga without the loop.
//
// Advance ignores next_attempt_at: only RunOnce filters on it, so a caller can
// always push a saga. If another runner holds the row, Advance does not wait
// and returns the current row unchanged. A downstream call with an unknown
// outcome is not an error for Advance: the attempt is recorded and the backoff
// is set, and the returned checkout shows it. It returns ErrNotFound for an
// unknown id.
func (r *Runner) Advance(ctx context.Context, id CheckoutID) (*Checkout, error) {
	co, _, err := r.advance(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("checkout.Runner.Advance: %w", err)
	}
	return co, nil
}

// Run calls RunOnce every interval until ctx is done. A RunOnce error is logged
// and the loop goes on, so one bad saga or a short database outage does not
// stop the orchestrator (liveness, see spec/README.md). Run returns ctx.Err()
// when ctx ends. interval must be positive.
func (r *Runner) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("checkout.Runner.Run: interval must be positive, got %s", interval)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := r.RunOnce(ctx); err != nil && ctx.Err() == nil {
			r.logger.Error("checkout run pass failed", "err", err)
		}
		// The pass ended: the loop is turning (see WithHeartbeat).
		r.beat.Beat()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// advance is one saga step in one transaction. It returns the checkout after
// the step, and whether this call got the row lock. The lock is what makes a
// step atomic: the call, its record, the state change and the outbox event are
// committed together or not at all (design fact 1).
//
// When another runner holds the row, SKIP LOCKED returns no row. The function
// then reads the row plainly, so the caller sees the current state.
func (r *Runner) advance(ctx context.Context, id CheckoutID) (*Checkout, bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("begin: %w", err)
	}
	// Rollback is deferred on every path. After a successful Commit it returns
	// ErrTxClosed, which is ignored, so the defer is always safe.
	defer func() { _ = tx.Rollback(ctx) }()

	// Lock the row for the rest of the transaction. The Postgres clock read in
	// the same statement is the time the decisions below use (design fact 7).
	var dbNow time.Time
	co, err := scanCheckout(tx.QueryRow(ctx, lockCheckoutSQL, [16]byte(id)), &dbNow)
	if errors.Is(err, pgx.ErrNoRows) {
		// Missing, or locked by another runner. Nothing was written, so end
		// the transaction and read plainly. ErrNotFound means it is missing.
		_ = tx.Rollback(ctx)
		co, err := selectCheckout(ctx, r.pool, id)
		return co, false, err
	}
	if err != nil {
		return nil, false, fmt.Errorf("lock %s: %w", id, err)
	}

	// Terminal sagas have no step left. Nothing is written for them.
	if co.State == StateDone || co.State == StateCompensated {
		return co, true, nil
	}

	prev := co.State
	stepErr := r.step(ctx, co, dbNow)
	if stepErr != nil {
		// The outcome is unknown or the reply was unusable. Keep everything the
		// step learned (pinned ids, step records), count the attempt, and back
		// off. The state does not change, so the next pass repeats the step with
		// the same key (Observe).
		co.Attempts++
		r.logger.Warn("checkout step will retry",
			"checkout", co.ID.String(), "state", string(co.State),
			"attempts", co.Attempts, "err", stepErr)
		if err := r.save(ctx, tx, co, prev, backoff(co.Attempts)); err != nil {
			return nil, false, err
		}
	} else {
		// The transition is decided. Attempts counts the unknown outcomes of
		// the CURRENT transition only, so it starts again at zero. That makes
		// "attempts > 0" mean "an earlier try of this very call may have
		// landed", which knownNotRun relies on, and it keeps the backoff of
		// one slow step from carrying over to the next.
		co.Attempts = 0
		if err := r.save(ctx, tx, co, prev, 0); err != nil {
			return nil, false, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit %s: %w", id, err)
	}
	return co, true, nil
}

// save writes the mutable columns of co and, when the state changed from prev,
// enqueues the state event in the same transaction (design fact 3, S5). wait is
// how long the runner pauses before the next attempt; 0 means "now".
func (r *Runner) save(ctx context.Context, tx pgx.Tx, co *Checkout, prev State, wait time.Duration) error {
	// RETURNING refreshes the two timestamps the database sets, so the checkout
	// returned by Advance matches the row (next_attempt_at is now() + wait).
	err := tx.QueryRow(ctx, updateCheckoutSQL+" RETURNING next_attempt_at, updated_at",
		[16]byte(co.ID),
		string(co.State),
		string(co.BillStep),
		string(co.AuthorizeStep),
		string(co.CaptureStep),
		co.ClaimID,
		co.PatientPay,
		co.PaymentID,
		co.FailureReason,
		co.Attempts,
		wait,
	).Scan(&co.NextAttemptAt, &co.UpdatedAt)
	if err != nil {
		return fmt.Errorf("save %s: %w", co.ID, err)
	}
	if co.State != prev {
		// The event carries the full state after the change. The publisher
		// sends it only if this transaction commits (S5).
		if err := enqueueEvent(ctx, tx, topicStatePrefix+string(co.State), co); err != nil {
			return fmt.Errorf("save %s: %w", co.ID, err)
		}
	}
	return nil
}

// step performs exactly one transition on co in memory. It returns nil when the
// transition is decided, including refusals, which are normal results. It
// returns an error when the outcome of a call is unknown or the reply was
// unusable; then co holds only what was learned before the error.
func (r *Runner) step(ctx context.Context, co *Checkout, dbNow time.Time) error {
	switch co.State {
	case StateRunning:
		// Timeout (Saga.tla). The deadline is read on the database clock under
		// the row lock, so the check and the transition cannot race. The steps
		// are not called after this: the compensation pins them.
		if dbNow.After(co.DeadlineAt) {
			co.State = StateCompensating
			setFailure(co, "timeout", "timeout")
			return nil
		}
		return r.forward(ctx, co, dbNow)
	case StateCompensating:
		return r.compensate(ctx, co, dbNow)
	default:
		return nil
	}
}

// forward runs the first step that is not done (bill, then authorize, then
// capture). Steps run strictly in order: Invoke(i) needs rec[j] = done for every
// j before i (Saga.tla Invoke).
func (r *Runner) forward(ctx context.Context, co *Checkout, dbNow time.Time) error {
	switch {
	case co.BillStep != StepDone:
		return r.forwardBill(ctx, co)
	case co.AuthorizeStep != StepDone:
		return r.forwardAuthorize(ctx, co, dbNow)
	case co.CaptureStep != StepDone:
		return r.forwardCapture(ctx, co)
	}
	// Complete (Saga.tla): every step is done.
	co.State = StateDone
	return nil
}

// forwardBill sends the bill step and records its reply.
//
// A rejected bill (for example outside_coverage) is Abort: the step is failed
// and the saga compensates. A rejected claim row can still exist, so the claim
// id is kept whenever the reply carries one; compensation then sends Reverse,
// which answers wrong_status for a rejected claim and changes nothing.
//
// An ok bill stores the claim and the copay. A zero copay has nothing to
// authorize or capture, so those two steps are done at once with no payment,
// and the saga completes.
func (r *Runner) forwardBill(ctx context.Context, co *Checkout) error {
	out, err := r.callBill(ctx, co)
	if err != nil {
		if knownNotRun(err, co.Attempts) {
			// The call is proven to have done nothing (see knownNotRun). Fail
			// the step and compensate (Abort), as for a business refusal. A
			// failed step is skipped by compensation, so "failed" must only
			// ever mean "known not to have run".
			co.BillStep = StepFailed
			setFailure(co, permanentReason("bill", err), "")
			co.State = StateCompensating
			return nil
		}
		return err
	}
	claim := out.GetClaim()
	if out.GetRejected() {
		co.BillStep = StepFailed
		setClaimID(co, claim)
		setFailure(co, out.GetReason(), "bill_rejected")
		co.State = StateCompensating
		return nil
	}
	if claim == nil {
		return fmt.Errorf("bill ok without a claim: %w", errUnexpectedReply)
	}

	co.BillStep = StepDone
	setClaimID(co, claim)
	pay := claim.GetPatientPayMinor()
	co.PatientPay = &pay

	if pay == 0 {
		// Nothing to charge. The two payment steps are done with no payment, so
		// the saga completes now (Complete). S8 holds: nothing is held anywhere.
		co.AuthorizeStep = StepDone
		co.CaptureStep = StepDone
		co.PaymentID = nil
		co.State = StateDone
	}
	return nil
}

// forwardAuthorize places the copay on hold. The hold lives until the deadline
// plus authorizeGrace, so a compensation that runs at the deadline can still
// void it. A refusal is Abort; an ok reply stores the payment id.
func (r *Runner) forwardAuthorize(ctx context.Context, co *Checkout, dbNow time.Time) error {
	if co.PatientPay == nil {
		return fmt.Errorf("authorize without a copay: %w", errUnexpectedReply)
	}
	out, err := r.callAuthorize(ctx, co, dbNow)
	if err != nil {
		if knownNotRun(err, co.Attempts) {
			co.AuthorizeStep = StepFailed
			setFailure(co, permanentReason("authorize", err), "")
			co.State = StateCompensating
			return nil
		}
		return err
	}
	if out.GetRejected() {
		co.AuthorizeStep = StepFailed
		setFailure(co, out.GetReason(), "authorize_rejected")
		co.State = StateCompensating
		return nil
	}
	pid := out.GetPayment().GetId()
	if pid == "" {
		return fmt.Errorf("authorize ok without a payment id: %w", errUnexpectedReply)
	}
	co.AuthorizeStep = StepDone
	co.PaymentID = &pid
	return nil
}

// forwardCapture moves the copay from the hold to the pharmacy. The last
// forward step: an ok reply completes the saga, and a refusal is Abort.
func (r *Runner) forwardCapture(ctx context.Context, co *Checkout) error {
	out, err := r.callCapture(ctx, co)
	if err != nil {
		if knownNotRun(err, co.Attempts) {
			co.CaptureStep = StepFailed
			setFailure(co, permanentReason("capture", err), "")
			co.State = StateCompensating
			return nil
		}
		return err
	}
	if out.GetRejected() {
		co.CaptureStep = StepFailed
		setFailure(co, out.GetReason(), "capture_rejected")
		co.State = StateCompensating
		return nil
	}
	co.CaptureStep = StepDone
	co.State = StateDone
	return nil
}

// compensate undoes one step per call, highest index first (Saga.tla Compensate:
// Compensate(i) needs every j above i to be undone). When the last step is undone
// the saga finishes (Finish). Each undo returns an error only for an unknown
// outcome, and then the step stays where it was, so the next pass retries it.
func (r *Runner) compensate(ctx context.Context, co *Checkout, dbNow time.Time) error {
	var err error
	switch {
	case co.CaptureStep != StepUndone:
		err = r.undoCapture(ctx, co)
	case co.AuthorizeStep != StepUndone:
		err = r.undoAuthorize(ctx, co, dbNow)
	case co.BillStep != StepUndone:
		err = r.undoBill(ctx, co)
	}
	if err != nil {
		return err
	}
	// Finish (Saga.tla): every step is undone at its service and in the record.
	if co.CaptureStep == StepUndone && co.AuthorizeStep == StepUndone && co.BillStep == StepUndone {
		co.State = StateCompensated
	}
	return nil
}

// undoCapture undoes the capture step.
//
// Cases, in the order they are checked:
//
//   - payment_id is NULL: the capture was never sent. The capture is sent only
//     after the authorize record is done, and that record sets payment_id in the
//     same transaction. So no capture request can be in flight. Undone, no call.
//   - capture_step is failed: the capture is known not to have run (a business
//     refusal, or an error that proves nothing ran, see knownNotRun). Undone,
//     no refund. This is the case of a hold that expired.
//   - capture_step is pending: we do not know whether the capture landed. This
//     is the FENCE of Saga.tla. It is implemented with the idempotency key
//     instead of a flag at the service: Capture is sent again with
//     "<id>:capture". Either the first request landed and this one replays its
//     reply, or it never landed and this one runs now. Either way the answer is
//     now known and stored under the key, so a late copy of the first request
//     can only replay it (NoLateExec). A refusal means nothing was captured.
//   - capture_step is done: a real undo. Refund the captured copay.
//
// A refund refused with wrong_status or insufficient_capture means nothing is
// captured, so the undo is complete. Any other refusal is a protocol error and
// is retried.
func (r *Runner) undoCapture(ctx context.Context, co *Checkout) error {
	if co.PaymentID == nil {
		co.CaptureStep = StepUndone
		return nil
	}
	if co.CaptureStep == StepFailed {
		co.CaptureStep = StepUndone
		return nil
	}
	if co.CaptureStep == StepPending {
		// FENCE (Saga.tla Compensate on a pending step). Pin the outcome.
		out, err := r.callCapture(ctx, co)
		if err != nil && !pinRefused(err) {
			return err
		}
		if err != nil || out.GetRejected() {
			// Nothing was captured, and the refusal is now stored under the key.
			co.CaptureStep = StepUndone
			return nil
		}
		// The capture is now known to be done. Record it before the refund, so
		// a failed refund still leaves the record true.
		co.CaptureStep = StepDone
	}

	// Real undo: give the captured copay back to the patient.
	out, err := r.callRefund(ctx, co)
	if err != nil {
		return err
	}
	if out.GetRejected() {
		switch out.GetReason() {
		case reasonWrongStatus, reasonInsufficientCapture:
			// Nothing is captured, so there is nothing to refund.
		default:
			return fmt.Errorf("refund refused with %q: %w", out.GetReason(), errUnexpectedReply)
		}
	}
	co.CaptureStep = StepUndone
	return nil
}

// undoAuthorize undoes the authorize step: the hold is voided.
//
// Cases:
//
//   - authorize_step is pending and payment_id is NULL: Authorize is sent only
//     after the bill record is done. If bill is not done, Authorize was never
//     sent, so the step is undone with no call. If bill is done, the request may
//     or may not have landed. The FENCE is the same as for capture: Authorize is
//     sent again with "<id>:authorize" and the amount and ttl of the copay. An
//     ok reply stores the payment id; a refusal means nothing was held.
//   - a payment id is known: Void it with "<id>:void". Void always succeeds on
//     an existing payment (payments Void, design fact 6), so the step is undone
//     after the call. A call that returns a refusal (not_found) holds nothing,
//     so it is undone too.
//   - no payment id and no pending call: nothing was held (refused, or zero
//     copay). Undone, no call.
//
// The hold lives until the deadline plus authorizeGrace, so the hold is still
// there for this void.
func (r *Runner) undoAuthorize(ctx context.Context, co *Checkout, dbNow time.Time) error {
	if co.AuthorizeStep == StepPending && co.PaymentID == nil {
		if co.BillStep != StepDone || co.PatientPay == nil {
			// Authorize was never sent: it is only sent after bill is done.
			co.AuthorizeStep = StepUndone
			return nil
		}
		// FENCE: pin the authorize outcome with its key.
		out, err := r.callAuthorize(ctx, co, dbNow)
		if err != nil && !pinRefused(err) {
			return err
		}
		if err != nil || out.GetRejected() {
			co.AuthorizeStep = StepUndone
			return nil
		}
		pid := out.GetPayment().GetId()
		if pid == "" {
			return fmt.Errorf("authorize ok without a payment id: %w", errUnexpectedReply)
		}
		co.AuthorizeStep = StepDone
		co.PaymentID = &pid
	}

	if co.PaymentID == nil {
		// Nothing was held: a refused authorize, or a zero copay.
		co.AuthorizeStep = StepUndone
		return nil
	}

	// Real undo: release the rest of the hold. A refusal here means the payment
	// holds nothing, so the undo is still complete.
	if _, err := r.callVoid(ctx, co); err != nil {
		return err
	}
	co.AuthorizeStep = StepUndone
	return nil
}

// undoBill undoes the bill step: the claim is reversed.
//
// Cases:
//
//   - bill_step is pending: the bill may have landed. This is the FENCE again:
//     Bill is sent with "<id>:bill". An ok reply gives the claim (bill done); a
//     refusal is a failed step. Both answers are now stored under the key. The
//     claim id is kept whenever the reply has one.
//   - a claim id is known (done, or failed with a claim row): Reverse it with
//     "<id>:reverse". ok means reversed. wrong_status means the claim is not paid
//     (already reversed or rejected), so it owes nothing (C3) and the undo is
//     complete. not_found is also complete.
//   - no claim id: no claim row exists (for example member_not_found). Undone,
//     no Reverse.
func (r *Runner) undoBill(ctx context.Context, co *Checkout) error {
	if co.BillStep == StepPending {
		// FENCE: pin the bill outcome with its key.
		out, err := r.callBill(ctx, co)
		if err != nil && !pinRefused(err) {
			return err
		}
		// A refused pin has no reply (out is nil); the nil getters are safe
		// and leave the claim id as it is.
		setClaimID(co, out.GetClaim())
		if err != nil || out.GetRejected() {
			co.BillStep = StepFailed
		} else {
			co.BillStep = StepDone
		}
	}

	if co.ClaimID != nil {
		out, err := r.callReverse(ctx, co)
		if err != nil {
			return err
		}
		if out.GetRejected() {
			switch out.GetReason() {
			case reasonWrongStatus, reasonNotFound:
				// Not paid, or no such claim: nothing is owed, so the undo is complete.
			default:
				return fmt.Errorf("reverse refused with %q: %w", out.GetReason(), errUnexpectedReply)
			}
		}
	}
	co.BillStep = StepUndone
	return nil
}

// setClaimID stores the claim id of a reply, when the reply carries a claim.
// A nil claim leaves the field as it is.
func setClaimID(co *Checkout, claim *claimsv1.Claim) {
	if claim == nil || claim.GetId() == "" {
		return
	}
	cid := claim.GetId()
	co.ClaimID = &cid
}

// refusal classifies a gRPC error by what it proves about the call.
type refusal int

const (
	// notRefused: the error proves nothing. The request may have landed
	// (Unavailable, DeadlineExceeded, Canceled, Internal, Unknown, a plain
	// error). The outcome is unknown and the call is re-sent with the same key
	// (Observe in Saga.tla).
	notRefused refusal = iota

	// refusedRequest: InvalidArgument or OutOfRange. The downstream services
	// validate the request before they claim the key or do any work, and the
	// saga sends the exact same request every time under one key. So this
	// answer is a property of the request itself: no copy of it, earlier or
	// later, can have landed.
	refusedRequest

	// refusedEnvironment: FailedPrecondition, PermissionDenied,
	// Unauthenticated, Unimplemented. These can come from the environment
	// (an auth layer, a mesh, a service in the middle of a rollout), not from
	// the request. This try did nothing, but an EARLIER try of the same call
	// may have landed before the environment changed.
	refusedEnvironment
)

// classify returns what err proves about the call that returned it.
func classify(err error) refusal {
	st, ok := status.FromError(err)
	if !ok {
		return notRefused
	}
	switch st.Code() {
	case codes.InvalidArgument, codes.OutOfRange:
		return refusedRequest
	case codes.FailedPrecondition, codes.PermissionDenied, codes.Unauthenticated, codes.Unimplemented:
		return refusedEnvironment
	}
	return notRefused
}

// knownNotRun reports whether a forward call that failed with err is proven to
// have done nothing at all, across every try made with its key. Only then may
// the step be marked failed: compensation skips a failed step without a fence,
// so a wrong "failed" would leave its effect in place and break S8.
//
// priorUnknown is the number of earlier tries of this same call that ended
// with an unknown outcome (the saga's attempts counter, which is reset each
// time a transition is decided).
//
//   - refusedRequest proves it in every case (see refusal).
//   - refusedEnvironment proves it only when no earlier try may have landed.
//     After an unknown outcome it proves nothing about that earlier try, so
//     the call stays pending and is retried. If the environment stays broken,
//     the deadline moves the saga to compensation, which pins the pending step
//     (fact 5) and so learns the real outcome.
//   - anything else is an unknown outcome.
//
// Without this rule a permanent code is a "failed" step even on a retry, and
// a capture that landed on the first try (reply lost) is skipped by
// compensation: the saga ends compensated with the copay still captured.
func knownNotRun(err error, priorUnknown int) bool {
	switch classify(err) {
	case refusedRequest:
		return true
	case refusedEnvironment:
		return priorUnknown == 0
	}
	return false
}

// pinRefused reports whether a pinned call (the fence in compensation) failed
// with an answer that proves the step never ran: refusedRequest. The pinned
// request is the exact request of the forward step, so if validation refuses
// it now, it refused every earlier copy too. The step is then undone with no
// further call, which keeps one bad request from stalling compensation forever
// (S7). Environment refusals prove nothing about earlier copies, so they stay
// unknown and are retried.
func pinRefused(err error) bool {
	return classify(err) == refusedRequest
}

// permanentReason builds the failure_reason for a forward call that failed
// with an error that proves it did nothing (knownNotRun):
// "<step>_error:<code>", for example "bill_error:InvalidArgument".
func permanentReason(step string, err error) string {
	return step + "_error:" + status.Code(err).String()
}

// setFailure records why the saga is compensating. An empty reason from the
// service is replaced with fallback, because the database requires a non-NULL
// failure_reason while the saga is compensating (checkouts_failure_chk).
func setFailure(co *Checkout, reason, fallback string) {
	if reason == "" {
		reason = fallback
	}
	co.FailureReason = &reason
}

// backoff returns the wait after the attempts-th unknown outcome:
// 100ms * 2^attempts, capped at 10s. The loop stops at the cap, so large
// attempt counts cannot overflow.
func backoff(attempts int) time.Duration {
	d := backoffBase
	for i := 0; i < attempts && d < backoffMax; i++ {
		d *= 2
	}
	if d > backoffMax {
		d = backoffMax
	}
	return d
}

// authorizeTTL is the hold lifetime requested from payments: the time until the
// deadline plus authorizeGrace. It is measured on the database clock. The value
// may differ between the first call and a pinned call, which is harmless: the
// payments service replays the first reply under the key (S1), and its request
// hash does not include the ttl.
func authorizeTTL(co *Checkout, dbNow time.Time) time.Duration {
	ttl := co.DeadlineAt.Add(authorizeGrace).Sub(dbNow)
	if ttl < minHoldTTL {
		ttl = minHoldTTL
	}
	return ttl
}

// stepKey is the deterministic idempotency key of one downstream call. The key
// is the checkout id, a colon and the step name. The same checkout always sends
// the same key for the same step, which is what makes a re-send an exact replay
// (S1 at the downstream service).
func stepKey(id CheckoutID, step string) string {
	return id.String() + ":" + step
}

// str returns the value of a nullable text column, or "" when it is NULL. The
// callers check the field before the call, so "" is never sent in practice.
func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// callBill sends Bill (B1) for the checkout's fill under "<id>:bill". The call
// has its own timeout. An error means the outcome is unknown. A refusal is a
// normal reply.
func (r *Runner) callBill(ctx context.Context, co *Checkout) (*claimsv1.Outcome, error) {
	cctx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	resp, err := r.clients.Claims.Bill(cctx, &claimsv1.BillRequest{
		IdempotencyKey:      stepKey(co.ID, keyBill),
		MemberId:            co.MemberID,
		Ndc:                 co.NDC,
		Quantity:            co.Quantity,
		ServiceDate:         dayOf(co.ServiceDate),
		IngredientCostMinor: co.IngredientCost,
	})
	if err != nil {
		return nil, fmt.Errorf("bill: %w", err)
	}
	if resp.GetOutcome() == nil {
		return nil, fmt.Errorf("bill: empty outcome: %w", errUnexpectedReply)
	}
	return resp.GetOutcome(), nil
}

// callReverse sends Reverse (B2) for the claim under "<id>:reverse".
func (r *Runner) callReverse(ctx context.Context, co *Checkout) (*claimsv1.Outcome, error) {
	cctx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	resp, err := r.clients.Claims.Reverse(cctx, &claimsv1.ReverseRequest{
		IdempotencyKey: stepKey(co.ID, keyReverse),
		ClaimId:        str(co.ClaimID),
	})
	if err != nil {
		return nil, fmt.Errorf("reverse: %w", err)
	}
	if resp.GetOutcome() == nil {
		return nil, fmt.Errorf("reverse: empty outcome: %w", errUnexpectedReply)
	}
	return resp.GetOutcome(), nil
}

// callAuthorize sends Authorize for the copay under "<id>:authorize". The
// amount is the copay from the bill step, and the ttl is authorizeTTL.
func (r *Runner) callAuthorize(ctx context.Context, co *Checkout, dbNow time.Time) (*paymentsv1.Outcome, error) {
	cctx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	ttl := authorizeTTL(co, dbNow)
	resp, err := r.clients.Payments.Authorize(cctx, &paymentsv1.AuthorizeRequest{
		IdempotencyKey: stepKey(co.ID, keyAuthorize),
		AmountMinor:    *co.PatientPay,
		TtlSeconds:     int64(ttl / time.Second),
	})
	if err != nil {
		return nil, fmt.Errorf("authorize: %w", err)
	}
	if resp.GetOutcome() == nil {
		return nil, fmt.Errorf("authorize: empty outcome: %w", errUnexpectedReply)
	}
	return resp.GetOutcome(), nil
}

// callCapture sends Capture for the copay under "<id>:capture".
func (r *Runner) callCapture(ctx context.Context, co *Checkout) (*paymentsv1.Outcome, error) {
	cctx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	resp, err := r.clients.Payments.Capture(cctx, &paymentsv1.CaptureRequest{
		IdempotencyKey: stepKey(co.ID, keyCapture),
		PaymentId:      str(co.PaymentID),
		AmountMinor:    derefInt64(co.PatientPay),
	})
	if err != nil {
		return nil, fmt.Errorf("capture: %w", err)
	}
	if resp.GetOutcome() == nil {
		return nil, fmt.Errorf("capture: empty outcome: %w", errUnexpectedReply)
	}
	return resp.GetOutcome(), nil
}

// callRefund sends Refund for the captured copay under "<id>:refund".
func (r *Runner) callRefund(ctx context.Context, co *Checkout) (*paymentsv1.Outcome, error) {
	cctx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	resp, err := r.clients.Payments.Refund(cctx, &paymentsv1.RefundRequest{
		IdempotencyKey: stepKey(co.ID, keyRefund),
		PaymentId:      str(co.PaymentID),
		AmountMinor:    derefInt64(co.PatientPay),
	})
	if err != nil {
		return nil, fmt.Errorf("refund: %w", err)
	}
	if resp.GetOutcome() == nil {
		return nil, fmt.Errorf("refund: empty outcome: %w", errUnexpectedReply)
	}
	return resp.GetOutcome(), nil
}

// callVoid sends Void for the payment under "<id>:void".
func (r *Runner) callVoid(ctx context.Context, co *Checkout) (*paymentsv1.Outcome, error) {
	cctx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	resp, err := r.clients.Payments.Void(cctx, &paymentsv1.VoidRequest{
		IdempotencyKey: stepKey(co.ID, keyVoid),
		PaymentId:      str(co.PaymentID),
	})
	if err != nil {
		return nil, fmt.Errorf("void: %w", err)
	}
	if resp.GetOutcome() == nil {
		return nil, fmt.Errorf("void: empty outcome: %w", errUnexpectedReply)
	}
	return resp.GetOutcome(), nil
}

// derefInt64 returns the value of a nullable bigint column, or 0 when it is
// NULL. The capture and refund calls run only after the copay is known.
func derefInt64(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}
