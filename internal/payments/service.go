package payments

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/idempotency"
	"github.com/wonbyte/signa/internal/outbox"
)

// This file implements the three client operations of the payments service:
// Authorize, Capture and Refund. Each one runs as a single Postgres
// transaction that does the following, in order:
//
//  1. Claims the client idempotency key (rule S1, design fact 1).
//  2. If the key already finished, replays the stored Result and does no work.
//  3. Otherwise locks the payment row, checks the business guards in Go to
//     pick a rejection reason, and writes the amounts and ledger rows.
//  4. Stores the Result under the key, so a retry gets the same answer, also
//     when the answer is a rejection (design fact 2).
//  5. Commits. The ledger rows, the amounts and the stored reply commit or roll
//     back together.
//
// The business guards (rule S4 for amounts, rule S9b for expiry) are checked
// twice on purpose. The Go check picks a precise rejection reason. The same
// guard is repeated in the WHERE clause of the UPDATE, where it is decided by
// the database clock under the row lock (design fact 7). The two checks agree
// because they run in one transaction with the row locked, so the UPDATE's
// RowsAffected of zero is a safety net, not an expected path.

// Reason strings for a rejected Result. They are part of the client-visible
// reply, so they must not change once clients depend on them.
const (
	// reasonInsufficientAuthorization means a capture would take captured
	// above authorized (S4).
	reasonInsufficientAuthorization = "insufficient_authorization"

	// reasonHoldExpired means the hold passed expires_at before the capture
	// ran (S9b).
	reasonHoldExpired = "hold_expired"

	// reasonInsufficientCapture means a refund would take refunded above
	// captured (S4).
	reasonInsufficientCapture = "insufficient_capture"

	// reasonWrongStatus means the payment is not in a status that allows
	// this operation.
	reasonWrongStatus = "wrong_status"

	// reasonNotFound means no payment has the id passed to the operation.
	reasonNotFound = "not_found"
)

// ErrInvalidAmount is returned when an operation gets an amount that is not
// positive. It is a Go error, not a rejection, because the request itself is
// malformed. Nothing is claimed or written for it.
var ErrInvalidAmount = errors.New("payments: amount must be positive")

// Result is what every operation returns and what is stored for replay (S1).
//
// When Rejected is false, the amounts are the state of the payment after the
// operation. When Rejected is true, Reason says why the operation was refused
// and the amounts are the state of the payment at the time of the refusal.
// Reason is empty when Rejected is false.
//
// Result is stored as JSON under the idempotency key. Every field must
// round-trip through encoding/json, so a replay returns the same value.
type Result struct {
	// PaymentID is the payment the operation acted on. For Authorize it is
	// the id of the new payment.
	PaymentID PaymentID
	// Status is the payment status after the operation. It is empty when the
	// payment was not found.
	Status Status
	// Authorized is the total amount placed on hold, in minor units.
	Authorized int64
	// Captured is the total amount moved from hold to pharmacy, in minor units.
	Captured int64
	// Refunded is the total amount moved from pharmacy back to the patient,
	// in minor units.
	Refunded int64
	// Rejected is true when a business rule refused the operation. A rejected
	// operation writes no ledger rows and changes no amounts.
	Rejected bool
	// Reason names the rule that refused the operation. It is one of the
	// reason* constants and is empty when Rejected is false.
	Reason string
}

// Service runs the payment operations against one pgxpool.Pool.
//
// keyTTL is how long a finished idempotency key is kept. A retry after the
// key expires is treated as a new request.
type Service struct {
	// pool is the connection pool that every operation begins a transaction on.
	pool *pgxpool.Pool
	// keyTTL is passed to idempotency.Claim. It must be positive.
	keyTTL time.Duration
}

// NewService returns a Service that runs its operations on pool and keeps
// finished idempotency keys for keyTTL. The pool is not closed by the
// Service; the caller owns it.
func NewService(pool *pgxpool.Pool, keyTTL time.Duration) *Service {
	return &Service{pool: pool, keyTTL: keyTTL}
}

// insertPaymentSQL creates the payment row for a new authorization. The
// expiry is computed with now() from Postgres, not the Go clock, so the
// expiry and the later capture check agree on time (design fact 7). The
// ttl is a time.Duration that pgx encodes as an interval; the ::interval cast
// makes the parameter type explicit.
const insertPaymentSQL = `INSERT INTO payments (id, status, authorized, expires_at)
VALUES ($1, 'authorized', $2, now() + $3::interval)`

// captureSQL is the write for a capture. Its WHERE clause repeats the Go
// guards: the status, the amount limit and the expiry. now() is the Postgres
// clock of this transaction, the same clock the expiry check used when the
// row was locked. A row that fails any condition is not updated, so
// RowsAffected is zero.
//
// captured_at uses COALESCE so the first capture sets it and later captures
// keep it. Constraint payments_capture_in_time_chk (S9b) holds because
// now() <= expires_at is part of this same WHERE clause.
const captureSQL = `UPDATE payments
   SET captured    = captured + $2,
       status      = 'captured',
       captured_at = COALESCE(captured_at, now()),
       updated_at  = now()
 WHERE id = $1
   AND status IN ('authorized', 'captured')
   AND captured + released + $2 <= authorized
   AND now() <= expires_at`

// refundSQL is the write for a refund. Its WHERE clause repeats the Go
// guards: the status and the refund limit (S4). A refund has no expiry
// check because money that was captured is no longer on hold.
const refundSQL = `UPDATE payments
   SET refunded   = refunded + $2,
       status     = 'refunded',
       updated_at = now()
 WHERE id = $1
   AND status IN ('captured', 'refunded')
   AND refunded + $2 <= captured`

// voidSQL releases whatever is still on hold. The released amount is
// computed in SQL from the locked row, so the Go value and the SQL value
// cannot drift. The status becomes voided only when nothing was ever
// captured; a captured payment keeps its status and just loses the rest of
// its hold. The WHERE clause excludes expired and voided rows, which have
// no hold left by construction; Void treats them as a no-op success.
const voidSQL = `UPDATE payments
   SET released   = authorized - captured,
       status     = CASE WHEN captured = 0 THEN 'voided' ELSE status END,
       updated_at = now()
 WHERE id = $1
   AND status IN ('authorized', 'captured', 'refunded')
   AND authorized - captured - released > 0`

// selectNowSQL reads the Postgres clock for the current transaction. now()
// returns the transaction start time, so every now() in this transaction,
// including the ones inside captureSQL, returns the same value.
const selectNowSQL = `SELECT now()`

// Authorize creates a new payment with amount on hold for ttl. idemKey is the
// client idempotency key.
//
// The new payment has status authorized, expires_at = now() + ttl, and two
// ledger rows: the patient pays amount and the hold receives it. A retry with
// the same key returns the same Result, including the same PaymentID, and
// creates no second payment (S1).
//
// The request hash covers the operation name and the amount. It does not
// cover ttl, so a retry with the same key and a different ttl replays the
// first Result.
//
// It returns ErrInvalidAmount when amount is not positive. It returns a Go
// error for a non-positive ttl and for infrastructure failures. It never
// returns a rejection as an error: Authorize has no business rejections.
func (s *Service) Authorize(ctx context.Context, idemKey string, amount int64, ttl time.Duration) (Result, error) {
	// Bad input is refused before the transaction starts, so no key is
	// claimed and nothing is stored for a malformed request.
	if amount <= 0 {
		return Result{}, ErrInvalidAmount
	}
	if ttl <= 0 {
		return Result{}, fmt.Errorf("payments.Service.Authorize: ttl must be positive, got %s", ttl)
	}

	// Authorize has no payment id yet, so the hash covers the operation name
	// and the amount only. The nil id part still gets its length prefix from
	// HashRequest, so it cannot be confused with another request.
	hash := requestHash("authorize", nil, amount)

	return s.runOperation(ctx, "authorize", idemKey, hash, func(tx pgx.Tx) (Result, error) {
		// A new random id is created inside the transaction. A retry that
		// replays the stored Result never reaches this point, so it never
		// makes a second id.
		id, err := NewPaymentID()
		if err != nil {
			return Result{}, fmt.Errorf("payments.Service.Authorize: new id: %w", err)
		}

		// Create the payment row. Status and expiry are set here, and the
		// amounts start at the authorized amount with nothing captured or
		// refunded.
		if _, err := tx.Exec(ctx, insertPaymentSQL, [16]byte(id), amount, ttl); err != nil {
			return Result{}, fmt.Errorf("payments.Service.Authorize: insert payment: %w", err)
		}

		// Write the two ledger rows that move the amount from the patient to
		// the hold. TxnID is the idempotency key, so a retry cannot write a
		// second transaction. The deferred S3 trigger checks that the rows
		// net to zero at commit.
		err = AppendEntries(ctx, tx, []Entry{
			{PaymentID: id, TxnID: idemKey, Account: AccountPatient, Amount: -amount},
			{PaymentID: id, TxnID: idemKey, Account: AccountHold, Amount: amount},
		})
		if err != nil {
			return Result{}, fmt.Errorf("payments.Service.Authorize: ledger: %w", err)
		}

		return Result{
			PaymentID:  id,
			Status:     StatusAuthorized,
			Authorized: amount,
		}, nil
	})
}

// Capture moves amount from hold to pharmacy for payment id. Guard (S4, S9b):
// status is authorized or captured, captured + amount <= authorized, and now()
// is at or before expires_at.
//
// A business refusal returns a Result with Rejected set and a Reason, and a nil
// error. The refusal is stored under idemKey, so a retry gets the same refusal
// and does not check the state again (design fact 2). An unknown id is
// refused with reason not_found.
//
// It returns ErrInvalidAmount when amount is not positive, and a Go error for
// infrastructure failures or a key reused with a different request
// (idempotency.ErrRequestMismatch).
func (s *Service) Capture(ctx context.Context, idemKey string, id PaymentID, amount int64) (Result, error) {
	if amount <= 0 {
		return Result{}, ErrInvalidAmount
	}

	hash := requestHash("capture", id[:], amount)

	return s.runOperation(ctx, "capture", idemKey, hash, func(tx pgx.Tx) (Result, error) {
		// Lock the payment row. Other writers to this payment wait here until
		// this transaction ends, so the guards below see the amounts the last
		// committed writer left (design fact 7).
		p, err := lockPayment(ctx, tx, id)
		if err != nil {
			if errors.Is(err, ErrPaymentNotFound) {
				// Nothing is locked and nothing is written. The refusal is
				// still stored under the key, so a retry gets the same answer.
				return rejectedResult(id, nil, reasonNotFound), nil
			}
			return Result{}, fmt.Errorf("payments.Service.Capture: lock: %w", err)
		}

		// Read the Postgres clock. The Go check and the UPDATE below both use
		// this transaction's now(), so they make the same decision about
		// expiry.
		now, err := readDBClock(ctx, tx)
		if err != nil {
			return Result{}, fmt.Errorf("payments.Service.Capture: clock: %w", err)
		}

		// Pick the reason for a refusal. The order matters: the status is
		// checked first, because an expired or refunded payment has no hold
		// left to ask about.
		if reason := captureReason(p, now, amount); reason != "" {
			return rejectedResult(id, p, reason), nil
		}

		// Apply the capture. The WHERE clause repeats the guards, so the
		// database enforces them even if the Go check were wrong.
		tag, err := tx.Exec(ctx, captureSQL, [16]byte(id), amount)
		if err != nil {
			return Result{}, fmt.Errorf("payments.Service.Capture: update: %w", err)
		}
		if tag.RowsAffected() == 0 {
			// The Go check passed but the UPDATE matched no row. Both checks
			// use this transaction's now() on a locked row, so this should not
			// happen. If it does, the hold is no longer usable, so the safe
			// answer is a refusal and no amounts change.
			return rejectedResult(id, p, reasonHoldExpired), nil
		}

		// Write the ledger rows that move the amount from the hold to the
		// pharmacy. The rows share the idempotency key as their txn id.
		err = AppendEntries(ctx, tx, []Entry{
			{PaymentID: id, TxnID: idemKey, Account: AccountHold, Amount: -amount},
			{PaymentID: id, TxnID: idemKey, Account: AccountPharmacy, Amount: amount},
		})
		if err != nil {
			return Result{}, fmt.Errorf("payments.Service.Capture: ledger: %w", err)
		}

		// The row is locked and was just updated, so p plus the change is the
		// exact new state. The Result is built from it, not read again.
		return Result{
			PaymentID:  id,
			Status:     StatusCaptured,
			Authorized: p.Authorized,
			Captured:   p.Captured + amount,
			Refunded:   p.Refunded,
		}, nil
	})
}

// Refund moves amount from pharmacy back to the patient for payment id. Guard
// (S4): status is captured or refunded, and refunded + amount <= captured.
//
// A business refusal returns a Result with Rejected set and a Reason, and a nil
// error. The refusal is stored under idemKey, like the rejections of Capture.
// An unknown id is refused with reason not_found.
//
// It returns ErrInvalidAmount when amount is not positive, and a Go error for
// infrastructure failures or a key reused with a different request.
func (s *Service) Refund(ctx context.Context, idemKey string, id PaymentID, amount int64) (Result, error) {
	if amount <= 0 {
		return Result{}, ErrInvalidAmount
	}

	hash := requestHash("refund", id[:], amount)

	return s.runOperation(ctx, "refund", idemKey, hash, func(tx pgx.Tx) (Result, error) {
		// Lock the payment row, as Capture does, so the refund guard sees the
		// captured and refunded amounts that the last committed writer left.
		p, err := lockPayment(ctx, tx, id)
		if err != nil {
			if errors.Is(err, ErrPaymentNotFound) {
				return rejectedResult(id, nil, reasonNotFound), nil
			}
			return Result{}, fmt.Errorf("payments.Service.Refund: lock: %w", err)
		}

		// Pick the reason for a refusal. The status is checked first: a
		// payment that was never captured has nothing to refund, which is a
		// different problem from refunding more than was captured.
		if reason := refundReason(p, amount); reason != "" {
			return rejectedResult(id, p, reason), nil
		}

		// Apply the refund. The WHERE clause repeats the guards (S4).
		tag, err := tx.Exec(ctx, refundSQL, [16]byte(id), amount)
		if err != nil {
			return Result{}, fmt.Errorf("payments.Service.Refund: update: %w", err)
		}
		if tag.RowsAffected() == 0 {
			// The locked row passed the Go check but the UPDATE matched nothing.
			// As in Capture, this should not happen. The safe answer is a
			// refusal with no change. Refund has no hold to expire, so the
			// closest reason is the captured limit.
			return rejectedResult(id, p, reasonInsufficientCapture), nil
		}

		// Write the ledger rows that move the amount from the pharmacy back to
		// the patient.
		err = AppendEntries(ctx, tx, []Entry{
			{PaymentID: id, TxnID: idemKey, Account: AccountPharmacy, Amount: -amount},
			{PaymentID: id, TxnID: idemKey, Account: AccountPatient, Amount: amount},
		})
		if err != nil {
			return Result{}, fmt.Errorf("payments.Service.Refund: ledger: %w", err)
		}

		return Result{
			PaymentID:  id,
			Status:     StatusRefunded,
			Authorized: p.Authorized,
			Captured:   p.Captured,
			Refunded:   p.Refunded + amount,
		}, nil
	})
}

// runOperation is the transaction shell shared by the three operations. It claims
// the key, replays a finished key, runs work on a new key, stores the Result
// and commits. Every path rolls the transaction back unless it commits.
//
// work receives the open transaction. It must do all its writes through tx,
// and it returns the Result to store. A returned Go error rolls back the
// whole transaction, so the claim is undone too and a later retry can run the
// work again. A returned rejection is a normal Result and is committed.
//
// hash is the request hash that Claim compares with the stored one. A key
// reused for a different request gives idempotency.ErrRequestMismatch.
// Void releases whatever is still on hold, right now. It is the client-side
// twin of the sweeper's expiry and exists for the checkout saga: when a
// later step fails, the saga voids the hold instead of leaving money locked
// until expires_at (S8 compensation).
//
// Void never rejects an existing payment. When nothing is left on hold (the
// hold was captured in full, already voided, or expired) it changes nothing
// and returns the current state with Status unchanged. That makes it safe
// to call as a compensation without first asking what state the payment is
// in: the saga spec relies on compensations being idempotent (design fact 6).
func (s *Service) Void(ctx context.Context, idemKey string, id PaymentID) (Result, error) {
	hash := requestHash("void", id[:], 0)

	return s.runOperation(ctx, "void", idemKey, hash, func(tx pgx.Tx) (Result, error) {
		p, err := lockPayment(ctx, tx, id)
		if err != nil {
			if errors.Is(err, ErrPaymentNotFound) {
				return rejectedResult(id, nil, reasonNotFound), nil
			}
			return Result{}, fmt.Errorf("payments.Service.Void: lock: %w", err)
		}

		remaining := p.Authorized - p.Captured - p.Released
		if remaining <= 0 {
			// Nothing on hold. Success with no change, so a retry or a
			// compensation of an already-settled payment is harmless.
			return Result{
				PaymentID:  id,
				Status:     p.Status,
				Authorized: p.Authorized,
				Captured:   p.Captured,
				Refunded:   p.Refunded,
			}, nil
		}

		tag, err := tx.Exec(ctx, voidSQL, [16]byte(id))
		if err != nil {
			return Result{}, fmt.Errorf("payments.Service.Void: update: %w", err)
		}
		if tag.RowsAffected() == 0 {
			// The row is locked and remaining > 0, so only a status outside the
			// WHERE list can get here, which the remaining check rules out.
			// Refuse rather than guess.
			return rejectedResult(id, p, reasonWrongStatus), nil
		}

		// The hold goes back to the patient. Same rows as the sweeper writes.
		err = AppendEntries(ctx, tx, []Entry{
			{PaymentID: id, TxnID: idemKey, Account: AccountHold, Amount: -remaining},
			{PaymentID: id, TxnID: idemKey, Account: AccountPatient, Amount: remaining},
		})
		if err != nil {
			return Result{}, fmt.Errorf("payments.Service.Void: ledger: %w", err)
		}

		status := p.Status
		if p.Captured == 0 {
			status = StatusVoided
		}
		return Result{
			PaymentID:  id,
			Status:     status,
			Authorized: p.Authorized,
			Captured:   p.Captured,
			Refunded:   p.Refunded,
		}, nil
	})
}

// Topics of the events the payments service publishes. The subject is
// payments.payment.<op>. Consumers subscribe to payments.payment.> for all.
const (
	TopicPaymentAuthorized = "payments.payment.authorized"
	TopicPaymentCaptured   = "payments.payment.captured"
	TopicPaymentRefunded   = "payments.payment.refunded"
	TopicPaymentVoided     = "payments.payment.voided"
	TopicPaymentExpired    = "payments.payment.expired"
)

// PaymentEvent is the JSON payload of every payments.payment.* event. It
// carries the full state after the change, not a delta, so a consumer that
// sees events out of order or twice can still converge on the latest state
// (see spec/README.md, design fact 9).
type PaymentEvent struct {
	// Op is "authorize", "capture", "refund" or "expire".
	Op string `json:"op"`
	// IdempotencyKey is the client key for client ops, or the system txn id
	// ("expire:<payment id>") for the sweeper. It equals the ledger txn_id.
	IdempotencyKey string `json:"idempotency_key"`
	PaymentID      string `json:"payment_id"`
	Status         Status `json:"status"`
	Authorized     int64  `json:"authorized"`
	Captured       int64  `json:"captured"`
	Refunded       int64  `json:"refunded"`
	Released       int64  `json:"released"`
}

// enqueuePaymentEvent writes one outbox row for a state change, inside the
// same transaction as the change (design fact 3, S5). If the transaction
// rolls back, the event goes with it. The publisher sends it later (S6).
func enqueuePaymentEvent(ctx context.Context, tx pgx.Tx, topic string, ev PaymentEvent) error {
	body, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("payments: encode event: %w", err)
	}
	_, err = outbox.Enqueue(ctx, tx, outbox.Event{
		Topic:       topic,
		AggregateID: ev.PaymentID,
		Payload:     body,
	})
	if err != nil {
		return fmt.Errorf("payments: enqueue event: %w", err)
	}
	return nil
}

func (s *Service) runOperation(ctx context.Context, op string, idemKey string, hash []byte, work func(tx pgx.Tx) (Result, error)) (Result, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("payments.Service: begin: %w", err)
	}
	// Rollback is deferred on every path. After a successful Commit it
	// returns ErrTxClosed, which is ignored, so the defer is always safe.
	defer func() { _ = tx.Rollback(ctx) }()

	// Claim the key first (S1). The claim is in the same transaction as the
	// work, so if the work fails and rolls back, the claim goes too.
	outcome, err := idempotency.Claim(ctx, tx, idemKey, hash, s.keyTTL)
	if err != nil {
		return Result{}, fmt.Errorf("payments.Service: claim: %w", err)
	}
	if outcome != nil {
		// The key already finished. Return the stored Result and do no work.
		// This is what makes a retry return the same answer (S1), including
		// a stored rejection (design fact 2).
		return decodeResult(outcome.Response)
	}

	// The key is ours. Do the work inside this transaction.
	res, err := work(tx)
	if err != nil {
		return Result{}, err
	}

	// A successful change gets an outbox event in the same transaction
	// (design fact 3). A rejection changed nothing, so it publishes nothing.
	// A replayed key (handled above) publishes nothing either: the event was
	// written when the key first ran, so a retry cannot double-publish.
	if !res.Rejected {
		err := enqueuePaymentEvent(ctx, tx, "payments.payment."+opPastTense(op), PaymentEvent{
			Op:             op,
			IdempotencyKey: idemKey,
			PaymentID:      res.PaymentID.String(),
			Status:         res.Status,
			Authorized:     res.Authorized,
			Captured:       res.Captured,
			Refunded:       res.Refunded,
		})
		if err != nil {
			return Result{}, fmt.Errorf("payments.Service: %w", err)
		}
	}

	// Store the Result under the key before commit (design fact 1). A
	// rejection is stored with StatusRejected so the stored row says what
	// happened. Both kinds of Result use the same JSON encoding, so replay
	// reads them the same way.
	body, err := json.Marshal(res)
	if err != nil {
		return Result{}, fmt.Errorf("payments.Service: encode result: %w", err)
	}
	status := idempotency.StatusOK
	if res.Rejected {
		status = idempotency.StatusRejected
	}
	if err := idempotency.Finish(ctx, tx, idemKey, idempotency.Outcome{Status: status, Response: body}); err != nil {
		return Result{}, fmt.Errorf("payments.Service: finish key: %w", err)
	}

	// One commit makes the amounts, the ledger rows and the stored reply
	// visible together (design fact 1). The deferred S3 check runs here too.
	if err := tx.Commit(ctx); err != nil {
		return Result{}, fmt.Errorf("payments.Service: commit: %w", err)
	}
	return res, nil
}

// requestHash builds the idempotency request hash for one operation. op
// names the operation, id is the payment id bytes (nil for Authorize), and
// amount is the requested amount. The amount is written as 8 bytes,
// big-endian, so the encoding is fixed and does not depend on the platform.
//
// Two requests with the same key and a different hash are a client bug, and
// Claim refuses them. Including the operation name means the same key cannot
// be used for a capture and then a refund.
func requestHash(op string, id []byte, amount int64) []byte {
	var amt [8]byte
	binary.BigEndian.PutUint64(amt[:], uint64(amount))
	return idempotency.HashRequest([]byte(op), id, amt[:])
}

// decodeResult turns the bytes stored under a finished key back into a Result.
// It fails when the bytes are missing or not valid JSON. Neither can happen for
// a row this package wrote, so an error here means the row was changed
// outside the code.
func decodeResult(raw []byte) (Result, error) {
	var res Result
	if err := json.Unmarshal(raw, &res); err != nil {
		return Result{}, fmt.Errorf("payments.Service: decode stored result: %w", err)
	}
	return res, nil
}

// rejectedResult builds the Result for a refused operation. When p is nil
// (the payment does not exist) the amounts are zero and Status is empty.
// Otherwise the amounts and status come from the locked row, which is the
// current state, so a rejection reports what the payment looks like now.
func rejectedResult(id PaymentID, p *Payment, reason string) Result {
	res := Result{PaymentID: id, Rejected: true, Reason: reason}
	if p != nil {
		res.Status = p.Status
		res.Authorized = p.Authorized
		res.Captured = p.Captured
		res.Refunded = p.Refunded
	}
	return res
}

// captureReason returns why a capture of amount must be refused at time now, or
// the empty string when it may proceed. The checks run in this order:
//
//  1. Status must be authorized or captured (wrong_status).
//  2. now must be at or before expires_at (hold_expired, S9b).
//  3. captured + amount must not exceed authorized (insufficient_authorization, S4).
//
// The order gives the most basic reason first. A payment that is refunded or
// expired is refused for that, even if the amount would also be too large.
func captureReason(p *Payment, now time.Time, amount int64) string {
	if p.Status != StatusAuthorized && p.Status != StatusCaptured {
		return reasonWrongStatus
	}
	// Same boundary as the SQL check now() <= expires_at: a capture at the
	// exact expiry instant is still allowed.
	if now.After(p.ExpiresAt) {
		return reasonHoldExpired
	}
	// Spend from what is still on hold, not from the original authorization.
	// TLC found the difference in Payments.tla: authorize, void, capture
	// passed a guard that ignored released and overspent the hold (S4).
	if amount > p.Authorized-p.Captured-p.Released {
		return reasonInsufficientAuthorization
	}
	return ""
}

// refundReason returns why a refund of amount must be refused, or the empty
// string when it may proceed. The status must be captured or refunded
// (wrong_status), and refunded + amount must not exceed captured
// (insufficient_capture, S4). Refunds have no expiry check.
func refundReason(p *Payment, amount int64) string {
	if p.Status != StatusCaptured && p.Status != StatusRefunded {
		return reasonWrongStatus
	}
	if p.Refunded+amount > p.Captured {
		return reasonInsufficientCapture
	}
	return ""
}

// readDBClock reads now() from Postgres inside tx. Within one transaction every
// call to now() returns the same value, the time the transaction started, so
// a value read here matches the now() used by the UPDATE in the same
// transaction.
func readDBClock(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	var now time.Time
	if err := tx.QueryRow(ctx, selectNowSQL).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("payments.readDBClock: %w", err)
	}
	return now, nil
}

// opPastTense maps an operation name to the word used in its topic. It is
// a tiny table, not string surgery, so a typo fails a test instead of
// creating a new subject.
func opPastTense(op string) string {
	switch op {
	case "authorize":
		return "authorized"
	case "capture":
		return "captured"
	case "refund":
		return "refunded"
	case "void":
		return "voided"
	default:
		return op
	}
}
