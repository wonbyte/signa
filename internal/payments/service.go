package payments

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/idempotency"
	"github.com/wonbyte/signa/internal/outbox"
)

// This file implements the four client operations of the payments service:
// Authorize, Capture, Refund and Void. Each one runs as a single Postgres
// transaction that does the following, in order:
//
//  1. Claims the client idempotency key (rule S1, design fact 1).
//  2. If the key already finished, replays the stored Result and does no work.
//  3. If the key is fresh but the ledger already holds a transaction under it
//     (the key row was swept after its TTL), returns the current state of
//     that payment and does no work. This is the durable half of S1; see
//     runOperation.
//  4. Otherwise locks the payment row, reads the Postgres clock after the
//     lock, checks the business guards in Go to pick a rejection reason, and
//     writes the amounts and ledger rows.
//  5. Stores the Result under the key, so a retry gets the same answer, also
//     when the answer is a rejection (design fact 2).
//  6. Commits. The ledger rows, the amounts, the outbox event and the stored
//     reply commit or roll back together.
//
// The business guards (rule S4 for amounts, rule S9b for expiry) are checked
// twice on purpose. The Go check picks a precise rejection reason. The same
// guard is repeated in the WHERE clause of the UPDATE (design fact 7). Both
// checks use ONE clock value: clock_timestamp() read from Postgres after the
// row lock was granted, passed to the UPDATE as a parameter. So the Go check
// and the SQL check cannot disagree, and the RowsAffected of zero (no row
// returned) is a safety net, not an expected path.
//
// Why clock_timestamp() and not now(): in Postgres now() is the time the
// transaction STARTED. A capture that begins before expires_at and then waits
// on the row lock (behind the sweeper, or a slow concurrent write) would still
// see the old now() after the lock is granted, pass "now() <= expires_at"
// after the hold had really expired, and write a back-dated captured_at. That
// breaks S9b in fact even though the CHECK constraint is satisfied.
// clock_timestamp() is the real time when it is called, so reading it after
// the lock gives the time the decision is actually made.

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

// ErrReservedKey is returned when a client idempotency key starts with a
// prefix that is reserved for system ledger transactions (see
// systemTxnPrefixes). It is a Go error, not a rejection: nothing is claimed
// or written. Without this check a client key such as "expire:<payment id>"
// would collide with the sweeper's ledger txn id, and the durable dedupe in
// runOperation would take the sweeper's expiry for the client's own effect.
var ErrReservedKey = errors.New("payments: idempotency key uses a reserved system prefix")

// systemTxnPrefixes lists the ledger txn_id prefixes that belong to system
// operations, which have no client idempotency key. A client key may not
// start with any of them, so the txn_id namespaces of client operations
// (txn_id = the client key) and system operations never overlap (S1, S3).
var systemTxnPrefixes = []string{expireTxnPrefix}

// Result is what every operation returns and what is stored for replay (S1).
//
// When Rejected is false, the fields are the full state of the payment after
// the operation. When Rejected is true, Reason says why the operation was
// refused and the fields are the state of the payment at the time of the
// refusal (all zero when the payment does not exist). Reason is empty when
// Rejected is false.
//
// Result is stored as JSON under the idempotency key and the gRPC reply is
// built from it alone (server.go), so the reply to a retried key is the reply
// to the first call, never the current row. Every field must round-trip
// through encoding/json to an equal value, so a replay returns the same
// Result: there are no pointer fields, and every time is in UTC (a UTC
// time.Time decodes from its "Z" form to the same value; a Local one would
// come back with a different location and compare unequal with ==).
//
// The JSON field names are the Go names (no tags), which is the encoding of
// replies already stored. Replies stored before Released, ExpiresAt and
// CapturedAt existed decode with those fields at their zero value.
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
	// Released is the total amount of the hold given back to the patient by a
	// void or by expiry (S9), in minor units. The open hold is
	// Authorized - Captured - Released (S3b).
	Released int64
	// ExpiresAt is the hold deadline, in UTC. It is the zero time when the
	// payment was not found.
	ExpiresAt time.Time
	// CapturedAt is the time of the first capture, in UTC (S9b). It is the
	// zero time until the payment is captured, and when it was not found.
	CapturedAt time.Time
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
// key expires is checked against the ledger (see runOperation), so an effect
// that landed is never applied twice.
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

// insertPaymentSQL creates the payment row for a new authorization and
// returns it. The expiry is computed from the Postgres clock, not the Go
// clock, so the expiry and the later capture and sweep checks agree on time
// (design fact 7). clock_timestamp() is used rather than now() so the hold
// starts when the row is written: the claim before it can wait on a
// concurrent request with the same key, and now() (the transaction start)
// would then make the hold shorter than ttl. The ttl is a time.Duration that
// pgx encodes as an interval; the ::interval cast makes the parameter type
// explicit.
const insertPaymentSQL = `INSERT INTO payments (id, status, authorized, expires_at)
VALUES ($1, 'authorized', $2, clock_timestamp() + $3::interval)` + returningPayment

// captureSQL is the write for a capture. Its WHERE clause repeats the Go
// guards: the status, the amount limit and the expiry (S4, S9b). $3 is the
// clock_timestamp() value read after the row lock (readDBClock), the same
// value captureReason checked in Go, so both checks make the same decision
// (design fact 7). A row that fails any condition is not updated and no row
// is returned.
//
// captured_at uses COALESCE so the first capture sets it and later captures
// keep it. It is set to $3, the real time of the capture, not the
// transaction start. Constraint payments_capture_in_time_chk (S9b) holds
// because $3 <= expires_at is part of this same WHERE clause.
const captureSQL = `UPDATE payments
   SET captured    = captured + $2,
       status      = 'captured',
       captured_at = COALESCE(captured_at, $3::timestamptz),
       updated_at  = $3::timestamptz
 WHERE id = $1
   AND status IN ('authorized', 'captured')
   AND captured + released + $2 <= authorized
   AND $3::timestamptz <= expires_at` + returningPayment

// refundSQL is the write for a refund. Its WHERE clause repeats the Go
// guards: the status and the refund limit (S4). A refund has no expiry
// check because money that was captured is no longer on hold, so no time
// decision is made and now() is fine for updated_at.
const refundSQL = `UPDATE payments
   SET refunded   = refunded + $2,
       status     = 'refunded',
       updated_at = now()
 WHERE id = $1
   AND status IN ('captured', 'refunded')
   AND refunded + $2 <= captured` + returningPayment

// voidSQL releases whatever is still on hold. The released amount is
// computed in SQL from the locked row, so the Go value and the SQL value
// cannot drift. The status becomes voided only when nothing was ever
// captured; a captured or refunded payment keeps its status and only its
// released amount grows, because the money already moved stays moved. The
// WHERE clause excludes expired and voided rows, which have no hold left by
// construction; Void treats them as a no-op success. A void makes no time
// decision (it releases whether or not expires_at has passed), so now() is
// fine for updated_at.
const voidSQL = `UPDATE payments
   SET released   = authorized - captured,
       status     = CASE WHEN captured = 0 THEN 'voided' ELSE status END,
       updated_at = now()
 WHERE id = $1
   AND status IN ('authorized', 'captured', 'refunded')
   AND authorized - captured - released > 0` + returningPayment

// selectClockSQL reads the Postgres wall clock at the moment the statement
// runs. clock_timestamp() changes during a transaction, unlike now(), which
// is frozen at the transaction start. Callers read it right after the row
// lock is granted, so the value is the time the guarded decision is made.
const selectClockSQL = `SELECT clock_timestamp()`

// selectLedgerTxnSQL reads every ledger row of one txn id, for the durable
// dedupe in runOperation. Index ledger_entries_txn_id_idx serves it. ORDER BY
// id gives a stable order, which only matters for error messages.
const selectLedgerTxnSQL = `SELECT payment_id, account, amount
  FROM ledger_entries
 WHERE txn_id = $1
 ORDER BY id`

// opRequest describes one client operation for runOperation: what to claim,
// and what to compare a ledger transaction found under the key against.
type opRequest struct {
	// op is the operation name: "authorize", "capture", "refund" or "void".
	op string
	// key is the client idempotency key. It is also the ledger txn_id of the
	// operation's effect.
	key string
	// hash is the request hash that idempotency.Claim compares.
	hash []byte
	// id is the payment the request names, or nil for Authorize, which has
	// no payment yet.
	id *PaymentID
	// amount is the requested amount in minor units, or 0 for Void, which
	// releases whatever is left.
	amount int64
}

// workFunc is the business part of one operation. It runs inside the
// transaction of runOperation and does all its writes through tx. It returns
// the Result to store and changed, which is true only when the work changed
// the payment (and so wrote ledger rows). runOperation publishes an event
// exactly when changed is true. A rejection, and a Void that found nothing to
// release, return changed = false. A returned Go error rolls back the whole
// transaction.
type workFunc func(tx pgx.Tx) (res Result, changed bool, err error)

// Authorize creates a new payment with amount on hold for ttl. idemKey is the
// client idempotency key.
//
// The new payment has status authorized, expires_at = clock + ttl, and two
// ledger rows: the patient pays amount and the hold receives it. A retry with
// the same key returns the same Result, including the same PaymentID, and
// creates no second payment (S1), also after the key row was swept (the
// ledger fence in runOperation).
//
// The request hash covers the operation name and the amount. It does not
// cover ttl, so a retry with the same key and a different ttl replays the
// first Result.
//
// It returns ErrInvalidAmount when amount is not positive and ErrReservedKey
// for a key with a system prefix. It returns a Go error for a non-positive
// ttl and for infrastructure failures. It never returns a rejection as an
// error: Authorize has no business rejections.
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
	req := opRequest{op: "authorize", key: idemKey, hash: requestHash("authorize", nil, amount), amount: amount}

	return s.runOperation(ctx, req, func(tx pgx.Tx) (Result, bool, error) {
		// A new random id is created inside the transaction. A retry that
		// replays the stored Result, or that the ledger fence catches, never
		// reaches this point, so it never makes a second id.
		id, err := NewPaymentID()
		if err != nil {
			return Result{}, false, fmt.Errorf("payments.Service.Authorize: new id: %w", err)
		}

		// Create the payment row and read it back in the same statement, so
		// the Result carries the expires_at Postgres computed.
		p, err := scanPayment(tx.QueryRow(ctx, insertPaymentSQL, [16]byte(id), amount, ttl))
		if err != nil {
			return Result{}, false, fmt.Errorf("payments.Service.Authorize: insert payment: %w", err)
		}

		// Write the two ledger rows that move the amount from the patient to
		// the hold. TxnID is the idempotency key, which is what the ledger
		// fence in runOperation looks up. The deferred S3 trigger checks that
		// the rows net to zero at commit.
		err = AppendEntries(ctx, tx, []Entry{
			{PaymentID: id, TxnID: idemKey, Account: AccountPatient, Amount: -amount},
			{PaymentID: id, TxnID: idemKey, Account: AccountHold, Amount: amount},
		})
		if err != nil {
			return Result{}, false, fmt.Errorf("payments.Service.Authorize: ledger: %w", err)
		}

		return resultFromPayment(p), true, nil
	})
}

// Capture moves amount from hold to pharmacy for payment id. Guard (S4, S9b):
// status is authorized or captured, captured + released + amount <=
// authorized, and the Postgres clock read after the row lock is at or before
// expires_at.
//
// A business refusal returns a Result with Rejected set and a Reason, and a nil
// error. The refusal is stored under idemKey, so a retry gets the same refusal
// and does not check the state again (design fact 2). An unknown id is
// refused with reason not_found. A refunded payment is refused with
// wrong_status: capture after a refund is not allowed, though its remaining
// hold is still released by Void and by expiry.
//
// It returns ErrInvalidAmount when amount is not positive, and a Go error for
// infrastructure failures or a key reused with a different request
// (idempotency.ErrRequestMismatch).
func (s *Service) Capture(ctx context.Context, idemKey string, id PaymentID, amount int64) (Result, error) {
	if amount <= 0 {
		return Result{}, ErrInvalidAmount
	}

	req := opRequest{op: "capture", key: idemKey, hash: requestHash("capture", id[:], amount), id: &id, amount: amount}

	return s.runOperation(ctx, req, func(tx pgx.Tx) (Result, bool, error) {
		// Lock the payment row. Other writers to this payment wait here until
		// this transaction ends, so the guards below see the amounts the last
		// committed writer left (design fact 7).
		p, err := lockPayment(ctx, tx, id)
		if err != nil {
			if errors.Is(err, ErrPaymentNotFound) {
				// Nothing is locked and nothing is written. The refusal is
				// still stored under the key, so a retry gets the same answer.
				return rejectedResult(id, nil, reasonNotFound), false, nil
			}
			return Result{}, false, fmt.Errorf("payments.Service.Capture: lock: %w", err)
		}

		// Read the Postgres clock now, AFTER the lock was granted. The lock
		// wait can be long, so the transaction start (now()) may be before
		// expires_at while the real time is after it. This one value is used
		// by the Go guard and passed to the UPDATE, so both make the same
		// expiry decision and captured_at is the real capture time (S9b).
		clock, err := readDBClock(ctx, tx)
		if err != nil {
			return Result{}, false, fmt.Errorf("payments.Service.Capture: clock: %w", err)
		}

		// Pick the reason for a refusal. The order matters: the status is
		// checked first, because an expired or refunded payment has no hold
		// left to ask about.
		if reason := captureReason(p, clock, amount); reason != "" {
			return rejectedResult(id, p, reason), false, nil
		}

		// Apply the capture. The WHERE clause repeats the guards with the
		// same clock value, so the database enforces them even if the Go
		// check were wrong.
		np, err := scanPayment(tx.QueryRow(ctx, captureSQL, [16]byte(id), amount, clock))
		if err != nil {
			if isNoRows(err) {
				// The Go check passed but the UPDATE matched no row. Both
				// checks use one clock value on a locked row, so this should
				// not happen. If it does, the hold is no longer usable, so the
				// safe answer is a refusal and no amounts change.
				return rejectedResult(id, p, reasonHoldExpired), false, nil
			}
			return Result{}, false, fmt.Errorf("payments.Service.Capture: update: %w", err)
		}

		// Write the ledger rows that move the amount from the hold to the
		// pharmacy. The rows share the idempotency key as their txn id.
		err = AppendEntries(ctx, tx, []Entry{
			{PaymentID: id, TxnID: idemKey, Account: AccountHold, Amount: -amount},
			{PaymentID: id, TxnID: idemKey, Account: AccountPharmacy, Amount: amount},
		})
		if err != nil {
			return Result{}, false, fmt.Errorf("payments.Service.Capture: ledger: %w", err)
		}

		// np is the row as the UPDATE left it, so the Result is the exact
		// new state, including captured_at.
		return resultFromPayment(np), true, nil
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

	req := opRequest{op: "refund", key: idemKey, hash: requestHash("refund", id[:], amount), id: &id, amount: amount}

	return s.runOperation(ctx, req, func(tx pgx.Tx) (Result, bool, error) {
		// Lock the payment row, as Capture does, so the refund guard sees the
		// captured and refunded amounts that the last committed writer left.
		p, err := lockPayment(ctx, tx, id)
		if err != nil {
			if errors.Is(err, ErrPaymentNotFound) {
				return rejectedResult(id, nil, reasonNotFound), false, nil
			}
			return Result{}, false, fmt.Errorf("payments.Service.Refund: lock: %w", err)
		}

		// Pick the reason for a refusal. The status is checked first: a
		// payment that was never captured has nothing to refund, which is a
		// different problem from refunding more than was captured.
		if reason := refundReason(p, amount); reason != "" {
			return rejectedResult(id, p, reason), false, nil
		}

		// Apply the refund. The WHERE clause repeats the guards (S4).
		np, err := scanPayment(tx.QueryRow(ctx, refundSQL, [16]byte(id), amount))
		if err != nil {
			if isNoRows(err) {
				// The locked row passed the Go check but the UPDATE matched
				// nothing. As in Capture, this should not happen. The safe
				// answer is a refusal with no change. Refund has no hold to
				// expire, so the closest reason is the captured limit.
				return rejectedResult(id, p, reasonInsufficientCapture), false, nil
			}
			return Result{}, false, fmt.Errorf("payments.Service.Refund: update: %w", err)
		}

		// Write the ledger rows that move the amount from the pharmacy back to
		// the patient.
		err = AppendEntries(ctx, tx, []Entry{
			{PaymentID: id, TxnID: idemKey, Account: AccountPharmacy, Amount: -amount},
			{PaymentID: id, TxnID: idemKey, Account: AccountPatient, Amount: amount},
		})
		if err != nil {
			return Result{}, false, fmt.Errorf("payments.Service.Refund: ledger: %w", err)
		}

		return resultFromPayment(np), true, nil
	})
}

// Void releases whatever is still on hold, right now. It is the client-side
// twin of the sweeper's expiry and exists for the checkout saga: when a
// later step fails, the saga voids the hold instead of leaving money locked
// until expires_at (S8 compensation).
//
// It works in every status that can still have an open hold: authorized
// (status becomes voided), and captured or refunded after a partial capture
// (status stays, only released grows). Only the remaining hold,
// authorized - captured - released, is released.
//
// Void never rejects an existing payment. When nothing is left on hold (the
// hold was captured in full, already voided, or expired) it changes nothing,
// writes no ledger rows, publishes NO event, and returns the current state as
// a success. That makes it safe to call as a compensation without first
// asking what state the payment is in: the saga spec relies on compensations
// being idempotent (design fact 6). Such a no-op Void has no ledger rows, so
// if its key row is swept and the key re-sent, it is decided again, which is
// harmless.
func (s *Service) Void(ctx context.Context, idemKey string, id PaymentID) (Result, error) {
	req := opRequest{op: "void", key: idemKey, hash: requestHash("void", id[:], 0), id: &id}

	return s.runOperation(ctx, req, func(tx pgx.Tx) (Result, bool, error) {
		p, err := lockPayment(ctx, tx, id)
		if err != nil {
			if errors.Is(err, ErrPaymentNotFound) {
				return rejectedResult(id, nil, reasonNotFound), false, nil
			}
			return Result{}, false, fmt.Errorf("payments.Service.Void: lock: %w", err)
		}

		remaining := p.Authorized - p.Captured - p.Released
		if remaining <= 0 {
			// Nothing on hold. Success with no change and no event, so a retry
			// or a compensation of an already-settled payment is harmless.
			return resultFromPayment(p), false, nil
		}

		np, err := scanPayment(tx.QueryRow(ctx, voidSQL, [16]byte(id)))
		if err != nil {
			if isNoRows(err) {
				// The row is locked and remaining > 0, so only a status outside
				// the WHERE list can get here, which the remaining check rules
				// out. Refuse rather than guess.
				return rejectedResult(id, p, reasonWrongStatus), false, nil
			}
			return Result{}, false, fmt.Errorf("payments.Service.Void: update: %w", err)
		}

		// The hold goes back to the patient. Same rows as the sweeper writes.
		err = AppendEntries(ctx, tx, []Entry{
			{PaymentID: id, TxnID: idemKey, Account: AccountHold, Amount: -remaining},
			{PaymentID: id, TxnID: idemKey, Account: AccountPatient, Amount: remaining},
		})
		if err != nil {
			return Result{}, false, fmt.Errorf("payments.Service.Void: ledger: %w", err)
		}

		return resultFromPayment(np), true, nil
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
	// Op is "authorize", "capture", "refund", "void" or "expire".
	Op string `json:"op"`
	// IdempotencyKey is the client key for client ops, or the system txn id
	// ("expire:<payment id>") for the sweeper. It equals the ledger txn_id.
	IdempotencyKey string `json:"idempotency_key"`
	// PaymentID is the canonical text form of the payment id.
	PaymentID string `json:"payment_id"`
	// Status is the payment status after the change.
	Status Status `json:"status"`
	// Authorized, Captured, Refunded and Released are the amounts after the
	// change, in minor units.
	Authorized int64 `json:"authorized"`
	Captured   int64 `json:"captured"`
	Refunded   int64 `json:"refunded"`
	Released   int64 `json:"released"`
	// ExpiresAt is the hold deadline, in UTC.
	ExpiresAt time.Time `json:"expires_at"`
	// CapturedAt is the time of the first capture, in UTC, or nil (omitted)
	// when the payment was never captured.
	CapturedAt *time.Time `json:"captured_at,omitempty"`
}

// newPaymentEvent builds the event for one change from the Result that
// describes the state after it, so every event carries the full state
// (design fact 9). op is the operation name and key the ledger txn id.
func newPaymentEvent(op, key string, res Result) PaymentEvent {
	ev := PaymentEvent{
		Op:             op,
		IdempotencyKey: key,
		PaymentID:      res.PaymentID.String(),
		Status:         res.Status,
		Authorized:     res.Authorized,
		Captured:       res.Captured,
		Refunded:       res.Refunded,
		Released:       res.Released,
		ExpiresAt:      res.ExpiresAt,
	}
	// A zero CapturedAt in the Result means "not captured". The event uses a
	// nil pointer for that, so the JSON field is left out instead of carrying
	// the year-1 zero time.
	if !res.CapturedAt.IsZero() {
		at := res.CapturedAt
		ev.CapturedAt = &at
	}
	return ev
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

// runOperation is the transaction shell shared by the four operations. It
// claims the key, replays a finished key, applies the ledger fence on a fresh
// key, runs work otherwise, publishes the event of a change, stores the
// Result and commits. Every path rolls the transaction back unless it
// commits.
//
// work receives the open transaction. It must do all its writes through tx,
// and it returns the Result to store (see workFunc). A returned Go error
// rolls back the whole transaction, so the claim is undone too and a later
// retry can run the work again. A returned rejection is a normal Result and
// is committed.
//
// req.hash is the request hash that Claim compares with the stored one. A
// key reused for a different request gives idempotency.ErrRequestMismatch.
//
// The durable half of S1 (same key, same effect, forever). The idempotency
// row of a key is deleted by the sweeper after keyTTL, but the ledger is
// permanent (S2) and the txn_id of a client operation's ledger rows IS its
// idempotency key. So on a FRESH claim (no stored reply), before any work,
// runOperation looks up ledger rows with txn_id = key:
//
//   - Rows found: the effect already landed under this key, maybe days ago.
//     No new work is done and no event is published (the event was written
//     in the transaction that first ran the key). The Result is a success
//     built from the CURRENT row of the payment those ledger rows name (for
//     Authorize this is how the payment is found), and it is stored under the
//     key as usual, so later retries replay it. The checkout saga depends on
//     this: it re-sends "<checkout id>:authorize" or ":capture" to pin the
//     outcome of a call whose reply it lost (design fact 5), possibly after
//     the TTL, and must never get a second hold or a second capture.
//   - The rows must match the request: the same payment (when the request
//     names one) and the ledger shape of the same operation and amount.
//     Otherwise the key was reused for a different request, which is
//     idempotency.ErrRequestMismatch, the same answer Claim gives while the
//     key row still exists.
//   - No rows: nothing landed under this key. A request that was refused, and
//     a Void that released nothing, write no ledger rows, so they are decided
//     again on the current state. That is safe: they changed nothing.
//
// System operations (the sweeper's expiry) have no client key; their txn_id
// is a fixed prefix plus the payment id. Client keys that start with such a
// prefix are refused with ErrReservedKey before anything is claimed, so a
// system txn can never be mistaken for a client's effect.
func (s *Service) runOperation(ctx context.Context, req opRequest, work workFunc) (Result, error) {
	// Refuse a key in the system txn namespace before the transaction, so no
	// key is claimed and nothing is stored for it.
	if isReservedKey(req.key) {
		return Result{}, fmt.Errorf("payments.Service: key %q: %w", req.key, ErrReservedKey)
	}

	// idempotency.Run is the shared shell: claim the key, run the closure,
	// store the reply, commit, all in one transaction (S1, design facts 1 and
	// 2). A key that already finished replays its stored Result and never
	// reaches the closure. Claiming before the ledger fence also serializes
	// two concurrent re-sends of one key: the second waits on the key's unique
	// index and then replays. The closure holds what is payments' own: the
	// ledger fence and the event.
	return idempotency.Run(ctx, s.pool, req.key, req.hash, s.keyTTL, func(tx pgx.Tx) (Result, bool, error) {
		// The key is fresh. Apply the ledger fence (the durable half of S1,
		// see the doc comment) before any work.
		var res Result
		var changed bool
		prior, err := priorLedgerEffect(ctx, tx, req)
		if err != nil {
			return Result{}, false, err
		}
		if prior != nil {
			// The effect already landed under this key. Report the payment as
			// it is now, as a success, and change nothing.
			res, changed = resultFromPayment(prior), false
		} else {
			// Nothing landed under this key yet. Do the work inside this
			// transaction.
			res, changed, err = work(tx)
			if err != nil {
				return Result{}, false, err
			}
		}

		// A change gets an outbox event in the same transaction (design fact
		// 3). A rejection, a no-op Void and a ledger-fence hit changed
		// nothing, so they publish nothing. A replayed key publishes nothing
		// either: the event was written when the key first ran.
		if changed {
			ev := newPaymentEvent(req.op, req.key, res)
			if err := enqueuePaymentEvent(ctx, tx, "payments.payment."+opPastTense(req.op), ev); err != nil {
				return Result{}, false, fmt.Errorf("payments.Service: %w", err)
			}
		}
		// The deferred S3 check runs at Run's commit, together with the
		// amounts, the ledger rows, the event and the stored reply.
		return res, res.Rejected, nil
	})
}

// priorLedgerEffect is the ledger fence of runOperation (the durable half of
// S1). It reads the ledger rows whose txn_id is req.key. It returns nil, nil
// when there are none: nothing landed under this key. Otherwise it checks
// that the rows are the effect of this same request and returns the payment
// they belong to, locked FOR UPDATE so the reported state is the committed
// state and cannot change before this transaction commits.
//
// A ledger txn that names a different payment than the request, or whose
// shape is not the one req.op writes for req.amount, means the key was
// reused for a different request; that returns an error wrapping
// idempotency.ErrRequestMismatch.
func priorLedgerEffect(ctx context.Context, tx pgx.Tx, req opRequest) (*Payment, error) {
	rows, err := tx.Query(ctx, selectLedgerTxnSQL, req.key)
	if err != nil {
		return nil, fmt.Errorf("payments.Service: ledger fence %q: query: %w", req.key, err)
	}
	// Close on every path, so the connection is free for lockPayment below.
	defer rows.Close()

	var entries []Entry
	for rows.Next() {
		// The uuid is scanned into [16]byte and the account as text, the same
		// forms the rest of the package uses.
		var raw [16]byte
		var account string
		var amount int64
		if err := rows.Scan(&raw, &account, &amount); err != nil {
			return nil, fmt.Errorf("payments.Service: ledger fence %q: scan: %w", req.key, err)
		}
		entries = append(entries, Entry{PaymentID: PaymentID(raw), TxnID: req.key, Account: Account(account), Amount: amount})
	}
	// Next returns false at the end and on error. Err tells them apart.
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("payments.Service: ledger fence %q: rows: %w", req.key, err)
	}
	rows.Close()

	// No rows: the effect never landed under this key, so the caller runs
	// the work.
	if len(entries) == 0 {
		return nil, nil
	}

	// Every txn this package writes belongs to one payment (validateEntries
	// enforces it), so the payment id of the first row is the payment.
	pid := entries[0].PaymentID
	if req.id != nil && *req.id != pid {
		return nil, fmt.Errorf("payments.Service: ledger fence %q: ledger txn is for payment %s, request names %s: %w",
			req.key, pid, *req.id, idempotency.ErrRequestMismatch)
	}
	if !ledgerMatchesOp(req.op, req.amount, entries) {
		return nil, fmt.Errorf("payments.Service: ledger fence %q: ledger txn is not a %s of %d: %w",
			req.key, req.op, req.amount, idempotency.ErrRequestMismatch)
	}

	p, err := lockPayment(ctx, tx, pid)
	if err != nil {
		// The ledger references payments(id), so the row must exist. Any
		// error here, including not found, is a real failure.
		return nil, fmt.Errorf("payments.Service: ledger fence %q: lock %s: %w", req.key, pid, err)
	}
	return p, nil
}

// ledgerMatchesOp reports whether the ledger rows of one txn are the effect
// that operation op writes for amount. The rows are summed per account and
// compared with the exact set each operation writes:
//
//	authorize: patient -amount, hold +amount
//	capture:   hold -amount,    pharmacy +amount
//	refund:    pharmacy -amount, patient +amount
//	void:      hold -x,         patient +x, for some x > 0 (Void has no amount)
//
// An account not in the set must sum to zero. An unknown op never matches.
func ledgerMatchesOp(op string, amount int64, entries []Entry) bool {
	sum := map[Account]int64{}
	for _, e := range entries {
		sum[e.Account] += e.Amount
	}

	var want map[Account]int64
	switch op {
	case "authorize":
		want = map[Account]int64{AccountPatient: -amount, AccountHold: amount}
	case "capture":
		want = map[Account]int64{AccountHold: -amount, AccountPharmacy: amount}
	case "refund":
		want = map[Account]int64{AccountPharmacy: -amount, AccountPatient: amount}
	case "void":
		// Void releases whatever was left, so the amount comes from the
		// ledger itself. It must be a real release (positive).
		x := sum[AccountPatient]
		if x <= 0 {
			return false
		}
		want = map[Account]int64{AccountHold: -x, AccountPatient: x}
	default:
		return false
	}

	// Compare over all three accounts, so an extra account with a non-zero
	// sum is a mismatch too.
	for _, acct := range []Account{AccountPatient, AccountHold, AccountPharmacy} {
		if sum[acct] != want[acct] {
			return false
		}
	}
	return true
}

// isReservedKey reports whether key starts with a system txn prefix
// (systemTxnPrefixes). Such a key could collide with the ledger txn_id of a
// system operation, so clients may not use it.
func isReservedKey(key string) bool {
	for _, prefix := range systemTxnPrefixes {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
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

// resultFromPayment builds a success Result that carries the full state of
// p. Times are converted to UTC so the Result survives the JSON round trip
// of the idempotency store unchanged (see Result). A nil CapturedAt becomes
// the zero time.
func resultFromPayment(p *Payment) Result {
	res := Result{
		PaymentID:  p.ID,
		Status:     p.Status,
		Authorized: p.Authorized,
		Captured:   p.Captured,
		Refunded:   p.Refunded,
		Released:   p.Released,
		ExpiresAt:  p.ExpiresAt.UTC(),
	}
	if p.CapturedAt != nil {
		res.CapturedAt = p.CapturedAt.UTC()
	}
	return res
}

// rejectedResult builds the Result for a refused operation. When p is nil
// (the payment does not exist) the state fields are zero and Status is empty.
// Otherwise the state comes from the locked row, which is the current state,
// so a rejection reports what the payment looks like now.
func rejectedResult(id PaymentID, p *Payment, reason string) Result {
	res := Result{PaymentID: id}
	if p != nil {
		res = resultFromPayment(p)
	}
	res.Rejected = true
	res.Reason = reason
	return res
}

// captureReason returns why a capture of amount must be refused at time now, or
// the empty string when it may proceed. now must be the Postgres clock read
// after the row lock (readDBClock), the same value the UPDATE gets. The checks
// run in this order:
//
//  1. Status must be authorized or captured (wrong_status). A refunded
//     payment cannot be captured again.
//  2. now must be at or before expires_at (hold_expired, S9b).
//  3. captured + released + amount must not exceed authorized
//     (insufficient_authorization, S4).
//
// The order gives the most basic reason first. A payment that is refunded or
// expired is refused for that, even if the amount would also be too large.
func captureReason(p *Payment, now time.Time, amount int64) string {
	if p.Status != StatusAuthorized && p.Status != StatusCaptured {
		return reasonWrongStatus
	}
	// Same boundary as the SQL check $3 <= expires_at: a capture at the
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

// readDBClock reads clock_timestamp() from Postgres inside tx: the real time
// at the moment of the call, not the transaction start that now() returns.
// Call it right after the row lock is granted and pass the value to the
// guarded UPDATE as a parameter. Then the Go guard and the SQL guard decide
// with the same instant, the instant the row was really locked (design fact
// 7, S9, S9b).
func readDBClock(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	var now time.Time
	if err := tx.QueryRow(ctx, selectClockSQL).Scan(&now); err != nil {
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
