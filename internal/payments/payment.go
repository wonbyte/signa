package payments

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Status is the life-cycle state of a payment, as stored in payments.status.
// The set is fixed by a CHECK constraint in the migration.
//
// The state moves forward only:
//
//	authorized -> captured -> refunded
//	authorized -> expired   (sweeper, after expires_at)
//	authorized -> voided    (client, before any capture)
//
// A payment is "captured" after its first capture even if more of the hold
// is still open. It is "refunded" after its first refund even if only part
// was refunded. The amounts, not the status, carry the exact numbers.
//
// The open part of the hold (authorized - captured - released) can be
// released while the payment is captured or refunded: by the sweeper once
// expires_at has passed (S9), or by Void. Such a release only grows
// released. The status stays captured or refunded, because the money that
// already moved to the pharmacy stays moved. Only a payment with nothing
// captured moves to expired or voided.
type Status string

const (
	// StatusAuthorized means money is on hold and nothing is captured yet.
	StatusAuthorized Status = "authorized"
	// StatusCaptured means at least one capture happened.
	StatusCaptured Status = "captured"
	// StatusRefunded means at least one refund happened.
	StatusRefunded Status = "refunded"
	// StatusExpired means the hold passed expires_at with nothing captured
	// and the sweeper released it (S9).
	StatusExpired Status = "expired"
	// StatusVoided means the client released the hold before any capture.
	StatusVoided Status = "voided"
)

// ErrPaymentNotFound is returned when no payment has the given id.
var ErrPaymentNotFound = errors.New("payments: payment not found")

// Payment is one row of the payments table. All amounts are integer minor
// units and are a projection of the ledger (S3b):
//
//	Balances[hold]     == Authorized - Captured - Released
//	Balances[pharmacy] == Captured - Refunded
//	Balances[patient]  == Refunded + Released - Authorized
type Payment struct {
	ID         PaymentID
	Status     Status
	Authorized int64
	Captured   int64
	Refunded   int64
	Released   int64
	ExpiresAt  time.Time
	CapturedAt *time.Time
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// paymentColumns is the column list every reader of a payment row scans,
// in the order scanPayment expects. It is shared by selectPaymentSQL and by
// the RETURNING clause of every write (returningPayment), so a write hands
// back the exact row it left behind and the column order lives in one place.
const paymentColumns = `id, status, authorized, captured, refunded, released,
       expires_at, captured_at, created_at, updated_at`

// selectPaymentSQL reads one payment. The optional FOR UPDATE suffix is
// appended by lockPayment so the two readers share one column list.
const selectPaymentSQL = `SELECT ` + paymentColumns + `
  FROM payments
 WHERE id = $1`

// returningPayment is appended to an INSERT or UPDATE of one payment row.
// The statement then returns the row as it is after the write, in the
// paymentColumns order, so the caller builds its Result and event from what
// the database stored instead of re-deriving it in Go (design fact 9: the
// full state after the change). A guarded UPDATE that matches no row
// returns no row, which scanPayment reports as pgx.ErrNoRows.
const returningPayment = `
RETURNING ` + paymentColumns

// scanPayment reads one row produced by selectPaymentSQL or by a write that
// ends in returningPayment. It is shared by every reader so the column order
// lives in one place.
func scanPayment(row interface{ Scan(dest ...any) error }) (*Payment, error) {
	var p Payment
	var id [16]byte
	var status string
	err := row.Scan(&id, &status, &p.Authorized, &p.Captured, &p.Refunded, &p.Released,
		&p.ExpiresAt, &p.CapturedAt, &p.CreatedAt, &p.UpdatedAt)
	if err != nil {
		return nil, err
	}
	p.ID = PaymentID(id)
	p.Status = Status(status)
	return &p, nil
}

// GetPayment reads one payment without locking it. Use it for reads outside
// a write path. Returns ErrPaymentNotFound when the id is unknown.
func GetPayment(ctx context.Context, db DBTX, id PaymentID) (*Payment, error) {
	p, err := scanPayment(db.QueryRow(ctx, selectPaymentSQL, [16]byte(id)))
	if err != nil {
		if isNoRows(err) {
			return nil, ErrPaymentNotFound
		}
		return nil, fmt.Errorf("payments.GetPayment: %w", err)
	}
	return p, nil
}

// lockPayment reads one payment with FOR UPDATE inside tx. The row lock
// makes concurrent writers to the same payment run one after another, so
// each one sees the amounts the previous one committed. Every write path
// (capture, refund, void, expire) starts with this call. This is how the S4
// and S9b guards are safe under concurrency: the guard and the write happen
// while the row is locked, with the database clock (design fact 7). A time
// decision reads that clock with clock_timestamp() AFTER this call returns
// (readDBClock), because the lock wait can be long and now() is frozen at
// the transaction start.
func lockPayment(ctx context.Context, tx DBTX, id PaymentID) (*Payment, error) {
	p, err := scanPayment(tx.QueryRow(ctx, selectPaymentSQL+" FOR UPDATE", [16]byte(id)))
	if err != nil {
		if isNoRows(err) {
			return nil, ErrPaymentNotFound
		}
		return nil, fmt.Errorf("payments.lockPayment: %w", err)
	}
	return p, nil
}
