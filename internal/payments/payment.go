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

// selectPaymentSQL reads one payment. The optional FOR UPDATE suffix is
// appended by lockPayment so the two readers share one column list.
const selectPaymentSQL = `SELECT id, status, authorized, captured, refunded, released,
       expires_at, captured_at, created_at, updated_at
  FROM payments
 WHERE id = $1`

// scanPayment reads one row produced by selectPaymentSQL. It is shared by
// GetPayment and lockPayment so the column order lives in one place.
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
// (capture, refund, expire) starts with this call. This is how the S4 and
// S9b guards are safe under concurrency: the guard and the write happen
// while the row is locked, with the database clock (design fact 7).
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
