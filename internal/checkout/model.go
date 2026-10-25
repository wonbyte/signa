package checkout

import (
	"errors"
	"time"
)

// State is the saga state of one checkout, as stored in checkouts.state. The
// values are the same four as the saga variable "saga" in spec/Saga.tla.
//
// The state moves in one direction only:
//
//	running -> done                   (Complete: every step done)
//	running -> compensating           (Abort: a step was refused; Timeout: the deadline passed)
//	compensating -> compensated       (Finish: every step undone)
type State string

const (
	// StateRunning means forward steps are still being run. Saga.tla: "Running".
	StateRunning State = "running"

	// StateDone means every forward step succeeded. Saga.tla: "Done". S8 says
	// every step is then done at its service.
	StateDone State = "done"

	// StateCompensating means the saga is undoing finished steps in reverse
	// order. Saga.tla: "Compensating".
	StateCompensating State = "compensating"

	// StateCompensated means every step is undone at its service. Saga.tla:
	// "Compensated". S8 says nothing is left done at any service.
	StateCompensated State = "compensated"
)

// StepState is the orchestrator's record of one step, the rec[i] of
// spec/Saga.tla. It is stored in the bill_step, authorize_step and capture_step
// columns.
//
//   - pending: the orchestrator does not know the outcome. The request may or
//     may not have reached the service, so compensation must pin it.
//   - done: the service said ok. The result is in claim_id, patient_pay or
//     payment_id.
//   - failed: the service refused the step on purpose. Nothing was done.
//   - undone: the compensation for this step finished (Saga.tla Compensate).
type StepState string

const (
	// StepPending means the outcome is not known yet.
	StepPending StepState = "pending"

	// StepDone means the service said ok.
	StepDone StepState = "done"

	// StepFailed means the service refused the step.
	StepFailed StepState = "failed"

	// StepUndone means the compensation of the step is finished.
	StepUndone StepState = "undone"
)

// Checkout is one row of the checkouts table. It is the saga itself: the
// orchestrator reads the row back after a crash and continues from the step
// records (design fact 6).
//
// ClaimID, PatientPay, PaymentID and FailureReason are nil until the value is
// known. PatientPay is in integer minor units (design fact 8).
type Checkout struct {
	// ID is the checkout id. It prefixes every downstream idempotency key.
	ID CheckoutID

	// IdempotencyKey is the client key of POST /v1/checkouts (S1 at the edge).
	IdempotencyKey string

	// MemberID is the member the fill is for.
	MemberID string

	// NDC is the National Drug Code of the drug dispensed.
	NDC string

	// Quantity is the number of units dispensed. It is always positive.
	Quantity int32

	// ServiceDate is the day of the fill. Only the calendar date is used.
	ServiceDate time.Time

	// IngredientCost is the full price of the fill in minor units.
	IngredientCost int64

	// State is the saga state (Saga.tla: saga).
	State State

	// BillStep is the record of the claims.Bill step (Saga.tla: rec[1]).
	BillStep StepState

	// AuthorizeStep is the record of the payments.Authorize step (rec[2]).
	AuthorizeStep StepState

	// CaptureStep is the record of the payments.Capture step (rec[3]).
	CaptureStep StepState

	// ClaimID is the claim the bill step produced. It is set for a paid claim
	// and for a rejected claim that has a row. It is nil when no claim row
	// exists.
	ClaimID *string

	// PatientPay is the copay that the bill step computed, in minor units. It
	// is the amount that is authorized and captured.
	PatientPay *int64

	// PaymentID is the payment that the authorize step created. It is nil when
	// nothing was held, for example when the copay is zero.
	PaymentID *string

	// FailureReason is why the saga is compensating: a refusal reason from a
	// downstream service, or "timeout". It is nil while running or done.
	FailureReason *string

	// Attempts counts the tries of the current transition that ended with an
	// unknown outcome (transport error or deadline). It is reset to zero each
	// time a transition is decided. It sets the backoff of the next attempt,
	// and attempts > 0 tells the saga that an earlier try of the current call
	// may have landed (knownNotRun in saga.go).
	Attempts int

	// NextAttemptAt is the earliest time the runner loop picks this saga up
	// again. Advance ignores it, so a caller can always push a saga.
	NextAttemptAt time.Time

	// DeadlineAt is the Timeout of Saga.tla. A saga still running past it is
	// compensated (reason "timeout").
	DeadlineAt time.Time

	// CreatedAt is when the row was inserted, from the Postgres clock.
	CreatedAt time.Time

	// UpdatedAt is when the row was last changed, from the Postgres clock.
	UpdatedAt time.Time
}

// CreateRequest is the input of Store.Create. Every field is checked by Create
// before anything is written. Timeout is not part of the request hash, so a
// retry with the same key and a different timeout replays the first checkout.
type CreateRequest struct {
	// IdempotencyKey is the client key. It must be non-empty.
	IdempotencyKey string

	// MemberID is the member the fill is for. It must be non-empty.
	MemberID string

	// NDC is the National Drug Code. It must be non-empty.
	NDC string

	// Quantity is the number of units. It must be positive.
	Quantity int32

	// ServiceDate is the day of the fill. Its calendar date must be set; the
	// zero time is refused.
	ServiceDate time.Time

	// IngredientCost is the full price in minor units. It must be positive.
	IngredientCost int64

	// Timeout is how long the saga may run forward before it is compensated.
	// It must be positive. It is stored as a deadline on the Postgres clock.
	Timeout time.Duration
}

var (
	// ErrInvalidRequest means a CreateRequest field is missing or out of
	// range. Nothing is claimed or written for it.
	ErrInvalidRequest = errors.New("checkout: invalid request")

	// ErrNotFound means no checkout has the id passed to Get or Advance.
	ErrNotFound = errors.New("checkout: not found")

	// ErrKeyReused means the idempotency key was used before with a different
	// request. The client reused a key for another request, which is a client
	// bug. Returning the old checkout would be wrong, and creating a new one
	// would break the one-key-one-checkout promise (S1).
	ErrKeyReused = errors.New("checkout: idempotency key reused with a different request")
)

// Outbox topics. Create publishes topicCreated. Every state change publishes
// topicStatePrefix followed by the new state, for example
// "checkout.checkout.done" (design fact 3).
const (
	topicCreated     = "checkout.checkout.created"
	topicStatePrefix = "checkout.checkout."
)

// EventSteps holds the three step records inside a CheckoutEvent.
type EventSteps struct {
	// Bill is the record of the claims.Bill step.
	Bill StepState `json:"bill"`
	// Authorize is the record of the payments.Authorize step.
	Authorize StepState `json:"authorize"`
	// Capture is the record of the payments.Capture step.
	Capture StepState `json:"capture"`
}

// CheckoutEvent is the JSON payload of every checkout.checkout.* event. It
// carries the full state after the change, not a delta, so a consumer that
// sees events out of order or twice can still converge on the latest state
// (design fact 9). Nil fields are sent as JSON null.
type CheckoutEvent struct {
	// ID is the checkout id in the canonical string form.
	ID string `json:"id"`
	// State is the saga state after the change.
	State State `json:"state"`
	// Steps is the record of each step after the change.
	Steps EventSteps `json:"steps"`
	// ClaimID is the claim id, or null.
	ClaimID *string `json:"claim_id"`
	// PaymentID is the payment id, or null.
	PaymentID *string `json:"payment_id"`
	// PatientPay is the copay in minor units, or null.
	PatientPay *int64 `json:"patient_pay"`
	// FailureReason is why the saga is compensating, or null.
	FailureReason *string `json:"failure_reason"`
}

// newEvent builds the event payload for the current state of co. It is called
// after the change is applied to co and before the transaction commits, so the
// event describes exactly what the row says.
func newEvent(co *Checkout) CheckoutEvent {
	return CheckoutEvent{
		ID:    co.ID.String(),
		State: co.State,
		Steps: EventSteps{
			Bill:      co.BillStep,
			Authorize: co.AuthorizeStep,
			Capture:   co.CaptureStep,
		},
		ClaimID:       co.ClaimID,
		PaymentID:     co.PaymentID,
		PatientPay:    co.PatientPay,
		FailureReason: co.FailureReason,
	}
}
