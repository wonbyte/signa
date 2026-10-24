// Package remittance implements plan-side settlement for the signa service. It
// records what the insurance plan pays on each claim and enforces the rules of
// spec/Remittance.tla: the settlement bound (S10), the reversal clearing rule
// (S10b) and append-only settlement lines (S2). It also projects the claims
// events into its own claim table, so it never reads the claims database.
// The rule IDs in the comments refer to spec/README.md.
package remittance

import (
	"errors"
	"time"
)

// Status is the state of a claim as the remittance service sees it. It mirrors
// the CHECK constraint on remit_claims.status. It is a separate type from
// claims.Status on purpose, so the remittance package never depends on the
// claims status values beyond the event payload.
type Status string

const (
	// StatusBilled means the plan owes money on the claim. Settlement lines may
	// be recorded while the claim is billed and settled stays within billed (S10).
	StatusBilled Status = "billed"

	// StatusReversed means the pharmacy cancelled the claim. No new settlement
	// lines are accepted, and the adjust job takes back what was paid (S10b).
	StatusReversed Status = "reversed"
)

// Reason strings for a rejected Result. They are part of the client-visible
// reply, so they must not change once clients depend on them.
const (
	// reasonNotFound means no claim has the id passed to RecordRemittance.
	reasonNotFound = "not_found"

	// reasonOverBilled means the new line would take settled above billed (S10).
	reasonOverBilled = "over_billed"

	// reasonClaimReversed means the claim is reversed, so the plan owes nothing
	// more on it (S10b).
	reasonClaimReversed = "claim_reversed"
)

// Topics of the events the remittance service publishes. They are the outbox
// topics, so consumers outside this service can subscribe by subject.
const (
	// TopicSettlementRecorded is published when RecordRemittance appends a line.
	TopicSettlementRecorded = "remittance.settlement.recorded"

	// TopicSettlementAdjusted is published when the adjust job appends the
	// negative line that takes back a reversed claim's settled amount (S10b).
	TopicSettlementAdjusted = "remittance.settlement.adjusted"
)

// Line is one append-only settlement row (S2). A positive Amount is money the
// plan paid. A negative Amount is an adjustment that took money back after a
// reversal. The rows are never changed or deleted once written.
type Line struct {
	// ID is the database identity of the row. Lines are listed in ID order.
	ID int64
	// ClaimID is the claim the line belongs to.
	ClaimID ClaimID
	// TxnID is the idempotency key of the RecordRemittance call that wrote the
	// line, or "adjust:<claim id>" for a line written by the adjust job.
	TxnID string
	// Amount is the signed amount in minor units. It is never zero.
	Amount int64
	// CreatedAt is the time the database wrote the row, from its own clock.
	CreatedAt time.Time
}

// Settlement is the state of one claim: what it was billed and what has been
// settled so far. Settled is the sum of Lines, so it is always consistent with
// the rows that back it.
type Settlement struct {
	// ClaimID is the claim the settlement describes.
	ClaimID ClaimID
	// MemberID is the member the claim was billed to.
	MemberID string
	// ServiceDate is the date of the fill.
	ServiceDate time.Time
	// Status is billed or reversed.
	Status Status
	// Billed is the plan's share of the claim in minor units (the plan_paid of
	// the claims event). Settled never exceeds it (S10).
	Billed int64
	// Settled is the sum of all line amounts, in minor units. It is zero for a
	// reversed claim once the adjust job has run (S10b).
	Settled int64
	// Lines are the settlement rows of the claim, in ID order.
	Lines []Line
}

var (
	// ErrNotFound means GetSettlement found no claim with the id. A rejected
	// RecordRemittance for an unknown claim is not this error. It is a Result
	// with Reason not_found.
	ErrNotFound = errors.New("remittance: claim not found")

	// ErrInvalidAmount means an amount was zero or negative where a positive
	// amount is required. The request is malformed, so nothing is claimed or
	// written for it.
	ErrInvalidAmount = errors.New("remittance: amount must be positive")
)

// Result is what RecordRemittance returns and what is stored for replay (S1).
//
// When Rejected is false, Settlement is the state of the claim after the line
// was written. When Rejected is true, Reason says why the call was refused and
// Settlement is the state of the claim at the time of the refusal, or nil when
// the claim does not exist. Reason is empty when Rejected is false.
//
// Result is stored as JSON under the idempotency key, so every field must
// round-trip through encoding/json. A replayed Result is equal in value to the
// first one, though time values may differ in location.
type Result struct {
	// Settlement is the claim state after the call, or nil for not_found.
	Settlement *Settlement
	// Rejected is true when a business rule refused the call. A rejected call
	// writes no settlement line.
	Rejected bool
	// Reason names the rule that refused the call. It is one of the reason*
	// constants and is empty when Rejected is false.
	Reason string
}

// SettlementEvent is the JSON payload of every remittance.settlement.* event.
// It carries the full state of the claim after the change, not a delta, so a
// consumer that sees events out of order or twice still converges (design fact
// 9, S6, S6b).
type SettlementEvent struct {
	// Op is "record" for RecordRemittance and "adjust" for the adjust job.
	Op string `json:"op"`
	// IdempotencyKey is the txn id of the line the event describes.
	IdempotencyKey string `json:"idempotency_key"`
	// ClaimID is the claim in the 8-4-4-4-12 form.
	ClaimID string `json:"claim_id"`
	// Amount is the signed amount of the line that was written.
	Amount int64 `json:"amount"`
	// Billed is the claim's billed amount after the change, in minor units.
	Billed int64 `json:"billed"`
	// Settled is the claim's settled amount after the change, in minor units.
	Settled int64 `json:"settled"`
	// Status is the claim status after the change.
	Status Status `json:"status"`
}
