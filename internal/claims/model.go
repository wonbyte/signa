package claims

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// This file holds the types and read helpers of the claims service: the claim
// and member rows, the eligibility and result values, and the lookups that
// Service and the server use. The business operations are in service.go.
//
// Rule IDs (C1 to C4, S1) refer to spec/README.md and spec/Claims.tla.

// Status is the state of a claim as stored in claims.status. The set is fixed
// by a CHECK constraint in the migration.
//
// A claim moves from paid to reversed. A rejected claim never changes state. A
// rejected row is written once and is a record of the attempt (C2).
type Status string

const (
	// StatusPaid means the plan adjudicated the fill and the split is in
	// PatientPay and PlanPaid (C1).
	StatusPaid Status = "paid"

	// StatusRejected means the plan refused the fill. The amounts are zero and
	// RejectReason says why (C2, C3).
	StatusRejected Status = "rejected"

	// StatusReversed means a paid claim was cancelled by a B2. The amounts are
	// zero again and ReversedAt and ReverseKey are set (C3).
	StatusReversed Status = "reversed"
)

var (
	// ErrClaimNotFound is returned by GetClaim when no claim has the given id.
	ErrClaimNotFound = errors.New("claims: claim not found")

	// ErrInvalidRequest is returned, wrapped with the detail, when a request
	// fails validation. It is a Go error, not a rejection, because the request
	// itself is malformed. Nothing is claimed or written for it.
	ErrInvalidRequest = errors.New("claims: invalid request")
)

// Claim is one row of the claims table. Amounts are integer minor units.
//
// The row is the current state. PatientPay and PlanPaid are fixed when the
// claim is paid and zeroed when it is reversed (C3). BillKey and ReverseKey are
// the idempotency keys of the B1 and B2 that produced the state, which ties the
// row to the audit trail.
type Claim struct {
	// ID is the claim id, the primary key.
	ID ClaimID
	// MemberID is the member the fill was billed to.
	MemberID string
	// NDC is the National Drug Code of the dispensed drug.
	NDC string
	// Quantity is the number of units dispensed. It is always positive.
	Quantity int32
	// ServiceDate is the date of the fill. It is a date only, stored at UTC
	// midnight.
	ServiceDate time.Time
	// IngredientCost is the full price of the fill in minor units (C1).
	IngredientCost int64
	// Status is paid, rejected or reversed.
	Status Status
	// RejectReason is the reason for a rejected claim and is empty otherwise.
	RejectReason string
	// PatientPay is the part of the cost the patient pays, up to the copay (C1).
	PatientPay int64
	// PlanPaid is the part of the cost the plan pays. For a paid claim,
	// PatientPay + PlanPaid = IngredientCost (C1).
	PlanPaid int64
	// BillKey is the idempotency key of the B1 that created the claim.
	BillKey string
	// ReverseKey is the idempotency key of the B2 that reversed the claim. It is
	// empty unless Status is reversed.
	ReverseKey string
	// SubmittedAt is when the claim row was written.
	SubmittedAt time.Time
	// ReversedAt is when the claim was reversed. It is nil unless Status is
	// reversed.
	ReversedAt *time.Time
}

// Member is one row of the members table. It is the coverage the eligibility
// check (E1) reads.
type Member struct {
	// MemberID is the member's id, the primary key.
	MemberID string
	// PlanID is the plan the member is covered by.
	PlanID string
	// Active is false when the member has been deactivated. An inactive member
	// is never covered.
	Active bool
	// Copay is the member's copay in minor units. The patient pays up to this on
	// each fill (C1).
	Copay int64
	// CoverageStart is the first date covered, at UTC midnight.
	CoverageStart time.Time
	// CoverageEnd is the last date covered, at UTC midnight. Nil means the
	// coverage is open ended.
	CoverageEnd *time.Time
}

// Eligibility is the answer to E1, the eligibility check.
//
// When Covered is false, Reason is one of "member_not_found", "member_inactive"
// or "outside_coverage". When Covered is true, Reason is empty. PlanID and Copay
// are filled whenever the member exists, so the caller can show them even when
// the member is not covered.
type Eligibility struct {
	// Covered is true when the member is active and the date is inside coverage.
	Covered bool
	// Reason says why the member is not covered. It is empty when Covered is true.
	Reason string
	// PlanID is the member's plan. It is empty when the member does not exist.
	PlanID string
	// Copay is the member's copay in minor units. It is zero when the member does
	// not exist.
	Copay int64
}

// Result is returned by Bill and Reverse, and it is stored under the
// idempotency key so a retry gets the same answer (S1).
//
// Rejected is true when a business rule refused the operation. Reason then
// names the rule. Claim is the claim row the operation acted on or refused. It
// is nil only when Reason is "not_found" (Reverse of an unknown id), or when a
// Bill is refused with "member_not_found", because the claims table has a
// foreign key to members and no row can be written for an unknown member.
type Result struct {
	// Claim is the claim the operation acted on or refused. It is nil in the
	// cases described on Result.
	Claim *Claim
	// Rejected is true when the operation was refused. A rejected Bill still
	// writes a rejected row, except for member_not_found.
	Rejected bool
	// Reason names the rule that refused the operation. It is empty when
	// Rejected is false.
	Reason string
}

// BillRequest is the input of Bill (B1).
type BillRequest struct {
	// MemberID is the member the fill is billed to. It must be non-empty.
	MemberID string
	// NDC is the National Drug Code. It must be non-empty.
	NDC string
	// Quantity is the number of units. It must be positive.
	Quantity int32
	// ServiceDate is the date of the fill. Only the calendar date is used. It
	// must not be the zero time.
	ServiceDate time.Time
	// IngredientCost is the full price in minor units. It must be positive.
	IngredientCost int64
}

// DBTX is the read and write surface shared by *pgxpool.Pool, *pgx.Conn and
// pgx.Tx. Read-only helpers take a DBTX, so the same code runs against a pool
// outside a transaction or against a transaction inside one.
//
// It is the same interface as internal/payments/ledger.go. It is declared here
// rather than imported, so the claims package does not depend on payments.
type DBTX interface {
	// Exec runs a statement that returns no rows and reports the command tag.
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	// Query runs a statement that returns rows. The caller must close the rows.
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	// QueryRow runs a statement that returns at most one row.
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// selectClaimColumns lists the columns read for a Claim, in the order scanClaim
// expects them. Every claim read uses this list, so the column order is kept in
// one place.
const selectClaimColumns = `id, member_id, ndc, quantity, service_date,
       ingredient_cost_minor, status, reject_reason, patient_pay_minor,
       plan_paid_minor, bill_key, reverse_key, submitted_at, reversed_at`

// selectClaimSQL reads one claim by id. lockClaimSQL is the same read with a row
// lock, used by Reverse so two B2s on one claim cannot both succeed.
const (
	selectClaimSQL = `SELECT ` + selectClaimColumns + `
  FROM claims
 WHERE id = $1`

	lockClaimSQL = selectClaimSQL + `
   FOR UPDATE`
)

// selectMemberSQL reads one member row. lockMemberSQL is the same read with a
// FOR SHARE lock, used by Bill (C2, see lockMember).
const (
	selectMemberSQL = `SELECT member_id, plan_id, active, copay_minor,
       coverage_start, coverage_end
  FROM members
 WHERE member_id = $1`

	lockMemberSQL = selectMemberSQL + `
   FOR SHARE`
)

// GetClaim reads one claim by id from db, which may be the pool or a transaction.
// It returns ErrClaimNotFound when no row has the id. Any other failure is
// returned wrapped.
func GetClaim(ctx context.Context, db DBTX, id ClaimID) (*Claim, error) {
	row := db.QueryRow(ctx, selectClaimSQL, [16]byte(id))
	c, err := scanClaim(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrClaimNotFound
		}
		return nil, fmt.Errorf("claims.GetClaim: %w", err)
	}
	return c, nil
}

// lockClaim reads one claim with FOR UPDATE inside tx. The row stays locked until
// tx ends, so no other writer can change it between the status check and the
// update in Reverse. It returns ErrClaimNotFound when no row has the id.
func lockClaim(ctx context.Context, tx pgx.Tx, id ClaimID) (*Claim, error) {
	row := tx.QueryRow(ctx, lockClaimSQL, [16]byte(id))
	c, err := scanClaim(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrClaimNotFound
		}
		return nil, fmt.Errorf("claims.lockClaim: %w", err)
	}
	return c, nil
}

// GetMember reads one member from db, which may be the pool or a transaction. It
// returns (nil, nil) when no member has the id. That is not an error here,
// because an unknown member is a normal eligibility answer, not a failure.
func GetMember(ctx context.Context, db DBTX, memberID string) (*Member, error) {
	row := db.QueryRow(ctx, selectMemberSQL, memberID)
	m, err := scanMember(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("claims.GetMember: %w", err)
	}
	return m, nil
}

// lockMember reads one member with FOR SHARE inside tx. It returns (nil, nil) when
// the member does not exist.
//
// The lock is shared, so many Bills for the same member run at once, but a
// coverage change (an UPDATE on the member row, which takes FOR NO KEY UPDATE)
// waits for them. That is why Bill can trust the eligibility it read: coverage
// cannot change between the check and the INSERT of the claim (C2).
func lockMember(ctx context.Context, tx pgx.Tx, memberID string) (*Member, error) {
	row := tx.QueryRow(ctx, lockMemberSQL, memberID)
	m, err := scanMember(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("claims.lockMember: %w", err)
	}
	return m, nil
}

// scanClaim reads one row in selectClaimColumns order into a Claim. Nullable
// columns are scanned into pointers and then copied into the plain fields, so a
// NULL becomes the zero value. The ID is scanned as a raw [16]byte, the form pgx
// uses for a uuid column.
func scanClaim(row pgx.Row) (*Claim, error) {
	var (
		id           [16]byte
		c            Claim
		status       string
		rejectReason *string
		reverseKey   *string
		serviceDate  time.Time
		quantity     int32
	)
	err := row.Scan(
		&id,
		&c.MemberID,
		&c.NDC,
		&quantity,
		&serviceDate,
		&c.IngredientCost,
		&status,
		&rejectReason,
		&c.PatientPay,
		&c.PlanPaid,
		&c.BillKey,
		&reverseKey,
		&c.SubmittedAt,
		&c.ReversedAt,
	)
	if err != nil {
		return nil, err
	}
	c.ID = ClaimID(id)
	c.Quantity = quantity
	c.ServiceDate = serviceDate
	c.Status = Status(status)
	if rejectReason != nil {
		c.RejectReason = *rejectReason
	}
	if reverseKey != nil {
		c.ReverseKey = *reverseKey
	}
	return &c, nil
}

// scanMember reads one row of selectMemberSQL into a Member. CoverageEnd is
// scanned into a pointer, so a NULL end (open ended coverage) stays nil.
func scanMember(row pgx.Row) (*Member, error) {
	var m Member
	err := row.Scan(
		&m.MemberID,
		&m.PlanID,
		&m.Active,
		&m.Copay,
		&m.CoverageStart,
		&m.CoverageEnd,
	)
	if err != nil {
		return nil, err
	}
	return &m, nil
}

// dateOnly returns the calendar date of t as a time at UTC midnight. Date
// comparisons in this package use this form, so a timestamp with a time of day
// or another zone compares by its date only, never by its instant (E1).
func dateOnly(t time.Time) time.Time {
	y, m, d := t.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}
