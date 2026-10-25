package claims

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/idempotency"
	"github.com/wonbyte/signa/internal/outbox"
)

// This file implements the claims operations: Bill (B1), Reverse (B2) and the
// eligibility check (E1). Bill and Reverse each run as one Postgres transaction
// that does, in order:
//
//  1. Claims the client idempotency key (rule S1, design fact 1).
//  2. If the key already finished, replays the stored Result and does no work.
//  3. Otherwise locks the rows it decides on, checks the business rules in Go,
//     and writes the claim row.
//  4. Enqueues the outbox event for the change, in the same transaction (design
//     fact 3, S5).
//  5. Stores the Result under the key, so a retry gets the same answer, also when
//     the answer is a rejection (design fact 2).
//  6. Commits. The claim row, the event and the stored reply commit or roll back
//     together.
//
// This is the same shape as internal/payments/service.go. The difference is that
// claims has no ledger, so the claim row is the whole state change.

// Reason strings for a rejected Result and for an Eligibility. They are part of
// the client-visible reply, so they must not change once clients depend on them.
const (
	// reasonMemberNotFound means no member row has the member id (E1).
	reasonMemberNotFound = "member_not_found"

	// reasonMemberInactive means the member row has active = false (E1, C2).
	reasonMemberInactive = "member_inactive"

	// reasonOutsideCoverage means the service date is not inside the member's
	// coverage window (E1, C2).
	reasonOutsideCoverage = "outside_coverage"

	// reasonDuplicateFill means a paid claim already exists for the same member,
	// drug and date, so a second paid claim would be a double payment (C4).
	reasonDuplicateFill = "duplicate_fill"

	// reasonWrongStatus means the claim is not in a status that allows the
	// operation, for example reversing a claim that is not paid (C3).
	reasonWrongStatus = "wrong_status"

	// reasonNotFound means no claim has the id passed to Reverse.
	reasonNotFound = "not_found"
)

// Topics of the events the claims service publishes. The subject is
// claims.claim.<op>. Consumers subscribe to claims.claim.> for all of them.
const (
	// TopicClaimPaid is published when a Bill creates a paid claim.
	TopicClaimPaid = "claims.claim.paid"

	// TopicClaimRejected is published when a Bill writes a rejected claim row
	// (not covered, or duplicate fill).
	TopicClaimRejected = "claims.claim.rejected"

	// TopicClaimReversed is published when a Reverse flips a paid claim to
	// reversed.
	TopicClaimReversed = "claims.claim.reversed"
)

// ClaimEvent is the JSON payload of every claims.claim.* event. It carries the
// full state of the claim after the change, not a delta, so a consumer that sees
// events out of order or twice still converges on the latest state (design fact
// 9, S6, S6b).
type ClaimEvent struct {
	// Op is "bill" or "reverse".
	Op string `json:"op"`
	// IdempotencyKey is the client key of the request that made the change. It
	// equals the bill_key or reverse_key of the claim row.
	IdempotencyKey string `json:"idempotency_key"`
	// ClaimID is the claim the event is about, in the 8-4-4-4-12 form.
	ClaimID string `json:"claim_id"`
	// MemberID is the member the fill was billed to.
	MemberID string `json:"member_id"`
	// NDC is the National Drug Code of the fill.
	NDC string `json:"ndc"`
	// Quantity is the number of units dispensed.
	Quantity int32 `json:"quantity"`
	// ServiceDate is the date of the fill, as YYYY-MM-DD.
	ServiceDate string `json:"service_date"`
	// Cost is the ingredient cost in minor units.
	Cost int64 `json:"cost"`
	// Status is paid, rejected or reversed.
	Status Status `json:"status"`
	// RejectReason is set for a rejected claim and empty otherwise.
	RejectReason string `json:"reject_reason,omitempty"`
	// PatientPay is the patient's share in minor units. Zero unless paid.
	PatientPay int64 `json:"patient_pay"`
	// PlanPaid is the plan's share in minor units. Zero unless paid.
	PlanPaid int64 `json:"plan_paid"`
}

// insertClaimSQL writes one claim row and returns it in selectClaimColumns order,
// so the Result is built from the row the database stored, including
// submitted_at. The DB CHECK constraints keep the row consistent: claims_split_chk
// (C1), claims_unpaid_zero_chk (C3), claims_rejected_chk. A paid insert that
// collides with the partial unique index fails with SQLSTATE 23505 (C4).
const insertClaimSQL = `INSERT INTO claims (id, member_id, ndc, quantity, service_date,
       ingredient_cost_minor, status, reject_reason, patient_pay_minor,
       plan_paid_minor, bill_key)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
RETURNING ` + selectClaimColumns

// reverseSQL flips a paid claim to reversed and zeroes the split (C3). The WHERE
// clause repeats the status guard, so a claim that is no longer paid is not
// changed even if the Go check were wrong. The caller already holds the row lock
// from lockClaim, so RowsAffected is 1 in every path that reaches here.
//
// reversed_at uses now() from Postgres (design fact 7), so the timestamp is set
// by the same clock as the rest of the database.
const reverseSQL = `UPDATE claims
   SET status            = 'reversed',
       patient_pay_minor = 0,
       plan_paid_minor   = 0,
       reverse_key       = $2,
       reversed_at       = now()
 WHERE id = $1
   AND status = 'paid'`

// Service runs the claims operations against one pgxpool.Pool.
//
// keyTTL is how long a finished idempotency key is kept. A retry after the key
// expires is treated as a new request.
type Service struct {
	// pool is the connection pool that every operation begins a transaction on.
	pool *pgxpool.Pool
	// keyTTL is passed to idempotency.Claim. It must be positive.
	keyTTL time.Duration
}

// NewService returns a Service that runs its operations on pool and keeps
// finished idempotency keys for keyTTL. The pool is not closed by the Service;
// the caller owns it.
func NewService(pool *pgxpool.Pool, keyTTL time.Duration) *Service {
	return &Service{pool: pool, keyTTL: keyTTL}
}

// CheckEligibility answers E1: is memberID covered on serviceDate? It is
// read-only and takes no idempotency key, so a retry is always safe.
//
// The member is covered when the row exists, active is true, and the service
// date falls inside [coverage_start, coverage_end]. A NULL coverage_end is open
// ended. Dates are compared as calendar dates, not instants (see dateOnly).
//
// It returns ErrInvalidRequest (wrapped) for an empty member id or a zero date.
// An unknown member is not an error: it is Eligibility{Covered: false, Reason:
// "member_not_found"}.
func (s *Service) CheckEligibility(ctx context.Context, memberID string, serviceDate time.Time) (Eligibility, error) {
	if memberID == "" {
		return Eligibility{}, fmt.Errorf("claims.Service.CheckEligibility: %w: member id is empty", ErrInvalidRequest)
	}
	if serviceDate.IsZero() {
		return Eligibility{}, fmt.Errorf("claims.Service.CheckEligibility: %w: service date is zero", ErrInvalidRequest)
	}

	// The pool is a DBTX, so this read runs outside any transaction. No lock is
	// taken: E1 is a snapshot answer, and Bill re-checks under its own lock.
	m, err := GetMember(ctx, s.pool, memberID)
	if err != nil {
		return Eligibility{}, fmt.Errorf("claims.Service.CheckEligibility: %w", err)
	}
	return evaluateEligibility(m, dateOnly(serviceDate)), nil
}

// Bill runs B1: it adjudicates one fill for req.MemberID and returns the result.
// idemKey is the client idempotency key.
//
// The outcome is one of three:
//
//   - paid: the member is covered and no paid claim exists for the same fill.
//     PatientPay is min(cost, copay) and PlanPaid is the rest (C1).
//   - rejected with a reason from the eligibility check (member_inactive,
//     outside_coverage): a rejected row is written with zero amounts (C2, C3).
//   - rejected with duplicate_fill: a paid claim for the same member, drug and
//     date already exists (C4). A rejected row is written to record the attempt.
//
// A retry with the same key returns the stored Result and writes nothing (S1). A
// key reused with a different request returns ErrRequestMismatch.
//
// It returns ErrInvalidRequest (wrapped with the detail) for a malformed request.
// Nothing is claimed for it. It never returns a business refusal as an error.
func (s *Service) Bill(ctx context.Context, idemKey string, req BillRequest) (Result, error) {
	if err := validateBill(idemKey, req); err != nil {
		return Result{}, err
	}

	// Normalize the date before it is hashed or stored, so two requests on the
	// same calendar day with different times of day are the same request.
	serviceDate := dateOnly(req.ServiceDate)
	hash := billHash(req.MemberID, req.NDC, req.Quantity, serviceDate, req.IngredientCost)

	// Two attempts at most. The first can lose a race on claims_bill_key_idx when
	// the idempotency row was swept and a second request with the same key runs
	// at the same moment (see errBillKeyRace). The loser rolled back, so the
	// second attempt finds the winner's committed claim and replays it. A second
	// race is not possible: the winner's row is committed by then.
	var res Result
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		res, err = s.runOperation(ctx, "bill", idemKey, hash, func(tx pgx.Tx) (Result, bool, error) {
			return billWork(ctx, tx, idemKey, req, serviceDate)
		})
		if !errors.Is(err, errBillKeyRace) {
			break
		}
	}
	return res, err
}

// Reverse runs B2: it cancels the paid claim id. idemKey is the client
// idempotency key.
//
// The outcome is one of three:
//
//   - reversed: the claim was paid. It becomes reversed, the split is zeroed
//     (C3), and reversed_at and reverse_key are set.
//   - rejected with wrong_status: the claim is not paid (already reversed, or
//     rejected). Nothing changes and no event is published (C3).
//   - rejected with not_found: no claim has the id. Claim is nil.
//
// A retry with the same key returns the stored Result (S1).
//
// It returns ErrInvalidRequest for an empty idempotency key. Infrastructure
// failures and a key reused with a different request are returned as errors.
func (s *Service) Reverse(ctx context.Context, idemKey string, id ClaimID) (Result, error) {
	if idemKey == "" {
		return Result{}, fmt.Errorf("claims.Service.Reverse: %w: idempotency key is empty", ErrInvalidRequest)
	}

	// The hash covers the operation name and the claim id, so the same key cannot
	// be used to bill and then reverse.
	hash := idempotency.HashRequest([]byte("reverse"), id[:])

	return s.runOperation(ctx, "reverse", idemKey, hash, func(tx pgx.Tx) (Result, bool, error) {
		return reverseWork(ctx, tx, idemKey, id)
	})
}

// validateBill checks the fields of a Bill request before any database work.
// Each check returns ErrInvalidRequest wrapped with the field name, so the caller
// can log what was wrong. The checks run in a fixed order and the first failure
// is returned.
func validateBill(idemKey string, req BillRequest) error {
	switch {
	case idemKey == "":
		return fmt.Errorf("claims.Service.Bill: %w: idempotency key is empty", ErrInvalidRequest)
	case req.MemberID == "":
		return fmt.Errorf("claims.Service.Bill: %w: member id is empty", ErrInvalidRequest)
	case req.NDC == "":
		return fmt.Errorf("claims.Service.Bill: %w: ndc is empty", ErrInvalidRequest)
	case req.Quantity <= 0:
		return fmt.Errorf("claims.Service.Bill: %w: quantity must be positive, got %d", ErrInvalidRequest, req.Quantity)
	case req.IngredientCost <= 0:
		return fmt.Errorf("claims.Service.Bill: %w: ingredient cost must be positive, got %d", ErrInvalidRequest, req.IngredientCost)
	case req.ServiceDate.IsZero():
		return fmt.Errorf("claims.Service.Bill: %w: service date is zero", ErrInvalidRequest)
	}
	return nil
}

// billHash builds the idempotency request hash for a Bill. It covers every field
// that changes the answer: the operation name, the member, the drug, the
// quantity, the calendar date and the cost. The quantity is 4 bytes and the cost
// is 8 bytes, both big-endian, so the encoding is fixed and does not depend on the
// platform. The date is written as YYYY-MM-DD, so it is the same text whatever
// time of day the caller sent.
func billHash(memberID, ndc string, quantity int32, serviceDate time.Time, cost int64) []byte {
	var q [4]byte
	binary.BigEndian.PutUint32(q[:], uint32(quantity))
	var c [8]byte
	binary.BigEndian.PutUint64(c[:], uint64(cost))
	return idempotency.HashRequest(
		[]byte("bill"),
		[]byte(memberID),
		[]byte(ndc),
		q[:],
		[]byte(serviceDate.Format(time.DateOnly)),
		c[:],
	)
}

// billWork is the body of Bill, run inside the transaction after the key is
// claimed. serviceDate is already normalized to UTC midnight. The bool result is
// true when the Result is new work whose event must be published; it is false for
// a Result that only reports an earlier claim.
//
// Durable half of S1. The idempotency row is gone after key-ttl, but claims.bill_key
// is not, and claims_bill_key_idx makes it unique. So, on a key with no stored
// reply, billWork first looks for a claim with bill_key = idemKey. If one exists
// the request is a retry whose key row was swept (the checkout saga re-sends
// "<checkout id>:bill" to pin the outcome of a lost reply, possibly days later).
// billWork then does no new work and publishes no event: it answers with that
// claim (paid or reversed: ok; rejected: rejected with the stored reason), and
// runOperation stores the reply under the key as usual. Without this, the retry
// would bill again, hit duplicate_fill against its own earlier paid claim, and
// the saga would reverse the rejected row while the first claim stayed paid.
//
// The member row is locked FOR SHARE before the eligibility check, so the
// coverage the check reads cannot change before the claim row is written (C2).
// The lock is shared, so concurrent Bills for one member do not wait for each
// other.
//
// A member that does not exist cannot have a claim row, because claims.member_id
// is a foreign key to members. That refusal returns Claim nil and writes nothing,
// so it has no bill_key row to find and is decided again after the key expires.
func billWork(ctx context.Context, tx pgx.Tx, idemKey string, req BillRequest, serviceDate time.Time) (Result, bool, error) {
	prior, err := findClaimByBillKey(ctx, tx, idemKey)
	if err != nil {
		return Result{}, false, fmt.Errorf("claims.Service.Bill: look up bill key: %w", err)
	}
	if prior != nil {
		// The same key must mean the same request. The idempotency hash proves that
		// while the key row lives; after the sweep the claim row is the only record,
		// so compare its fields. A different request is a client bug (S1).
		if prior.MemberID != req.MemberID || prior.NDC != req.NDC || prior.Quantity != req.Quantity ||
			!dateOnly(prior.ServiceDate).Equal(serviceDate) || prior.IngredientCost != req.IngredientCost {
			return Result{}, false, fmt.Errorf("claims.Service.Bill: key %q: %w", idemKey, idempotency.ErrRequestMismatch)
		}
		if prior.Status == StatusRejected {
			return Result{Claim: prior, Rejected: true, Reason: prior.RejectReason}, false, nil
		}
		// paid, or reversed since: the Bill itself succeeded, so the reply is ok.
		return Result{Claim: prior}, false, nil
	}

	m, err := lockMember(ctx, tx, req.MemberID)
	if err != nil {
		return Result{}, false, fmt.Errorf("claims.Service.Bill: lock member: %w", err)
	}

	// Decide eligibility on the locked row (C2). A nil member means the id is
	// unknown, which is refused with no row written (see above).
	el := evaluateEligibility(m, serviceDate)
	if !el.Covered {
		if m == nil {
			return Result{Rejected: true, Reason: el.Reason}, true, nil
		}
		// C2: the refusal is recorded as a rejected row, so the attempt is
		// visible. The DB CHECKs force the amounts to zero (C3).
		row, err := insertRejected(ctx, tx, idemKey, req, serviceDate, el.Reason)
		if err != nil {
			return Result{}, false, billInsertError("insert rejected claim", err)
		}
		return Result{Claim: row, Rejected: true, Reason: el.Reason}, true, nil
	}

	// C1: the patient pays up to the copay, the plan pays the rest. Both are
	// integer minor units, so the split sums to the cost exactly.
	patientPay := min(req.IngredientCost, m.Copay)
	planPaid := req.IngredientCost - patientPay

	id, err := NewClaimID()
	if err != nil {
		return Result{}, false, fmt.Errorf("claims.Service.Bill: new id: %w", err)
	}
	// BillKey is the request's own key on every insert path, including the
	// rejected rows below, so claims_bill_key_idx can find any outcome of this key.
	paid := &Claim{
		ID:             id,
		MemberID:       req.MemberID,
		NDC:            req.NDC,
		Quantity:       req.Quantity,
		ServiceDate:    serviceDate,
		IngredientCost: req.IngredientCost,
		Status:         StatusPaid,
		PatientPay:     patientPay,
		PlanPaid:       planPaid,
		BillKey:        idemKey,
	}

	row, err := insertPaidInSavepoint(ctx, tx, paid)
	if err == nil {
		return Result{Claim: row}, true, nil
	}
	if !isDuplicateFill(err) {
		return Result{}, false, billInsertError("insert paid claim", err)
	}

	// C4: a paid claim for this fill already exists. The savepoint rolled back the
	// failed insert, so tx is usable again. The attempt is recorded as a rejected
	// row, so the duplicate is visible in the table and in the reply. Its bill_key
	// is again the request's key, so a late retry finds this rejected row.
	row, err = insertRejected(ctx, tx, idemKey, req, serviceDate, reasonDuplicateFill)
	if err != nil {
		return Result{}, false, billInsertError("insert duplicate claim", err)
	}
	return Result{Claim: row, Rejected: true, Reason: reasonDuplicateFill}, true, nil
}

// errBillKeyRace means an insert into claims lost a race on claims_bill_key_idx:
// another transaction committed a claim with the same bill_key after this one
// looked and found none. It can only happen when the idempotency row for the key
// was swept and two requests with that key ran together. Bill retries the
// transaction once, and the retry replays the winner's claim.
var errBillKeyRace = errors.New("claims: bill key already has a claim")

// billInsertError wraps err from an insert in billWork. A unique violation on
// claims_bill_key_idx becomes errBillKeyRace so Bill can retry; any other error
// is a plain failure. what names the insert for the message.
func billInsertError(what string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "claims_bill_key_idx" {
		return fmt.Errorf("claims.Service.Bill: %s: %w", what, errBillKeyRace)
	}
	return fmt.Errorf("claims.Service.Bill: %s: %w", what, err)
}

// findClaimByBillKey returns the claim whose bill_key is key, or (nil, nil) when
// there is none. The unique index claims_bill_key_idx means there is at most one.
func findClaimByBillKey(ctx context.Context, tx pgx.Tx, key string) (*Claim, error) {
	c, err := scanClaim(tx.QueryRow(ctx, selectClaimByBillKeySQL, key))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("claims.findClaimByBillKey: %w", err)
	}
	return c, nil
}

// selectClaimByBillKeySQL reads the claim that a Bill key produced. It runs in the
// Bill transaction under READ COMMITTED, so it sees any claim committed before
// the statement starts.
const selectClaimByBillKeySQL = `SELECT ` + selectClaimColumns + `
  FROM claims
 WHERE bill_key = $1`

// insertRejected writes a rejected claim row for a Bill that was refused for
// reason. The row gets a fresh id, because the attempt is a new claim record that
// has no paid claim behind it. Its amounts are zero, which the DB enforces (C3).
func insertRejected(ctx context.Context, tx pgx.Tx, idemKey string, req BillRequest, serviceDate time.Time, reason string) (*Claim, error) {
	id, err := NewClaimID()
	if err != nil {
		return nil, fmt.Errorf("claims.insertRejected: new id: %w", err)
	}
	return insertClaim(ctx, tx, &Claim{
		ID:             id,
		MemberID:       req.MemberID,
		NDC:            req.NDC,
		Quantity:       req.Quantity,
		ServiceDate:    serviceDate,
		IngredientCost: req.IngredientCost,
		Status:         StatusRejected,
		RejectReason:   reason,
		BillKey:        idemKey,
	})
}

// reverseWork is the body of Reverse, run inside the transaction after the key is
// claimed.
//
// The claim row is locked FOR UPDATE first. Two B2s for the same claim
// therefore run one after the other, and the second one sees the reversed status
// and gets wrong_status. This is the same guard as the status check in the UPDATE
// WHERE clause, applied on the locked row (C3).
func reverseWork(ctx context.Context, tx pgx.Tx, idemKey string, id ClaimID) (Result, bool, error) {
	c, err := lockClaim(ctx, tx, id)
	if err != nil {
		if errors.Is(err, ErrClaimNotFound) {
			return Result{Rejected: true, Reason: reasonNotFound}, true, nil
		}
		return Result{}, false, fmt.Errorf("claims.Service.Reverse: lock claim: %w", err)
	}

	// C3: only a paid claim can be reversed. A reversed or rejected claim owes
	// nothing and is left as it is. The current row is returned as the answer.
	if c.Status != StatusPaid {
		return Result{Claim: c, Rejected: true, Reason: reasonWrongStatus}, true, nil
	}

	tag, err := tx.Exec(ctx, reverseSQL, [16]byte(id), idemKey)
	if err != nil {
		return Result{}, false, fmt.Errorf("claims.Service.Reverse: update: %w", err)
	}
	// The row is locked and was paid when read, so the UPDATE must match it. Any
	// other count means the lock or the guard is broken, and that is an error,
	// not a silent no-op.
	if n := tag.RowsAffected(); n != 1 {
		return Result{}, false, fmt.Errorf("claims.Service.Reverse: expected 1 row updated, got %d", n)
	}

	// Read the row back inside the same transaction, so the Result shows the
	// reversed_at that Postgres stored, not a value guessed in Go.
	updated, err := GetClaim(ctx, tx, id)
	if err != nil {
		return Result{}, false, fmt.Errorf("claims.Service.Reverse: reload claim: %w", err)
	}
	return Result{Claim: updated}, true, nil
}

// insertClaim writes one claim row inside tx and returns the stored row. Empty
// RejectReason becomes NULL, which is what the claims_rejected_chk constraint
// expects for a paid claim.
func insertClaim(ctx context.Context, tx pgx.Tx, c *Claim) (*Claim, error) {
	// A nil interface is sent as SQL NULL. A paid row has no reject reason.
	var reason any
	if c.RejectReason != "" {
		reason = c.RejectReason
	}
	row := tx.QueryRow(ctx, insertClaimSQL,
		[16]byte(c.ID),
		c.MemberID,
		c.NDC,
		c.Quantity,
		c.ServiceDate,
		c.IngredientCost,
		string(c.Status),
		reason,
		c.PatientPay,
		c.PlanPaid,
		c.BillKey,
	)
	stored, err := scanClaim(row)
	if err != nil {
		return nil, fmt.Errorf("claims.insertClaim: %w", err)
	}
	return stored, nil
}

// insertPaidInSavepoint writes a paid claim inside a savepoint. pgx implements
// Begin on a transaction as SAVEPOINT, and Rollback as ROLLBACK TO SAVEPOINT.
//
// The savepoint is needed because a failed INSERT aborts the whole PostgreSQL
// transaction. Without it, the duplicate fill (23505) would leave tx unusable,
// and the rejected row that follows could not be written. Rolling back to the
// savepoint undoes only the failed insert and leaves the claim and the key
// claim in place.
func insertPaidInSavepoint(ctx context.Context, tx pgx.Tx, c *Claim) (*Claim, error) {
	sp, err := tx.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("claims.insertPaidInSavepoint: begin savepoint: %w", err)
	}

	row, err := insertClaim(ctx, sp, c)
	if err != nil {
		// Roll back to the savepoint, so the outer transaction can continue. The
		// original error is what the caller checks, so it is returned, not the
		// rollback result.
		if rerr := sp.Rollback(ctx); rerr != nil {
			return nil, fmt.Errorf("claims.insertPaidInSavepoint: rollback savepoint after %v: %w", err, rerr)
		}
		return nil, err
	}

	// Release the savepoint on success. The insert stays in the transaction.
	if err := sp.Commit(ctx); err != nil {
		return nil, fmt.Errorf("claims.insertPaidInSavepoint: release savepoint: %w", err)
	}
	return row, nil
}

// isDuplicateFill reports whether err is the unique violation of the C4 index.
// It checks both the SQLSTATE (23505, unique_violation) and the constraint name,
// so an unrelated unique violation is not mistaken for a duplicate fill.
func isDuplicateFill(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == "23505" && pgErr.ConstraintName == "claims_one_paid_per_fill_idx"
}

// evaluateEligibility applies the E1 rule to a member row. m is nil when the
// member does not exist. serviceDate must already be at UTC midnight (dateOnly).
//
// The checks run in this order, so the most basic reason wins:
//
//  1. The member must exist (member_not_found).
//  2. The member must be active (member_inactive).
//  3. The date must be inside coverage (outside_coverage). Both ends are
//     inclusive, and a NULL end is open ended.
func evaluateEligibility(m *Member, serviceDate time.Time) Eligibility {
	if m == nil {
		return Eligibility{Covered: false, Reason: reasonMemberNotFound}
	}

	// PlanID and Copay are returned even when not covered, so a caller can show
	// them. They carry no coverage meaning on their own.
	out := Eligibility{PlanID: m.PlanID, Copay: m.Copay}
	if !m.Active {
		out.Reason = reasonMemberInactive
		return out
	}

	// Compare calendar dates. Both sides are at UTC midnight, so the comparison
	// is between dates and a time of day in the input cannot change the answer.
	if serviceDate.Before(dateOnly(m.CoverageStart)) {
		out.Reason = reasonOutsideCoverage
		return out
	}
	if m.CoverageEnd != nil && serviceDate.After(dateOnly(*m.CoverageEnd)) {
		out.Reason = reasonOutsideCoverage
		return out
	}

	out.Covered = true
	return out
}

// eventTopic picks the outbox topic for a finished operation, or "" when the
// operation changed nothing and must publish nothing (S5).
//
// A paid Bill publishes TopicClaimPaid and a Reverse publishes TopicClaimReversed.
// A rejected Bill wrote a rejected row, so it publishes TopicClaimRejected. A
// Reverse refused with wrong_status or not_found changed nothing, and a Result
// with no claim (member_not_found) has no claim to describe, so neither publishes.
func eventTopic(op string, res Result) string {
	if res.Claim == nil {
		return ""
	}
	if res.Rejected {
		if res.Reason == reasonWrongStatus {
			return ""
		}
		return TopicClaimRejected
	}
	switch op {
	case "bill":
		return TopicClaimPaid
	case "reverse":
		return TopicClaimReversed
	default:
		return ""
	}
}

// enqueueClaimEvent writes one outbox row for a claim change, inside the same
// transaction as the change (design fact 3, S5). If the transaction rolls back,
// the event goes with it. The publisher sends it later (S6). The aggregate id is
// the claim id, so all events of one claim share an aggregate.
func enqueueClaimEvent(ctx context.Context, tx pgx.Tx, topic, op, idemKey string, c *Claim) error {
	ev := ClaimEvent{
		Op:             op,
		IdempotencyKey: idemKey,
		ClaimID:        c.ID.String(),
		MemberID:       c.MemberID,
		NDC:            c.NDC,
		Quantity:       c.Quantity,
		ServiceDate:    c.ServiceDate.Format(time.DateOnly),
		Cost:           c.IngredientCost,
		Status:         c.Status,
		RejectReason:   c.RejectReason,
		PatientPay:     c.PatientPay,
		PlanPaid:       c.PlanPaid,
	}
	body, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("claims: encode event: %w", err)
	}
	if _, err := outbox.Enqueue(ctx, tx, outbox.Event{
		Topic:       topic,
		AggregateID: ev.ClaimID,
		Payload:     body,
	}); err != nil {
		return fmt.Errorf("claims: enqueue event: %w", err)
	}
	return nil
}

// runOperation is the transaction shell shared by Bill and Reverse. It claims
// the key, replays a finished key, runs work on a new key, enqueues the event,
// stores the Result and commits. Every path rolls the transaction back unless it
// commits.
//
// work receives the open transaction and returns the Result to store, and whether
// the Result is new work whose event must be published. A returned
// Go error rolls back the whole transaction, so the key claim is undone too and a
// later retry can run the work again. A returned rejection is a normal Result and
// is committed, so a retry gets the same refusal.
//
// hash is the request hash that Claim compares with the stored one. A key reused
// for a different request gives idempotency.ErrRequestMismatch.
func (s *Service) runOperation(ctx context.Context, op string, idemKey string, hash []byte, work func(tx pgx.Tx) (Result, bool, error)) (Result, error) {
	// idempotency.Run is the shared shell: claim the key, run work, store the
	// reply, commit, all in one transaction (S1, design facts 1 and 2). The
	// part that is claims' own is the event: a call that changed a row, or
	// wrote a rejected row, enqueues its claims event in the same transaction
	// (design fact 3). A replayed key never reaches this function, so a retry
	// cannot publish twice.
	return idempotency.Run(ctx, s.pool, idemKey, hash, s.keyTTL, func(tx pgx.Tx) (Result, bool, error) {
		res, publish, err := work(tx)
		if err != nil {
			return Result{}, false, err
		}
		if topic := eventTopic(op, res); publish && topic != "" {
			if err := enqueueClaimEvent(ctx, tx, topic, op, idemKey, res.Claim); err != nil {
				return Result{}, false, fmt.Errorf("claims.Service: %w", err)
			}
		}
		return res, res.Rejected, nil
	})
}
