package remittance

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/claims"
	"github.com/wonbyte/signa/internal/dbtx"
	"github.com/wonbyte/signa/internal/idempotency"
	"github.com/wonbyte/signa/internal/outbox"
)

// This file implements RecordRemittance, the read helper GetSettlement and the
// projection ApplyClaimEvent. RecordRemittance runs as one Postgres transaction
// that does, in order:
//
//  1. Claims the client idempotency key (rule S1, design fact 1).
//  2. If the key already finished, replays the stored Result and does no work.
//  3. Otherwise locks the claim row with SELECT ... FOR UPDATE, reads the
//     settled total under that lock, and checks the guards in Go.
//  4. Inserts one settlement line (S2 is enforced by the table trigger).
//  5. Enqueues the outbox event in the same transaction (design fact 3, S5).
//  6. Stores the Result under the key, so a retry gets the same answer, also
//     when the answer is a rejection (design fact 2).
//  7. Commits. The line, the event and the stored reply commit or roll back
//     together.
//
// The S10 bound is checked twice. The Go guard picks the rejection reason. The
// deferred constraint trigger on remit_lines (migration 000001) checks the total
// again at COMMIT, so a bug in the Go check cannot leave settled above billed.
// The FOR UPDATE lock makes the two concurrent calls on one claim run one after
// the other, so each one reads the settled total the last committed call left.

// lockClaimSQL reads the claim row and locks it for the rest of the transaction.
// Other writers of the same claim, including the projection and the adjust job,
// wait here until the transaction ends. Reads of the claim without FOR UPDATE do
// not wait, so the locked read is the only one that decides a guard.
const lockClaimSQL = `SELECT claim_id
  FROM remit_claims
 WHERE claim_id = $1
   FOR UPDATE`

// insertLineSQL appends one settlement line. The id and created_at columns take
// their database defaults. txn_id is the idempotency key, so the line can be
// traced to the call that wrote it. The table has no UPDATE or DELETE path (S2).
const insertLineSQL = `INSERT INTO remit_lines (claim_id, txn_id, amount)
VALUES ($1, $2, $3)`

// selectClaimSQL reads one claim header for GetSettlement.
const selectClaimSQL = `SELECT member_id, service_date, status, billed_minor
  FROM remit_claims
 WHERE claim_id = $1`

// selectLinesSQL reads the settlement lines of one claim in the order they were
// written. Ordering by id gives a stable list that matches the append order.
const selectLinesSQL = `SELECT id, txn_id, amount, created_at
  FROM remit_lines
 WHERE claim_id = $1
 ORDER BY id`

// insertPaidProjectionSQL writes the claim row for a claims.claim.paid event.
// The row is billed with the plan's share. ON CONFLICT DO NOTHING keeps an
// existing row unchanged, so a paid event that arrives after a reversed event for
// the same claim does not flip the row back to billed (design fact 9).
const insertPaidProjectionSQL = `INSERT INTO remit_claims
    (claim_id, member_id, service_date, status, billed_minor, last_event_id)
VALUES ($1, $2, $3, 'billed', $4, $5)
ON CONFLICT (claim_id) DO NOTHING`

// insertReversedProjectionSQL writes the claim row for a claims.claim.reversed
// event. A new row (the reversed event came first) takes billed_minor from the
// event, which the claims service has zeroed (C3), so it stays zero. An existing
// row keeps its billed_minor and only moves to reversed. Keeping billed_minor
// unchanged is required by S10: billed is not checked when it changes, so
// lowering it below settled would break the bound. The adjust job takes back
// the settled amount instead (S10b).
const insertReversedProjectionSQL = `INSERT INTO remit_claims
    (claim_id, member_id, service_date, status, billed_minor, last_event_id)
VALUES ($1, $2, $3, 'reversed', $4, $5)
ON CONFLICT (claim_id) DO UPDATE
   SET status        = 'reversed',
       updated_at    = now(),
       last_event_id = EXCLUDED.last_event_id`

// DBTX is the pgx surface shared by *pgxpool.Pool, *pgx.Conn and pgx.Tx, so
// one helper serves a pool or a transaction. It is an alias of dbtx.DBTX, the
// single definition, kept under this name so callers of this package do not
// change.
type DBTX = dbtx.DBTX

// Service runs the remittance operations against one pgxpool.Pool.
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

// RecordRemittance appends one positive settlement line of amount minor units
// to claim id, as a payment from the plan (rule S10).
//
// The guards, checked under the claim's row lock, are:
//   - the claim exists, else Reason not_found;
//   - the claim is billed, not reversed (S10b), else Reason claim_reversed;
//   - settled + amount <= billed (S10), else Reason over_billed.
//
// A refused call returns a Result with Rejected set and a nil error. The refusal
// is stored under idemKey like an accepted call, so a retry gets the same answer
// (design fact 2). A refusal writes no line and publishes no event.
//
// The exception is not_found: it is returned but NOT stored, and the key is
// released. The claim table is a projection of claims events that may lag, so a
// retry with the same key after the projection lands must be decided again.
//
// An accepted call publishes one remittance.settlement.recorded event in the same
// transaction as the line (S5). idemKey is also the txn id of the line.
//
// It returns ErrInvalidAmount when amount is not positive, before anything is
// claimed. A Go error is returned for infrastructure failures, and for a key
// reused with a different amount (idempotency.ErrRequestMismatch).
func (s *Service) RecordRemittance(ctx context.Context, idemKey string, id ClaimID, amount int64) (Result, error) {
	// A non-positive amount is a malformed request, not a business refusal. It is
	// checked before the key is claimed, so the key is not burned by a bad input.
	if amount <= 0 {
		return Result{}, ErrInvalidAmount
	}

	// The hash covers the operation name, the claim and the amount. A retry with
	// the same key must send the same hash, or Claim refuses it (S1).
	hash := requestHash("record", id[:], amount)

	return s.runOperation(ctx, idemKey, hash, func(tx pgx.Tx) (Result, *pendingEvent, error) {
		return s.recordWork(ctx, tx, idemKey, id, amount)
	})
}

// recordWork runs the guards and the insert of RecordRemittance inside the
// transaction tx. It returns the Result to store and the event to publish. The
// event is nil when the call was refused, because a refusal changed nothing.
//
// Sequencing matters. The claim row is locked before anything else is read, so
// the settled total read afterwards is the total after every committed call on
// this claim (design fact 7 applies the same way: the decision and the write
// happen under one lock).
func (s *Service) recordWork(ctx context.Context, tx pgx.Tx, idemKey string, id ClaimID, amount int64) (Result, *pendingEvent, error) {
	// Lock the claim. A missing claim is refused with not_found. Nothing is
	// locked and nothing is written in that case.
	err := lockClaim(ctx, tx, id)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			// not_found is the one refusal that is NOT stored under the key
			// (S1, design fact 2). remit_claims is an eventually consistent
			// projection of the claims.claim.paid event (design fact 9), so a
			// missing row usually means "the event has not been consumed yet",
			// not "this claim will never exist". Storing the refusal would make
			// every retry with the same key replay not_found forever, even after
			// the projection lands. Every other refusal (claim_reversed,
			// over_billed) depends on state that only moves one way, so it stays
			// stored. errTransientRefusal makes runOperation return this Result
			// and roll back, which removes the key claim as well.
			return Result{Rejected: true, Reason: reasonNotFound}, nil, errTransientRefusal
		}
		return Result{}, nil, fmt.Errorf("remittance.Service.RecordRemittance: lock claim: %w", err)
	}

	// Read the state under the lock. The Settlement is built with the same
	// function GetSettlement uses, so a refusal shows the same numbers a reader
	// would see.
	before, err := GetSettlement(ctx, tx, id)
	if err != nil {
		return Result{}, nil, fmt.Errorf("remittance.Service.RecordRemittance: read settlement: %w", err)
	}

	// Pick the reason for a refusal. The reversed check comes first (S10b): a
	// reversed claim may still have settled money, and the reason the caller needs
	// is that the claim is closed, not that the bound is hit.
	if before.Status == StatusReversed {
		return Result{Settlement: before, Rejected: true, Reason: reasonClaimReversed}, nil, nil
	}
	if before.Settled+amount > before.Billed {
		return Result{Settlement: before, Rejected: true, Reason: reasonOverBilled}, nil, nil
	}

	// Append the line. The deferred S10 trigger on remit_lines re-checks the total
	// at COMMIT. If it fails, the whole transaction rolls back and the caller gets
	// a Go error, not a Result, because the guard above should have caught it.
	if _, err := tx.Exec(ctx, insertLineSQL, [16]byte(id), idemKey, amount); err != nil {
		return Result{}, nil, fmt.Errorf("remittance.Service.RecordRemittance: insert line: %w", err)
	}

	// Read the state again, now that the line is in. The line is visible to this
	// transaction, so the new Settled and the new Lines come back together.
	after, err := GetSettlement(ctx, tx, id)
	if err != nil {
		return Result{}, nil, fmt.Errorf("remittance.Service.RecordRemittance: read settlement after insert: %w", err)
	}

	ev := &pendingEvent{
		topic: TopicSettlementRecorded,
		ev: SettlementEvent{
			Op:             "record",
			IdempotencyKey: idemKey,
			ClaimID:        id.String(),
			Amount:         amount,
			Billed:         after.Billed,
			Settled:        after.Settled,
			Status:         after.Status,
		},
	}
	return Result{Settlement: after}, ev, nil
}

// lockClaim takes the row lock on the claim id for the rest of tx. It returns
// ErrNotFound when no row has the id. The caller then reads the state with
// GetSettlement, which runs in the same transaction and so sees the locked state.
func lockClaim(ctx context.Context, tx pgx.Tx, id ClaimID) error {
	var got [16]byte
	err := tx.QueryRow(ctx, lockClaimSQL, [16]byte(id)).Scan(&got)
	if err != nil {
		// ErrNoRows is the normal "no such claim" answer. It is mapped to the
		// package sentinel so callers do not depend on pgx.
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("remittance.lockClaim: %w", err)
	}
	return nil
}

// GetSettlement reads the claim id and its settlement lines through db, which may
// be the pool or a transaction. Settled is the sum of the lines. Lines are in ID
// order.
//
// It returns ErrNotFound when no claim has the id. Pass a transaction when the
// header and the lines must come from one snapshot. Two separate reads on the
// pool can see a line that a concurrent call wrote between them.
func GetSettlement(ctx context.Context, db DBTX, id ClaimID) (*Settlement, error) {
	var (
		memberID    string
		serviceDate time.Time
		status      string
		billed      int64
	)
	err := db.QueryRow(ctx, selectClaimSQL, [16]byte(id)).Scan(&memberID, &serviceDate, &status, &billed)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("remittance.GetSettlement: read claim %s: %w", id, err)
	}

	rows, err := db.Query(ctx, selectLinesSQL, [16]byte(id))
	if err != nil {
		return nil, fmt.Errorf("remittance.GetSettlement: read lines of %s: %w", id, err)
	}
	// Close is deferred so the connection goes back to the pool on every path.
	// Closing twice is safe in pgx, so the explicit Close below is not needed.
	defer rows.Close()

	s := &Settlement{
		ClaimID:     id,
		MemberID:    memberID,
		ServiceDate: serviceDate,
		Status:      Status(status),
		Billed:      billed,
		Lines:       []Line{},
	}
	for rows.Next() {
		var l Line
		if err := rows.Scan(&l.ID, &l.TxnID, &l.Amount, &l.CreatedAt); err != nil {
			return nil, fmt.Errorf("remittance.GetSettlement: scan line of %s: %w", id, err)
		}
		// The line belongs to the claim being read, so the id is set here rather
		// than scanned. That keeps the select list short.
		l.ClaimID = id
		s.Lines = append(s.Lines, l)
		// Settled is the sum of the lines, so it always matches the rows that back
		// it. It is never stored as a separate column.
		s.Settled += l.Amount
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("remittance.GetSettlement: iterate lines of %s: %w", id, err)
	}
	return s, nil
}

// runOperation is the transaction shell shared by the write paths of this
// package. It claims the key, replays a finished key, runs work on a new key,
// enqueues the event work returns, stores the Result under the key and commits.
// It is the same shape as payments.Service.runOperation.
//
// work returns the Result and, when the call changed the claim, the event to
// publish. A nil event means nothing was changed, so nothing is published.
//
// work may return errTransientRefusal together with a Result. runOperation then
// returns that Result to the caller with a nil error but rolls the transaction
// back without storing anything, so the key claim is released and a retry with
// the same key is decided again. This is for a refusal that depends on state
// that is expected to change soon (see recordWork for not_found).
func (s *Service) runOperation(ctx context.Context, idemKey string, hash []byte, work func(tx pgx.Tx) (Result, *pendingEvent, error)) (Result, error) {
	// idempotency.Run is the shared shell: claim the key, run work, store the
	// reply, commit, all in one transaction (S1, design facts 1 and 2). The
	// part that is remittance's own is the event, enqueued in the same
	// transaction (design fact 3), and the transient refusal: work returns
	// errTransientRefusal, which is idempotency.ErrDoNotStore, and Run answers
	// with the Result but stores nothing.
	return idempotency.Run(ctx, s.pool, idemKey, hash, s.keyTTL, func(tx pgx.Tx) (Result, bool, error) {
		res, ev, err := work(tx)
		if err != nil {
			return res, res.Rejected, err
		}
		if ev != nil {
			if err := enqueueSettlementEvent(ctx, tx, ev.topic, ev.ev); err != nil {
				return Result{}, false, fmt.Errorf("remittance.Service: %w", err)
			}
		}
		return res, res.Rejected, nil
	})
}

// errTransientRefusal is returned by a work function, together with a Result, to
// say "tell the caller no, but do not remember it". See runOperation. It never
// leaves the package.
var errTransientRefusal = idempotency.ErrDoNotStore

// pendingEvent is a settlement event that work has decided to publish. It is
// kept apart from the Result so the transaction shell can enqueue it before the
// reply is stored.
type pendingEvent struct {
	// topic is the outbox topic the event is written under.
	topic string
	// ev is the payload written as the event body.
	ev SettlementEvent
}

// enqueueSettlementEvent writes one outbox row for a settlement change, inside the
// caller's transaction (design fact 3, S5). If the transaction rolls back, the
// event goes with it. The publisher sends it later (S6). The aggregate id is the
// claim id, so all events of one claim share an aggregate for routing and logs.
func enqueueSettlementEvent(ctx context.Context, tx pgx.Tx, topic string, ev SettlementEvent) error {
	body, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("encode settlement event: %w", err)
	}
	if _, err := outbox.Enqueue(ctx, tx, outbox.Event{
		Topic:       topic,
		AggregateID: ev.ClaimID,
		Payload:     body,
	}); err != nil {
		return fmt.Errorf("enqueue settlement event: %w", err)
	}
	return nil
}

// requestHash returns the hash of one request for the idempotency row. The
// operation name is part of the hash, so the same key cannot be used for a record
// and for something else. The amount is written as 8 big-endian bytes, so the
// encoding does not depend on the platform.
func requestHash(op string, id []byte, amount int64) []byte {
	var amt [8]byte
	binary.BigEndian.PutUint64(amt[:], uint64(amount))
	return idempotency.HashRequest([]byte(op), id, amt[:])
}

// ApplyClaimEvent applies one claims event to the remittance claim table. It is
// the projection of design fact 9: an event carries the full claim state, so
// events may arrive out of order or twice, and the projection still converges.
//
// The caller is the consumer. It calls ApplyClaimEvent inside the transaction in
// which it has already recorded the event in the inbox (outbox.MarkApplied
// returned true), and commits both together (design fact 4, S6b).
//
// The topic decides what happens:
//   - claims.claim.paid: insert the row billed with the plan's share. An existing
//     row is left alone (ON CONFLICT DO NOTHING).
//   - claims.claim.reversed: insert or update the row to reversed. billed_minor is
//     not changed on an existing row (see insertReversedProjectionSQL).
//   - claims.claim.rejected and any other topic: nothing is owed, so nothing is
//     written. The inbox row still commits, so the event counts as applied.
//
// Reversed is terminal. When the reversed event arrives first, the row is created
// with billed 0, because the claims service zeroes the split on reversal (C3).
// A paid event that arrives later hits DO NOTHING and is ignored, so the claim
// stays reversed with billed 0 and settled 0, which satisfies S10 and S10b. When
// the paid event arrives first, the row keeps the plan's share, and the reversal
// only changes the status; the adjust job then takes back what was settled (S10b).
//
// It returns an error for a payload that is not a valid ClaimEvent or whose ids
// or dates do not parse (see ParseClaimEvent). The consumer validates before it
// opens the transaction, so for it this check never fails; the check stays here
// so a direct caller cannot write an invalid row.
func ApplyClaimEvent(ctx context.Context, tx pgx.Tx, eventID string, topic string, payload []byte) error {
	p, err := ParseClaimEvent(eventID, topic, payload)
	if err != nil {
		return err
	}
	return p.apply(ctx, tx)
}

// ClaimProjection is a validated claims event, ready to be written. It is built
// only by ParseClaimEvent, which is a pure function of the message bytes, so the
// consumer can tell a payload that can never apply from a database failure
// before it opens a transaction. A nil *ClaimProjection means "nothing to write".
type ClaimProjection struct {
	// sql is the upsert for the event's topic.
	sql string
	// claimID, memberID, serviceDate and planPaid are the columns written.
	claimID     ClaimID
	memberID    string
	serviceDate time.Time
	planPaid    int64
	// eventID is the event's uuid, stored as last_event_id.
	eventID [16]byte
}

// ParseClaimEvent decodes and validates one claims event without touching the
// database. It returns (nil, nil) for a topic that owes nothing (rejected or
// unknown), and an error when the bytes can never be applied: bad JSON, a claim
// id that is not a uuid, a date that is not YYYY-MM-DD, an empty member, a status
// that does not match the topic, or a negative amount. The same bytes always give
// the same answer, so such an error is permanent (poison); a redelivery would fail
// the same way. S6 only requires events that can be applied to be applied, so the
// consumer drops exactly these.
func ParseClaimEvent(eventID string, topic string, payload []byte) (*ClaimProjection, error) {
	// Decide by topic before decoding. Rejected and unknown topics owe nothing, so
	// their payload is not needed, and an unknown topic must not block the stream.
	var sql string
	var wantStatus claims.Status
	switch topic {
	case claims.TopicClaimPaid:
		sql, wantStatus = insertPaidProjectionSQL, claims.StatusPaid
	case claims.TopicClaimReversed:
		sql, wantStatus = insertReversedProjectionSQL, claims.StatusReversed
	default:
		// claims.claim.rejected owes nothing, and an unknown topic has no effect we
		// know about. Both return nil so the inbox row commits and the message is
		// acked instead of redelivered forever.
		return nil, nil
	}

	// Decode the full claim state. The struct is the one the claims service
	// publishes, so a field rename there is a compile error here.
	var ev claims.ClaimEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, fmt.Errorf("remittance.ParseClaimEvent: decode payload of event %s: %w", eventID, err)
	}
	claimID, err := ParseClaimID(ev.ClaimID)
	if err != nil {
		return nil, fmt.Errorf("remittance.ParseClaimEvent: event %s: claim id: %w", eventID, err)
	}
	// The event carries the date as YYYY-MM-DD, the form the claims service writes
	// (time.DateOnly). A different form is an error, not a guess.
	serviceDate, err := time.Parse(time.DateOnly, ev.ServiceDate)
	if err != nil {
		return nil, fmt.Errorf("remittance.ParseClaimEvent: event %s: service date: %w", eventID, err)
	}
	eid, err := parseUUID(eventID)
	if err != nil {
		return nil, fmt.Errorf("remittance.ParseClaimEvent: event id %q: %w", eventID, err)
	}
	if ev.MemberID == "" {
		return nil, fmt.Errorf("remittance.ParseClaimEvent: event %s: member id is empty", eventID)
	}
	if ev.Status != wantStatus {
		return nil, fmt.Errorf("remittance.ParseClaimEvent: event %s: status %q does not match topic %s", eventID, ev.Status, topic)
	}
	// S10 needs billed >= 0 (a CHECK on remit_claims). A negative share would be a
	// permanent database error, so refuse it here as poison instead.
	if ev.PlanPaid < 0 {
		return nil, fmt.Errorf("remittance.ParseClaimEvent: event %s: negative plan_paid %d", eventID, ev.PlanPaid)
	}

	// billed_minor is the plan's share. For a reversed event the claims service has
	// already zeroed it, so the same field is correct for both topics.
	return &ClaimProjection{sql: sql, claimID: claimID, memberID: ev.MemberID,
		serviceDate: serviceDate, planPaid: ev.PlanPaid, eventID: [16]byte(eid)}, nil
}

// apply writes the projection row in tx. A nil receiver writes nothing. An error
// here comes from the database, so it is transient from the consumer's view.
func (p *ClaimProjection) apply(ctx context.Context, tx pgx.Tx) error {
	if p == nil {
		return nil
	}
	if _, err := tx.Exec(ctx, p.sql, [16]byte(p.claimID), p.memberID, p.serviceDate, p.planPaid, p.eventID); err != nil {
		return fmt.Errorf("remittance.ClaimProjection.apply: project claim %s: %w", p.claimID, err)
	}
	return nil
}
