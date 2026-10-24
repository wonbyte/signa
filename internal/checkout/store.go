package checkout

import (
	"bytes"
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

// DBTX is the subset of pgx operations that the read helpers need. Both
// *pgxpool.Pool and pgx.Tx satisfy it, so one helper serves the locked path
// (inside a transaction) and the plain read path (on the pool).
type DBTX interface {
	// Exec runs a statement that returns no rows and reports its command tag.
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)

	// Query runs a statement that returns rows. The caller must close them.
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)

	// QueryRow runs a statement that returns at most one row.
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Store reads and creates checkouts. It holds only the pool; every write runs
// in its own transaction together with its outbox event (design fact 3).
type Store struct {
	// pool is the connection pool every transaction begins on.
	pool *pgxpool.Pool
}

// NewStore returns a Store on pool. The pool is not closed by the Store; the
// caller owns it.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// checkoutColumns is the column list every checkout read uses, in the order
// scanCheckout expects. The uuid columns that may be NULL are read with a
// ::text cast, so they scan into *string without a uuid codec.
const checkoutColumns = `id, idempotency_key, member_id, ndc, quantity, service_date,
       ingredient_cost_minor, state, bill_step, authorize_step, capture_step,
       claim_id::text, patient_pay_minor, payment_id::text, failure_reason,
       attempts, next_attempt_at, deadline_at, created_at, updated_at`

// selectCheckoutSQL reads one checkout without a lock. now() is appended so
// the caller gets the Postgres clock of the read, the same clock the locked
// path uses.
const selectCheckoutSQL = `SELECT ` + checkoutColumns + `, now()
  FROM checkouts
 WHERE id = $1`

// lockCheckoutSQL is the locked read of Advance. FOR UPDATE holds the row lock
// until the transaction ends, so one saga is driven by one runner at a time
// (the lock is held across the RPC on purpose). SKIP LOCKED means a second
// runner gets no row instead of waiting, so replicas never queue behind each
// other. No row means "missing or locked elsewhere"; the caller tells them
// apart with a plain read.
const lockCheckoutSQL = `SELECT ` + checkoutColumns + `, now()
  FROM checkouts
 WHERE id = $1
   FOR UPDATE SKIP LOCKED`

// insertCheckoutSQL inserts a running checkout. ON CONFLICT (idempotency_key)
// DO NOTHING is the edge of S1: a second insert with the same key waits on the
// unique index until the first transaction ends, then does nothing. RETURNING
// yields the row only when this insert created it, so zero rows means "the key
// already exists" and the caller reads the stored row instead.
//
// deadline_at is now() + the timeout, computed on the Postgres clock so the
// deadline and the Timeout check (Saga.tla Timeout) agree (design fact 7).
const insertCheckoutSQL = `INSERT INTO checkouts
    (id, idempotency_key, request_hash, member_id, ndc, quantity, service_date,
     ingredient_cost_minor, state, deadline_at)
VALUES ($1, $2, $3, $4, $5, $6, $7::date, $8, 'running', now() + $9::interval)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING ` + checkoutColumns + `, now()`

// selectHashSQL reads the request hash and id of an existing key. It runs only
// when the insert did nothing.
const selectHashSQL = `SELECT request_hash, id
  FROM checkouts
 WHERE idempotency_key = $1`

// Create inserts a running checkout for req, or returns the checkout that
// already exists for the same idempotency key (S1 at the edge). The returned
// bool is true only when this call created the row.
//
// Within one transaction Create inserts the row and enqueues the
// checkout.checkout.created event (design fact 3). A second call with the same
// key and the same request returns the existing row with created == false. A
// call with the same key and a different request returns ErrKeyReused. The
// request hash covers every field except Timeout, so a retry that only changes
// the timeout still replays the first checkout.
//
// A malformed request returns an error wrapping ErrInvalidRequest before any
// database work, so no key is claimed for it.
func (s *Store) Create(ctx context.Context, req CreateRequest) (*Checkout, bool, error) {
	if err := validateCreate(req); err != nil {
		return nil, false, err
	}

	id, err := NewCheckoutID()
	if err != nil {
		return nil, false, fmt.Errorf("checkout.Store.Create: new id: %w", err)
	}

	// Normalize the service date to its calendar day at UTC midnight. The
	// same string goes into the hash and the insert, so a retry with a
	// different time of day is the same request.
	date := dayOf(req.ServiceDate)

	hash := requestHash(req.MemberID, req.NDC, req.Quantity, date, req.IngredientCost)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("checkout.Store.Create: begin: %w", err)
	}
	// Rollback is deferred on every path. After a successful Commit it returns
	// ErrTxClosed, which is ignored, so the defer is always safe.
	defer func() { _ = tx.Rollback(ctx) }()

	var dbNow time.Time
	co, err := scanCheckout(tx.QueryRow(ctx, insertCheckoutSQL,
		[16]byte(id), req.IdempotencyKey, hash, req.MemberID, req.NDC,
		req.Quantity, date, req.IngredientCost, req.Timeout), &dbNow)
	if err == nil {
		// The row is new. Its creation event goes into the outbox in the same
		// transaction, so the event exists if and only if the row does (S5).
		if err := enqueueEvent(ctx, tx, topicCreated, co); err != nil {
			return nil, false, fmt.Errorf("checkout.Store.Create: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, false, fmt.Errorf("checkout.Store.Create: commit: %w", err)
		}
		return co, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, fmt.Errorf("checkout.Store.Create: insert: %w", err)
	}

	// Zero rows: the key already exists. Its insert committed before ours
	// started (we waited on the unique index), so this read sees it under READ
	// COMMITTED. Compare the hash before anything else, so a reused key never
	// returns another request's checkout.
	var storedHash []byte
	var existingID [16]byte
	if err := tx.QueryRow(ctx, selectHashSQL, req.IdempotencyKey).Scan(&storedHash, &existingID); err != nil {
		return nil, false, fmt.Errorf("checkout.Store.Create: read key %q: %w", req.IdempotencyKey, err)
	}
	if !bytes.Equal(storedHash, hash) {
		return nil, false, fmt.Errorf("checkout.Store.Create: key %q: %w", req.IdempotencyKey, ErrKeyReused)
	}

	existing, err := selectCheckout(ctx, tx, CheckoutID(existingID))
	if err != nil {
		return nil, false, fmt.Errorf("checkout.Store.Create: read existing: %w", err)
	}
	// Nothing was written in this transaction, so commit only ends it. The
	// stored checkout is returned unchanged.
	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("checkout.Store.Create: commit replay: %w", err)
	}
	return existing, false, nil
}

// Get reads one checkout by id without taking a lock. It returns ErrNotFound
// when no checkout has the id. The result may be stale while a runner is in the
// middle of a step; Advance is the call that changes state.
func (s *Store) Get(ctx context.Context, id CheckoutID) (*Checkout, error) {
	co, err := selectCheckout(ctx, s.pool, id)
	if err != nil {
		return nil, fmt.Errorf("checkout.Store.Get: %w", err)
	}
	return co, nil
}

// selectCheckout reads one checkout on db without a lock. It maps a missing row
// to ErrNotFound. It works on the pool or on a transaction (DBTX).
func selectCheckout(ctx context.Context, db DBTX, id CheckoutID) (*Checkout, error) {
	var dbNow time.Time
	co, err := scanCheckout(db.QueryRow(ctx, selectCheckoutSQL, [16]byte(id)), &dbNow)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("checkout.selectCheckout: %w", err)
	}
	return co, nil
}

// scanCheckout reads one row produced by checkoutColumns followed by now(). It
// fills a Checkout and sets *dbNow to the Postgres clock of the read. The
// caller gets pgx.ErrNoRows unchanged so it can tell "no row" apart.
func scanCheckout(row pgx.Row, dbNow *time.Time) (*Checkout, error) {
	var co Checkout

	// The step and state columns are text in the schema, so they are read
	// into plain strings and converted to the named types here.
	var state, billStep, authorizeStep, captureStep string
	if err := row.Scan(
		&co.ID, &co.IdempotencyKey, &co.MemberID, &co.NDC, &co.Quantity, &co.ServiceDate,
		&co.IngredientCost, &state, &billStep, &authorizeStep, &captureStep,
		&co.ClaimID, &co.PatientPay, &co.PaymentID, &co.FailureReason,
		&co.Attempts, &co.NextAttemptAt, &co.DeadlineAt, &co.CreatedAt, &co.UpdatedAt,
		dbNow,
	); err != nil {
		return nil, err
	}
	co.State = State(state)
	co.BillStep = StepState(billStep)
	co.AuthorizeStep = StepState(authorizeStep)
	co.CaptureStep = StepState(captureStep)
	return &co, nil
}

// validateCreate checks every field of a CreateRequest. The first failing
// check is returned, wrapped with ErrInvalidRequest and a short reason.
func validateCreate(req CreateRequest) error {
	switch {
	case req.IdempotencyKey == "":
		return fmt.Errorf("checkout.Store.Create: %w: idempotency key is empty", ErrInvalidRequest)
	case req.MemberID == "":
		return fmt.Errorf("checkout.Store.Create: %w: member id is empty", ErrInvalidRequest)
	case req.NDC == "":
		return fmt.Errorf("checkout.Store.Create: %w: ndc is empty", ErrInvalidRequest)
	case req.Quantity <= 0:
		return fmt.Errorf("checkout.Store.Create: %w: quantity must be positive", ErrInvalidRequest)
	case req.ServiceDate.IsZero():
		return fmt.Errorf("checkout.Store.Create: %w: service date is zero", ErrInvalidRequest)
	case req.IngredientCost <= 0:
		return fmt.Errorf("checkout.Store.Create: %w: ingredient cost must be positive", ErrInvalidRequest)
	case req.Timeout <= 0:
		return fmt.Errorf("checkout.Store.Create: %w: timeout must be positive", ErrInvalidRequest)
	}
	return nil
}

// dayOf returns the calendar day of t as "YYYY-MM-DD". The day is taken in
// t's own location, so the date the caller wrote is the date stored, and the
// clock time is dropped. It is also the form the claims service expects.
func dayOf(t time.Time) string {
	y, m, d := t.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Format(time.DateOnly)
}

// requestHash returns the idempotency request hash of a checkout. It covers
// the member, drug, quantity, service day and cost. The timeout is left out on
// purpose: it is a policy of this server, not part of what the client asked
// for. Each field is written with idempotency.HashRequest's length prefix, so
// two different requests cannot hash the same.
func requestHash(memberID, ndc string, quantity int32, day string, cost int64) []byte {
	var q [4]byte
	binary.BigEndian.PutUint32(q[:], uint32(quantity))
	var c [8]byte
	binary.BigEndian.PutUint64(c[:], uint64(cost))
	return idempotency.HashRequest([]byte("checkout.create"), []byte(memberID), []byte(ndc), q[:], []byte(day), c[:])
}

// enqueueEvent writes one outbox row for the current state of co, inside tx.
// The event is written in the same transaction as the state change (design
// fact 3, S5). The aggregate id is the checkout id, so all events of one
// checkout share an aggregate.
func enqueueEvent(ctx context.Context, tx pgx.Tx, topic string, co *Checkout) error {
	body, err := json.Marshal(newEvent(co))
	if err != nil {
		return fmt.Errorf("checkout: encode event: %w", err)
	}
	_, err = outbox.Enqueue(ctx, tx, outbox.Event{
		Topic:       topic,
		AggregateID: co.ID.String(),
		Payload:     body,
	})
	if err != nil {
		return fmt.Errorf("checkout: enqueue event: %w", err)
	}
	return nil
}
