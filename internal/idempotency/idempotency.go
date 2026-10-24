// Package idempotency makes retried requests safe. A caller claims an
// idempotency key inside its database transaction, runs the business work,
// and records the reply under the same key before it commits. A retry with
// the same key gets the stored reply and does no work.
//
// This package enforces rule S1 in spec/README.md: the same idempotency key
// gives the same reply, and retries never run the work twice. The rule is
// proved for the Payments spec (Payments.tla), where the replay of the
// stored reply is the guard that a mutation test removed.
//
// The three design facts below must hold in the caller, not only here:
//
//   - Claim, the business write, and Finish share one transaction (design
//     fact 1). If they do not, a crash between them could record a reply for
//     work that was rolled back, or run the work with no key recorded.
//   - A rejected request is also stored with Finish and StatusRejected
//     (design fact 2). A retry of a rejected request must get the same
//     rejection, not a second attempt.
//   - The caller runs in READ COMMITTED isolation, which is the Postgres
//     default. Claim relies on a statement seeing rows committed by another
//     transaction while the current one is open. Under REPEATABLE READ or
//     SERIALIZABLE the SELECT in Claim would not see the committed row.
package idempotency

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Status is the state of an idempotency key as stored in the status column.
// It mirrors the CHECK (status IN ('in_progress', 'ok', 'rejected')) constraint
// in the migration. The in_progress value is not a Status constant because a
// caller can never finish with it; Claim owns that state.
type Status string

const (
	// StatusOK means the work succeeded. The stored response is the reply.
	StatusOK Status = "ok"

	// StatusRejected means the work was refused on purpose, for example a
	// business rule failed. The refusal is stored too (design fact 2), so a
	// retry gets the same refusal and does not try again.
	StatusRejected Status = "rejected"
)

// Outcome is what was stored for a finished key. Claim returns it to a retry
// so the retry can replay the reply without doing any work.
type Outcome struct {
	// Status is StatusOK or StatusRejected.
	Status Status

	// Response is the reply bytes the caller stored with Finish. It is nil when
	// nothing was stored. The caller chooses the encoding.
	Response []byte
}

var (
	// ErrRequestMismatch means the key was used before with a different
	// request hash. The client reused a key for a different request, which is
	// a client bug. Returning the old reply would be wrong, and running the new
	// request would break the one-key-one-request promise.
	ErrRequestMismatch = errors.New("idempotency: key reused with a different request")

	// ErrInProgress means a row with status in_progress is visible to this
	// transaction. Claim and Finish share one transaction, so a visible
	// in_progress row should not exist. Claim still handles it, so a broken
	// caller cannot run the work twice.
	ErrInProgress = errors.New("idempotency: key is in progress in another transaction")

	// ErrNotClaimed means Finish was called for a key this transaction did not
	// claim, or the key was already finished.
	ErrNotClaimed = errors.New("idempotency: key was not claimed in this transaction")
)

// DBTX is the subset of pgx operations that the read and sweep helpers need.
// Both *pgxpool.Pool and pgx.Tx satisfy it, so a helper can take either one.
// The signatures match pgx v5, which is why the methods are declared here
// instead of using pgx.Tx, which would force a transaction.
type DBTX interface {
	// Exec runs a statement that returns no rows and reports its command tag.
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)

	// Query runs a statement that returns rows. The caller must close them.
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)

	// QueryRow runs a statement that returns at most one row.
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// insertClaimSQL takes ownership of a key by inserting an in_progress row.
//
// ON CONFLICT (key) DO NOTHING is the key step. Postgres makes a second
// INSERT of the same key wait on the unique index until the first
// transaction commits or rolls back. If the first commits, this INSERT
// conflicts and does nothing. If the first rolls back, this INSERT succeeds
// and this request does the work. Either way, two concurrent requests with
// the same key never both do the work (S1).
//
// expires_at uses now() from Postgres, not the Go clock, so the sweeper and
// the claim agree on time (design fact 7). A time.Duration argument is sent
// by pgx as an interval; the ::interval cast makes its type explicit.
const insertClaimSQL = `
INSERT INTO idempotency_keys (key, request_hash, status, expires_at)
VALUES ($1, $2, 'in_progress', now() + $3::interval)
ON CONFLICT (key) DO NOTHING`

// selectClaimSQL reads the row that an earlier, now-committed transaction
// wrote. It runs only when the insert above did nothing.
const selectClaimSQL = `
SELECT request_hash, status, response
  FROM idempotency_keys
 WHERE key = $1`

// finishSQL records the outcome. The status = 'in_progress' condition means
// only a key this transaction claimed can be finished. A key that is already
// finished, or was never claimed, updates zero rows and gets ErrNotClaimed.
const finishSQL = `
UPDATE idempotency_keys
   SET status = $2,
       response = $3
 WHERE key = $1
   AND status = 'in_progress'`

// deleteExpiredSQL removes finished keys past their expiry. In-progress rows
// are never deleted, even when they are past expires_at. Deleting one would
// let a second request run the work while the first is still open, which
// breaks S1.
const deleteExpiredSQL = `
DELETE FROM idempotency_keys
 WHERE expires_at < $1
   AND status IN ('ok', 'rejected')`

// Claim tries to take ownership of key inside tx.
//
// It returns (nil, nil) when the caller now owns the key. The caller MUST
// then do its work and call Finish in the same tx before commit. If the work
// fails, the caller rolls back, which also removes the claim, so a later
// retry can claim the key again.
//
// It returns (&Outcome, nil) when the key already finished. The caller must
// replay the outcome and do no work.
//
// It returns ErrRequestMismatch when the stored request hash differs from
// requestHash. It returns ErrInProgress only in the impossible case that a
// visible row is still in_progress (see ErrInProgress).
//
// ttl is how long a finished key is kept. It must be positive.
//
// Concurrency: see the comment on insertClaimSQL. The second request blocks
// in the INSERT until the first transaction ends, and the result depends only
// on whether that transaction committed or rolled back.
func Claim(ctx context.Context, tx pgx.Tx, key string, requestHash []byte, ttl time.Duration) (*Outcome, error) {
	if ttl <= 0 {
		return nil, fmt.Errorf("idempotency.Claim: ttl must be positive, got %s", ttl)
	}

	// Step 1: try to insert. The tag tells us whether the insert did
	// anything. RowsAffected is 1 when this transaction inserted the row and 0
	// when a row with this key already existed (or was inserted by a
	// transaction that has since committed).
	tag, err := tx.Exec(ctx, insertClaimSQL, key, requestHash, ttl)
	if err != nil {
		return nil, fmt.Errorf("idempotency.Claim: insert key %q: %w", key, err)
	}

	// Step 2: one row inserted means we are the first. We own the key. The
	// caller now does its work and calls Finish before commit.
	if tag.RowsAffected() == 1 {
		return nil, nil
	}

	// Step 3: nothing inserted, so a row exists. Read it. Under READ
	// COMMITTED, this SELECT sees the row of any transaction that committed
	// before this statement started, including the one this INSERT waited
	// for. That is why the SELECT is safe here.
	var storedHash []byte
	var status string
	var response []byte
	err = tx.QueryRow(ctx, selectClaimSQL, key).Scan(&storedHash, &status, &response)
	if err != nil {
		// ErrNoRows here means the row was deleted between the INSERT and this
		// SELECT. That can only happen if the key expired and the sweeper
		// removed it. The caller should retry the whole request, which will now
		// claim the key.
		return nil, fmt.Errorf("idempotency.Claim: read key %q: %w", key, err)
	}

	// The same key with a different request is a client bug. Compare the
	// hash before anything else, so a reused key never replays another
	// request's reply.
	if !bytes.Equal(storedHash, requestHash) {
		return nil, fmt.Errorf("idempotency.Claim: key %q: %w", key, ErrRequestMismatch)
	}

	// Still in progress means another transaction holds it. Our design
	// makes this impossible, but returning an error keeps a broken caller
	// from running the work twice.
	if Status(status) == "in_progress" {
		return nil, fmt.Errorf("idempotency.Claim: key %q: %w", key, ErrInProgress)
	}

	// Finished. Return the stored outcome so the caller replays it.
	return &Outcome{Status: Status(status), Response: response}, nil
}

// Finish records the outcome for a key claimed in this tx. The caller calls
// it after the work and before commit, in the same transaction that Claim
// used. The stored outcome is what later retries replay.
//
// It returns ErrNotClaimed when no in_progress row for key was updated. That
// means this transaction did not claim the key, or the key already finished.
// It returns an error when out.Status is not StatusOK or StatusRejected,
// because the database would reject the value anyway and the caller should
// see a clear error.
func Finish(ctx context.Context, tx pgx.Tx, key string, out Outcome) error {
	if out.Status != StatusOK && out.Status != StatusRejected {
		return fmt.Errorf("idempotency.Finish: key %q: status %q is not a finished status", key, out.Status)
	}

	// Convert the named Status to a plain string before passing it. This does
	// not depend on how pgx encodes named string types. The value is already
	// checked above, so the CHECK constraint in the migration will accept it.
	tag, err := tx.Exec(ctx, finishSQL, key, string(out.Status), out.Response)
	if err != nil {
		return fmt.Errorf("idempotency.Finish: update key %q: %w", key, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("idempotency.Finish: key %q: %w", key, ErrNotClaimed)
	}
	return nil
}

// DeleteExpired removes finished keys whose expires_at is before now. It
// returns the number of rows deleted. The sweeper (rule S9) calls it on a
// schedule. It never deletes an in_progress row, even when that row is past
// its expiry.
//
// now is passed in, not read from the Go clock inside the query, so a test
// can choose the boundary. The expires_at values were set by Postgres
// now(), so callers that want the same clock should pass a time from
// Postgres.
func DeleteExpired(ctx context.Context, db DBTX, now time.Time) (int64, error) {
	tag, err := db.Exec(ctx, deleteExpiredSQL, now)
	if err != nil {
		return 0, fmt.Errorf("idempotency.DeleteExpired: %w", err)
	}
	return tag.RowsAffected(), nil
}

// HashRequest returns a sha256 digest of parts. Callers pass the operation
// name and the request body, so a key cannot be reused for a different
// request.
//
// Each part is written as an 8-byte big-endian length followed by its bytes.
// The length prefix keeps part boundaries for any content, including parts
// that contain 0x00: ("ab", "c") and ("a", "bc") hash to different values,
// and so do ("a\x00b") and ("a", "b"). A plain separator byte could not
// promise that.
func HashRequest(parts ...[]byte) []byte {
	h := sha256.New()
	var n [8]byte
	for _, p := range parts {
		binary.BigEndian.PutUint64(n[:], uint64(len(p)))
		h.Write(n[:])
		h.Write(p)
	}
	return h.Sum(nil)
}
