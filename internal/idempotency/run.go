package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrDoNotStore is returned by a Run work function, together with its result,
// to say "answer the caller with this result, but do not remember it". Run
// then rolls the transaction back, which also releases the key, so a retry
// with the same key is decided again. It is for a refusal that depends on
// state expected to change soon (design fact 11 in spec/README.md); every
// other refusal is stored (design fact 2).
var ErrDoNotStore = errors.New("idempotency: answer without storing")

// Beginner starts a transaction. *pgxpool.Pool and *pgx.Conn satisfy it.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Run is the transaction shell every idempotent write uses (S1). It used to
// be copied into each service. In one transaction it:
//
//  1. claims key with Claim. A key that already finished returns its stored
//     result, decoded from JSON into R, and work does not run: a retry gets
//     the same answer, including a stored refusal (design fact 2). A key
//     reused for a different request returns ErrRequestMismatch; a key still
//     running returns ErrInProgress.
//  2. runs work in the same transaction. work does the business change and
//     enqueues its outbox event there too (design facts 1 and 3), and reports
//     whether the result is a refusal.
//  3. stores the result under the key with Finish (StatusRejected for a
//     refusal, StatusOK otherwise), and commits.
//
// If work fails, the transaction rolls back and the key claim goes with it,
// so nothing is half done and the key is free for a retry. If work returns
// ErrDoNotStore, Run returns work's result with a nil error and rolls back
// the same way. R must survive a JSON round trip, because the replay decodes
// what Finish stored.
func Run[R any](ctx context.Context, db Beginner, key string, hash []byte, ttl time.Duration, work func(tx pgx.Tx) (res R, rejected bool, err error)) (R, error) {
	var zero R
	tx, err := db.Begin(ctx)
	if err != nil {
		return zero, fmt.Errorf("idempotency.Run: begin: %w", err)
	}
	// Rollback is deferred on every path. After a successful Commit it returns
	// ErrTxClosed, which is ignored, so the defer is always safe. WithoutCancel
	// means a cancelled ctx cannot skip the rollback and leave the connection
	// in a broken transaction.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	// Claim first, in the same transaction as the work: if the work rolls
	// back, the claim goes too (design fact 1).
	stored, err := Claim(ctx, tx, key, hash, ttl)
	if err != nil {
		return zero, fmt.Errorf("idempotency.Run: claim: %w", err)
	}
	if stored != nil {
		var res R
		if err := json.Unmarshal(stored.Response, &res); err != nil {
			return zero, fmt.Errorf("idempotency.Run: decode stored result: %w", err)
		}
		return res, nil
	}

	res, rejected, err := work(tx)
	if errors.Is(err, ErrDoNotStore) {
		// Answer, but remember nothing: the deferred Rollback drops the
		// in_progress key row and anything work wrote.
		return res, nil
	}
	if err != nil {
		return zero, err
	}

	body, err := json.Marshal(res)
	if err != nil {
		return zero, fmt.Errorf("idempotency.Run: encode result: %w", err)
	}
	status := StatusOK
	if rejected {
		status = StatusRejected
	}
	if err := Finish(ctx, tx, key, Outcome{Status: status, Response: body}); err != nil {
		return zero, fmt.Errorf("idempotency.Run: finish: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return zero, fmt.Errorf("idempotency.Run: commit: %w", err)
	}
	return res, nil
}
