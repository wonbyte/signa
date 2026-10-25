package idempotency

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/wonbyte/signa/internal/health"
)

// SweepOnce deletes the finished keys that are past their expiry on the
// Postgres clock and returns how many it deleted. It reads now() from the
// database and passes it to DeleteExpired, so the boundary uses the same clock
// as the expires_at values that Claim wrote (design fact 7).
//
// Deleting a key does not weaken S1 for the operations whose effect must be
// recognized later (the saga fence): each service also keeps a permanent
// record tied to the key (payments: the ledger txn_id; claims: claims.bill_key)
// and checks it before it runs a fresh key. See spec/README.md, design fact 5.
func SweepOnce(ctx context.Context, db DBTX) (int64, error) {
	var now time.Time
	if err := db.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return 0, fmt.Errorf("idempotency.SweepOnce: read database clock: %w", err)
	}
	n, err := DeleteExpired(ctx, db, now)
	if err != nil {
		return 0, fmt.Errorf("idempotency.SweepOnce: %w", err)
	}
	return n, nil
}

// RunSweeper calls SweepOnce right away and then once per interval until ctx
// ends, and returns ctx.Err() then. A failed pass is logged and the loop goes
// on, so one database error does not stop key cleanup for good; an error
// caused by shutdown is not logged. beat, when not nil, beats once per pass,
// so the service's liveness probe notices a sweeper stuck in a query.
//
// Every service with an idempotency_keys table runs this loop; it used to be
// copied into each main package.
func RunSweeper(ctx context.Context, db DBTX, interval time.Duration, logger *slog.Logger, beat *health.Heartbeat) error {
	if interval <= 0 {
		return fmt.Errorf("idempotency.RunSweeper: interval must be positive, got %s", interval)
	}
	if logger == nil {
		logger = slog.Default()
	}
	// A ticker fires at a fixed rate and drops ticks a slow pass missed, so a
	// slow pass never causes a burst of passes afterwards.
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := SweepOnce(ctx, db)
		switch {
		case err != nil && ctx.Err() == nil:
			logger.ErrorContext(ctx, "idempotency: key sweep failed", "error", err)
		case n > 0:
			logger.InfoContext(ctx, "idempotency: deleted expired keys", "count", n)
		}
		beat.Beat()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
