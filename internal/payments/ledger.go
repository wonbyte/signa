package payments

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Account names one ledger account. The set is fixed by a CHECK constraint
// in migrations/payments/000001_create_payments_schema.up.sql, so an
// Account value outside these three is rejected by Postgres.
type Account string

// The three ledger accounts. Each payment moves money between them.
const (
	// AccountPatient is the patient's side of the copay.
	AccountPatient Account = "patient"
	// AccountHold is the money reserved by an authorization but not yet captured.
	AccountHold Account = "hold"
	// AccountPharmacy is the pharmacy that receives captured money.
	AccountPharmacy Account = "pharmacy"
)

// Entry is one row of the double-entry ledger (table ledger_entries).
//
// Amount is signed minor units (cents). A negative amount means money
// leaves Account and a positive amount means money enters it. A business
// transaction is a set of entries that share one PaymentID and one TxnID
// and sum to zero (rule S3).
type Entry struct {
	// PaymentID is the payment this entry belongs to. It is a foreign key
	// to the payments table.
	PaymentID PaymentID
	// TxnID groups the entries of one business transaction. It is the
	// idempotency key of the request that caused the transaction, so a
	// retry cannot create a second group with the same id.
	TxnID string
	// Account is the ledger account whose balance changes.
	Account Account
	// Amount is the signed change in minor units. It must not be zero.
	Amount int64
}

// Sentinel errors returned by AppendEntries. Callers compare them with
// errors.Is. Each one is returned before any write, so a rejected set of
// entries leaves no rows behind.
var (
	// ErrUnbalanced means the amounts of the transaction do not sum to zero (S3).
	ErrUnbalanced = errors.New("payments: ledger entries do not sum to zero")
	// ErrEmptyTxn means the transaction has fewer than two entries. One entry
	// can never sum to zero unless its amount is zero, and zero is rejected.
	ErrEmptyTxn = errors.New("payments: a ledger transaction needs at least two entries")
	// ErrZeroAmount means at least one entry has amount zero. The database
	// rejects these too, through a CHECK constraint.
	ErrZeroAmount = errors.New("payments: ledger amount must not be zero")
	// ErrMixedTxn means the entries do not all share one payment id and one
	// txn id. A transaction belongs to exactly one payment.
	ErrMixedTxn = errors.New("payments: all entries must share one payment id and txn id")
)

// DBTX is the read and write surface shared by *pgxpool.Pool, *pgx.Conn and
// pgx.Tx. Read-only helpers take a DBTX, so the same code runs against a
// pool outside a transaction or against a transaction inside one.
//
// The method set and signatures match the pgx types exactly. The
// compile-time assertions below fail the build if one of them drifts.
type DBTX interface {
	// Exec runs a statement that returns no rows and reports the command tag.
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	// Query runs a statement that returns rows. The caller must close the rows.
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	// QueryRow runs a statement that returns at most one row.
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Each of these types must satisfy DBTX. The blank assignments are checked
// at compile time and cost nothing at run time.
var (
	_ DBTX = (*pgxpool.Pool)(nil)
	_ DBTX = (*pgx.Conn)(nil)
	_ DBTX = pgx.Tx(nil)
)

// insertEntrySQL inserts one ledger row. The id and created_at columns are
// filled by the database defaults, so they are not listed here.
const insertEntrySQL = `INSERT INTO ledger_entries (payment_id, txn_id, account, amount)
VALUES ($1, $2, $3, $4)`

// balancesSQL sums the ledger per account for one payment. The cast to
// bigint keeps the result a plain int64. SUM over bigint returns numeric in
// Postgres, which is not the type the caller scans into.
const balancesSQL = `SELECT account, SUM(amount)::bigint
FROM ledger_entries
WHERE payment_id = $1
GROUP BY account`

// validateEntries checks one business transaction before any write. It is
// separate from AppendEntries so the rules can be tested without a database.
//
// The checks run in this order:
//  1. At least two entries (ErrEmptyTxn).
//  2. No zero amount (ErrZeroAmount).
//  3. Every entry has the same PaymentID and TxnID as the first (ErrMixedTxn).
//  4. The amounts sum to zero (ErrUnbalanced), which is rule S3.
//
// The sum is computed with math/big. Adding int64 values directly can wrap
// around, and a wrapped total can equal zero for a set that does not balance.
// Postgres sums bigint into numeric, so big.Int gives the same answer the
// database trigger gives.
//
// The DB trigger ledger_entries_balanced_trg is the backstop for rule S3.
// This check gives a clear error before the first write.
func validateEntries(entries []Entry) error {
	if len(entries) < 2 {
		return ErrEmptyTxn
	}

	// Every entry is compared with the first, so one pass checks all of
	// them against one reference.
	first := entries[0]
	sum := new(big.Int)
	for _, e := range entries {
		if e.Amount == 0 {
			return ErrZeroAmount
		}
		if e.PaymentID != first.PaymentID || e.TxnID != first.TxnID {
			return ErrMixedTxn
		}
		// big.NewInt(e.Amount) is exact for any int64, so the running sum
		// cannot overflow.
		sum.Add(sum, big.NewInt(e.Amount))
	}

	// Sign reports 0 only when the exact sum is zero.
	if sum.Sign() != 0 {
		return ErrUnbalanced
	}
	return nil
}

// AppendEntries writes the entries of one business transaction into the
// ledger, inside the caller's transaction tx.
//
// Rule S2 (append-only): the function only inserts. It never updates or
// deletes a row. The database trigger rejects those statements anyway.
//
// Rule S3 (balanced): the entries are validated with validateEntries before
// any row is written. The database also checks the sum at COMMIT through a
// deferred constraint trigger, so a caller that skips this function and
// writes raw SQL still cannot commit an unbalanced transaction.
//
// The rows are sent as one pgx.Batch, so N rows cost one round trip. The
// batch runs inside tx, so the ledger rows commit or roll back with the
// business change (design fact 1 in spec/README.md). The batch error is
// read in the loop below. The commit error comes from the caller's
// tx.Commit, because the S3 check runs there.
//
// The caller must pass a non-nil tx. Validation runs before tx is used, so
// invalid entries return an error even when tx is nil.
func AppendEntries(ctx context.Context, tx pgx.Tx, entries []Entry) error {
	// Validate first. An invalid set returns here, so no statement is sent
	// and no row is written.
	if err := validateEntries(entries); err != nil {
		return fmt.Errorf("payments.AppendEntries: validate: %w", err)
	}

	// Queue one INSERT per entry on a single batch. The payment id is passed
	// as a [16]byte so pgx encodes it as a uuid. The account is passed as a
	// plain string, so the batch does not depend on named-type handling.
	batch := &pgx.Batch{}
	for _, e := range entries {
		batch.Queue(insertEntrySQL, [16]byte(e.PaymentID), e.TxnID, string(e.Account), e.Amount)
	}

	// SendBatch writes all queued statements in one round trip and returns
	// a result reader. The results must be read in queue order.
	results := tx.SendBatch(ctx, batch)

	// Read one result per queued insert. The first failure is returned, for
	// example a foreign key error for an unknown payment id. The batch is
	// closed on every path, so the connection is free for the next statement.
	for i := range entries {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return fmt.Errorf("payments.AppendEntries: insert entry %d: %w", i, err)
		}
	}

	// Close reads any remaining results and reports the first error that
	// the batch hit. It must be called before tx is used again.
	if err := results.Close(); err != nil {
		return fmt.Errorf("payments.AppendEntries: close batch: %w", err)
	}
	return nil
}

// Balances returns the net amount of the ledger per account for one
// payment. It is the projection used to check rule S3b: the reported
// amounts equal these sums, so authorized - captured should equal
// Balances[AccountHold].
//
// The result always has all three account keys. An account with no rows
// maps to 0, so callers can index the map without a presence check.
//
// db may be a pool, a connection or a transaction. Pass the transaction when
// the balance must be read in the same snapshot as a write.
func Balances(ctx context.Context, db DBTX, id PaymentID) (map[Account]int64, error) {
	// Start every known account at zero. Accounts with rows overwrite
	// their entry below.
	out := map[Account]int64{
		AccountPatient:  0,
		AccountHold:     0,
		AccountPharmacy: 0,
	}

	rows, err := db.Query(ctx, balancesSQL, [16]byte(id))
	if err != nil {
		return nil, fmt.Errorf("payments.Balances: query: %w", err)
	}
	// Close the rows on every path. Closing before the loop finishes would
	// drop the rest of the result.
	defer rows.Close()

	for rows.Next() {
		// account is scanned as text and converted to Account, so the
		// result type does not depend on pgx scanning into a named type.
		var account string
		var sum int64
		if err := rows.Scan(&account, &sum); err != nil {
			return nil, fmt.Errorf("payments.Balances: scan: %w", err)
		}
		out[Account(account)] = sum
	}
	// rows.Next returns false both at the end and on error. Err tells them apart.
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("payments.Balances: rows: %w", err)
	}
	return out, nil
}
