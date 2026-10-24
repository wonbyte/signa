package payments

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/testdb"
)

// testPool connects to the payments test database and wipes the tables the
// ledger tests use. It skips the test when SIGNA_TEST_PAYMENTS_DSN is unset.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys")
}

// insertPayment writes one payment row with status 'authorized'. Ledger rows
// reference payments through a foreign key, so every test payment must exist
// before its entries are written.
func insertPayment(t testing.TB, pool *pgxpool.Pool, id PaymentID, authorized int64) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO payments (id, status, authorized, expires_at) VALUES ($1, 'authorized', $2, now() + interval '1 day')`,
		[16]byte(id), authorized)
	if err != nil {
		t.Fatalf("insert payment %s: %v", id, err)
	}
}

// TestValidateEntries checks the Go-side rules of validateEntries in a table.
// It needs no database. Each row names one rule, and a valid set is included
// so the tests also show what passes.
func TestValidateEntries(t *testing.T) {
	pidA := PaymentID{1}
	pidB := PaymentID{2}

	tests := []struct {
		name    string
		entries []Entry
		want    error
	}{
		{
			name:    "nil slice",
			entries: nil,
			want:    ErrEmptyTxn,
		},
		{
			name: "single entry",
			entries: []Entry{
				{PaymentID: pidA, TxnID: "t1", Account: AccountPatient, Amount: -100},
			},
			want: ErrEmptyTxn,
		},
		{
			name: "unbalanced",
			entries: []Entry{
				{PaymentID: pidA, TxnID: "t1", Account: AccountPatient, Amount: -100},
				{PaymentID: pidA, TxnID: "t1", Account: AccountHold, Amount: 90},
			},
			want: ErrUnbalanced,
		},
		{
			name: "zero amount",
			entries: []Entry{
				{PaymentID: pidA, TxnID: "t1", Account: AccountPatient, Amount: -100},
				{PaymentID: pidA, TxnID: "t1", Account: AccountHold, Amount: 100},
				{PaymentID: pidA, TxnID: "t1", Account: AccountPharmacy, Amount: 0},
			},
			want: ErrZeroAmount,
		},
		{
			name: "mixed txn ids",
			entries: []Entry{
				{PaymentID: pidA, TxnID: "t1", Account: AccountPatient, Amount: -100},
				{PaymentID: pidA, TxnID: "t2", Account: AccountHold, Amount: 100},
			},
			want: ErrMixedTxn,
		},
		{
			name: "mixed payment ids",
			entries: []Entry{
				{PaymentID: pidA, TxnID: "t1", Account: AccountPatient, Amount: -100},
				{PaymentID: pidB, TxnID: "t1", Account: AccountHold, Amount: 100},
			},
			want: ErrMixedTxn,
		},
		{
			// Two positives that overflow int64 when added, followed by a
			// negative that brings the sum back to 2. A wrapping int64 sum
			// would reach 0 here. The exact sum is not zero, so it must fail.
			name: "overflow would wrap to zero",
			entries: []Entry{
				{PaymentID: pidA, TxnID: "t1", Account: AccountPatient, Amount: math.MaxInt64},
				{PaymentID: pidA, TxnID: "t1", Account: AccountHold, Amount: math.MaxInt64},
				{PaymentID: pidA, TxnID: "t1", Account: AccountPharmacy, Amount: 2},
			},
			want: ErrUnbalanced,
		},
		{
			// Valid: the partial sums overflow, but the exact total is zero.
			name: "valid balanced with overflowing partial sums",
			entries: []Entry{
				{PaymentID: pidA, TxnID: "t1", Account: AccountPatient, Amount: math.MaxInt64},
				{PaymentID: pidA, TxnID: "t1", Account: AccountHold, Amount: 1},
				{PaymentID: pidA, TxnID: "t1", Account: AccountPharmacy, Amount: -math.MaxInt64},
				{PaymentID: pidA, TxnID: "t1", Account: AccountPatient, Amount: -1},
			},
			want: nil,
		},
		{
			name: "valid balanced pair",
			entries: []Entry{
				{PaymentID: pidA, TxnID: "t1", Account: AccountPatient, Amount: -100},
				{PaymentID: pidA, TxnID: "t1", Account: AccountHold, Amount: 100},
			},
			want: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateEntries(tc.entries)
			if !errors.Is(err, tc.want) {
				t.Fatalf("validateEntries() = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestAppendEntriesValidationBeforeWrite checks that AppendEntries returns a
// validation error before it touches the transaction. The tx argument is nil
// on purpose: if validation were skipped, the call would panic, and the test
// would fail.
func TestAppendEntriesValidationBeforeWrite(t *testing.T) {
	pid := PaymentID{9}
	bad := []Entry{
		{PaymentID: pid, TxnID: "t1", Account: AccountPatient, Amount: -100},
	}

	err := AppendEntries(context.Background(), nil, bad)
	if !errors.Is(err, ErrEmptyTxn) {
		t.Fatalf("AppendEntries() = %v, want ErrEmptyTxn", err)
	}
}

// TestAppendEntriesCommitBalances appends a balanced pair in a transaction,
// commits it, and checks the projection. The patient pays 100 into the hold,
// which is recorded as -100 for patient and +100 for hold.
func TestAppendEntriesCommitBalances(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	id := mustNewID(t)
	insertPayment(t, pool, id, 100)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	// Rollback after a successful commit returns ErrTxClosed, which is safe to ignore.
	defer func() { _ = tx.Rollback(ctx) }()

	entries := []Entry{
		{PaymentID: id, TxnID: "txn-1", Account: AccountPatient, Amount: -100},
		{PaymentID: id, TxnID: "txn-1", Account: AccountHold, Amount: 100},
	}
	if err := AppendEntries(ctx, tx, entries); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	got, err := Balances(ctx, pool, id)
	if err != nil {
		t.Fatalf("Balances: %v", err)
	}
	want := map[Account]int64{AccountPatient: -100, AccountHold: 100, AccountPharmacy: 0}
	for acct, w := range want {
		if got[acct] != w {
			t.Errorf("Balances[%s] = %d, want %d", acct, got[acct], w)
		}
	}
	if len(got) != 3 {
		t.Errorf("Balances has %d keys, want 3", len(got))
	}
}

// TestAppendEntriesRejectsBeforeWrite checks that an unbalanced set is
// refused by AppendEntries and that no row reaches the table. The transaction
// stays usable afterward, because nothing was sent on it.
func TestAppendEntriesRejectsBeforeWrite(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	id := mustNewID(t)
	insertPayment(t, pool, id, 100)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	unbalanced := []Entry{
		{PaymentID: id, TxnID: "txn-x", Account: AccountPatient, Amount: -100},
		{PaymentID: id, TxnID: "txn-x", Account: AccountHold, Amount: 99},
	}
	if err := AppendEntries(ctx, tx, unbalanced); !errors.Is(err, ErrUnbalanced) {
		t.Fatalf("AppendEntries() = %v, want ErrUnbalanced", err)
	}

	// Nothing was written, so the count for this payment is zero.
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM ledger_entries WHERE payment_id = $1`, [16]byte(id)).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Fatalf("ledger rows after rejected append = %d, want 0", n)
	}
}

// TestS3DBBackstop inserts one unbalanced row with raw SQL, bypassing the Go
// check. The deferred constraint trigger must reject the COMMIT. This is the
// last line of defense for rule S3.
func TestS3DBBackstop(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	id := mustNewID(t)
	insertPayment(t, pool, id, 100)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// One row only. On its own the txn sums to 50, not zero. The insert
	// itself succeeds, because the check runs at COMMIT.
	if _, err := tx.Exec(ctx,
		`INSERT INTO ledger_entries (payment_id, txn_id, account, amount) VALUES ($1, 'txn-raw', 'hold', 50)`,
		[16]byte(id)); err != nil {
		t.Fatalf("raw insert should succeed until commit: %v", err)
	}

	err = tx.Commit(ctx)
	if err == nil {
		t.Fatal("commit of unbalanced txn succeeded; S3 backstop missing")
	}
	if !strings.Contains(err.Error(), "S3") {
		t.Fatalf("commit error = %v, want it to mention S3", err)
	}
}

// TestS2AppendOnly checks rule S2: after a balanced pair is committed, a
// raw UPDATE and a raw DELETE on ledger_entries must both fail with an error
// that names S2. The rows must also be unchanged afterward.
func TestS2AppendOnly(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	id := mustNewID(t)
	insertPayment(t, pool, id, 100)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := AppendEntries(ctx, tx, []Entry{
		{PaymentID: id, TxnID: "txn-1", Account: AccountPatient, Amount: -100},
		{PaymentID: id, TxnID: "txn-1", Account: AccountHold, Amount: 100},
	}); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// Each statement is sent on the pool, so it runs in autocommit. The
	// row trigger raises an error, and the statement changes nothing.
	tests := []struct {
		name string
		sql  string
	}{
		{name: "update", sql: `UPDATE ledger_entries SET amount = 1`},
		{name: "delete", sql: `DELETE FROM ledger_entries`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := pool.Exec(ctx, tc.sql)
			if err == nil {
				t.Fatalf("%s succeeded on ledger_entries; S2 trigger missing", tc.name)
			}
			if !strings.Contains(err.Error(), "S2") {
				t.Fatalf("%s error = %v, want it to mention S2", tc.name, err)
			}
		})
	}

	// The failed statements must not have changed any row.
	got, err := Balances(ctx, pool, id)
	if err != nil {
		t.Fatalf("Balances: %v", err)
	}
	if got[AccountPatient] != -100 || got[AccountHold] != 100 || got[AccountPharmacy] != 0 {
		t.Fatalf("balances changed after rejected UPDATE/DELETE: %v", got)
	}
}

// TestPaymentIDRoundTrip inserts a payment with a generated id, reads the id
// back through Postgres into a PaymentID, and checks that the value is the
// same. This proves the [16]byte encode and scan paths work for a uuid column.
func TestPaymentIDRoundTrip(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	id := mustNewID(t)
	insertPayment(t, pool, id, 250)

	// Scan into a plain [16]byte, then convert. That keeps the scan
	// independent of named-type handling in pgx.
	var raw [16]byte
	if err := pool.QueryRow(ctx, `SELECT id FROM payments WHERE id = $1`, [16]byte(id)).Scan(&raw); err != nil {
		t.Fatalf("select id: %v", err)
	}
	if got := PaymentID(raw); got != id {
		t.Fatalf("round trip through Postgres: got %s, want %s", got, id)
	}
}
