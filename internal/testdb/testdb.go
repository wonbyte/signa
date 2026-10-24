// Package testdb gives integration tests a connection to a real Postgres
// database.
//
// Tests never create the schema themselves. The project rule is: no
// in-process migration runner. Run `make db/migrations/up service=<svc>`
// first. The helper only connects and wipes the tables between tests, so
// each test starts from an empty but fully migrated database.
//
// One database is shared by every test package of a service. `go test ./...`
// runs packages in parallel, so two packages could truncate the same tables
// under each other. To stop that, Pool holds a Postgres advisory lock for
// the whole test. An advisory lock is a named lock the database hands to one
// session at a time. Tests that share a service wait for each other, in any
// package, with no flag to remember.
package testdb

import (
	"context"
	"fmt"
	"hash/fnv"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// EnvVar is the environment variable that holds the test DSN for one
// service. The service name is upper-cased and spliced in, for example
// SIGNA_TEST_PAYMENTS_DSN.
const EnvVar = "SIGNA_TEST_%s_DSN"

// Pool opens a pgxpool to the test database for service, or skips the test
// when the DSN environment variable is not set. Skipping, not failing, keeps
// `go test ./...` green on a machine with no Postgres. CI sets the variable
// so the tests always run there.
//
// Before the pool is returned, Pool takes the advisory lock for service and
// truncates every table in tables, so the test starts clean and no other
// test touches the data while it runs. The lock and the pool are released
// when the test ends.
//
// Tables are truncated in one statement with CASCADE, which also resets
// identity columns, so foreign keys between them do not matter.
func Pool(t testing.TB, service string, tables ...string) *pgxpool.Pool {
	t.Helper()

	name := fmt.Sprintf(EnvVar, strings.ToUpper(service))
	dsn := os.Getenv(name)
	if dsn == "" {
		t.Skipf("set %s to run this test", name)
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("testdb: connect: %v", err)
	}
	t.Cleanup(pool.Close)

	// The advisory lock is session-level, so it must be taken and released
	// on the same connection. Acquire pins one connection for the test and
	// Release hands it back only after the unlock. The pool keeps serving
	// the test from its other connections.
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("testdb: acquire lock connection: %v", err)
	}
	key := lockKey(service)
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", key); err != nil {
		conn.Release()
		t.Fatalf("testdb: advisory lock: %v", err)
	}
	// Cleanups run last-in first-out, so this unlock runs before pool.Close.
	t.Cleanup(func() {
		_, _ = conn.Exec(ctx, "SELECT pg_advisory_unlock($1)", key)
		conn.Release()
	})

	if len(tables) > 0 {
		// Append-only triggers fire on UPDATE and DELETE, not on TRUNCATE,
		// so this is allowed on ledger tables in tests.
		q := "TRUNCATE " + strings.Join(tables, ", ") + " RESTART IDENTITY CASCADE"
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatalf("testdb: truncate: %v", err)
		}
	}

	return pool
}

// lockKey turns a service name into the 64-bit key that pg_advisory_lock
// takes. FNV-1a is stable across runs and processes, which is what matters:
// every test package of a service must compute the same key.
func lockKey(service string) int64 {
	h := fnv.New64a()
	h.Write([]byte(strings.ToLower(service)))
	return int64(h.Sum64())
}
