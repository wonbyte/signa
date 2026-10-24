// Package testdb gives integration tests a connection to a real Postgres
// database.
//
// Tests never create the schema themselves. The project rule is: no
// in-process migration runner. Run `make db/migrations/up service=<svc>`
// first. The helper only connects and wipes the tables between tests, so
// each test starts from an empty but fully migrated database.
package testdb

import (
	"context"
	"fmt"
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
// The returned pool is closed when the test ends. Before the pool is
// returned, every table in tables is truncated so the test starts clean.
// Tables are truncated in one statement with CASCADE, which also resets
// identity columns, so foreign keys between them do not matter.
func Pool(t testing.TB, service string, tables ...string) *pgxpool.Pool {
	t.Helper()

	dsn := os.Getenv(fmt.Sprintf(EnvVar, strings.ToUpper(service)))
	if dsn == "" {
		t.Skipf("set %s to run this test", fmt.Sprintf(EnvVar, strings.ToUpper(service)))
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("testdb: connect: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("testdb: ping: %v", err)
	}

	if len(tables) > 0 {
		// TRUNCATE ... RESTART IDENTITY CASCADE wipes rows and resets id
		// counters so tests can assert on exact ids if they need to.
		// Append-only triggers fire on UPDATE and DELETE, not on TRUNCATE,
		// so this is allowed on ledger tables in tests.
		q := "TRUNCATE " + strings.Join(tables, ", ") + " RESTART IDENTITY CASCADE"
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatalf("testdb: truncate: %v", err)
		}
	}

	return pool
}
