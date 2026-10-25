// Package dbtx holds the one definition of DBTX, the small pgx surface that
// read and sweep helpers take. It used to be copied into five packages.
package dbtx

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DBTX is the read and write surface shared by *pgxpool.Pool, *pgx.Conn and
// pgx.Tx. A helper that takes a DBTX runs against a pool outside a
// transaction or against a transaction inside one, so one helper serves the
// locked path and the plain read path. The method set and signatures match
// pgx v5 exactly; the assertions below fail the build if they drift.
type DBTX interface {
	// Exec runs a statement that returns no rows and reports its command tag.
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)

	// Query runs a statement that returns rows. The caller must close them.
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)

	// QueryRow runs a statement that returns at most one row.
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Compile-time checks that the pgx types satisfy DBTX.
var (
	_ DBTX = (*pgxpool.Pool)(nil)
	_ DBTX = (*pgx.Conn)(nil)
	_ DBTX = (pgx.Tx)(nil)
)
