package store

import (
	"context"
	"embed"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// migrationLockID is an arbitrary, project-specific key for the Postgres
// session-level advisory lock (pg_advisory_lock) that serialises Migrate
// across concurrent callers. Its value carries no meaning beyond being a
// fixed constant every caller agrees on; it spells "localprx" in ASCII.
const migrationLockID int64 = 0x6C6F63616C707278

// Migrate applies any migration files under migrations/ that have not yet
// been recorded in schema_migrations, in filename order. Running it again
// once all migrations are applied is a no-op.
//
// CREATE TABLE IF NOT EXISTS (and the schema_migrations existence check) is
// not atomic against a concurrent identical statement in Postgres: two
// callers can both observe "not yet applied" and both attempt to run the
// same DDL, and the loser fails with a unique-violation on an internal
// catalog index (e.g. pg_type_typname_nsp_index). To make Migrate safe to
// call concurrently (serve/keys/export can all invoke it against a fresh
// database at once), the whole sequence is wrapped in a Postgres
// session-level advisory lock, acquired and released on a single pooled
// connection so the lock is actually held for every statement run below.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire connection for migration lock: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationLockID); err != nil {
		return fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	defer conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, migrationLockID)

	return applyMigrations(ctx, conn, "")
}

// MigrateTx applies, inside tx, the migrations named up to and including
// upTo ("" means all of them) that schema_migrations does not record yet,
// recording each one. Postgres DDL is transactional, so a rollback of tx
// leaves none of it behind. It takes no advisory lock: the caller owns the
// transaction and whatever concurrency it allows.
func MigrateTx(ctx context.Context, tx pgx.Tx, upTo string) error {
	return applyMigrations(ctx, tx, upTo)
}

// LockMigrationsTx takes the migration advisory lock for the rest of tx
// (pg_advisory_xact_lock on Migrate's key): Migrate elsewhere waits until tx
// ends, and tx waits for a Migrate in progress.
func LockMigrationsTx(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLockID); err != nil {
		return fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	return nil
}

// migrator is what applyMigrations runs statements on: a pooled connection
// (Migrate) or a transaction (MigrateTx).
type migrator interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// applyMigrations runs the missing migrations with name <= upTo ("" = all)
// in filename order, recording each in schema_migrations.
func applyMigrations(ctx context.Context, db migrator, upTo string) error {
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		return err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)

	if _, err := db.Exec(ctx,
		`CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY)`); err != nil {
		return err
	}
	for _, name := range names {
		if upTo != "" && name > upTo {
			break
		}
		var exists bool
		if err := db.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, name).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		body, err := migrationFS.ReadFile("migrations/" + name)
		if err != nil {
			return err
		}
		if _, err := db.Exec(ctx, string(body)); err != nil {
			return fmt.Errorf("migration %s: %w", name, err)
		}
		if _, err := db.Exec(ctx,
			`INSERT INTO schema_migrations(version) VALUES ($1)`, name); err != nil {
			return err
		}
	}
	return nil
}

// PendingMigrations lists, in order, the embedded migrations that
// schema_migrations does not record yet, without changing the database. A
// database without schema_migrations has all of them pending.
func PendingMigrations(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)

	var exists bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('schema_migrations') IS NOT NULL`).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return names, nil
	}
	rows, err := pool.Query(ctx, `SELECT version FROM schema_migrations`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	applied := map[string]bool{}
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		applied[v] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var pending []string
	for _, n := range names {
		if !applied[n] {
			pending = append(pending, n)
		}
	}
	return pending, nil
}
