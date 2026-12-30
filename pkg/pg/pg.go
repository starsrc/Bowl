package pg

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"path"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrInvalidInput = errors.New("pg: invalid input")

	schemaNamePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)
)

func Migrate(ctx context.Context, db *pgxpool.Pool, schema string, migrationsFS fs.FS, migrationsDir string) error {
	if db == nil {
		return fmt.Errorf("%w: database pool must not be nil", ErrInvalidInput)
	}
	if !schemaNamePattern.MatchString(schema) {
		return fmt.Errorf("%w: invalid schema name %q", ErrInvalidInput, schema)
	}

	h := fnv.New64a()
	_, _ = h.Write([]byte("bowl:" + schema + ":migrate"))

	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("pg: begin migration tx: %w", err)
	}
	defer tx.Rollback(context.Background())

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, int64(h.Sum64())); err != nil {
		return fmt.Errorf("pg: acquire migration lock: %w", err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", schema)); err != nil {
		return fmt.Errorf("pg: create %s schema: %w", schema, err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())", schema)); err != nil {
		return fmt.Errorf("pg: create schema_migrations table: %w", err)
	}

	rows, err := tx.Query(ctx, fmt.Sprintf("SELECT version FROM %s.schema_migrations", schema))
	if err != nil {
		return fmt.Errorf("pg: query applied migrations: %w", err)
	}
	applied := make(map[string]struct{})
	for rows.Next() {
		var version string
		if err := rows.Scan(&version); err != nil {
			rows.Close()
			return fmt.Errorf("pg: scan applied migration: %w", err)
		}
		applied[version] = struct{}{}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return fmt.Errorf("pg: iterate applied migrations: %w", err)
	}

	entries, err := fs.ReadDir(migrationsFS, migrationsDir)
	if err != nil {
		return fmt.Errorf("pg: read embedded migrations: %w", err)
	}

	insertSQL := fmt.Sprintf("INSERT INTO %s.schema_migrations (version) VALUES ($1)", schema)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		version := entry.Name()
		if _, ok := applied[version]; ok {
			continue
		}
		raw, err := fs.ReadFile(migrationsFS, path.Join(migrationsDir, version))
		if err != nil {
			return fmt.Errorf("pg: read migration %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, string(raw)); err != nil {
			return fmt.Errorf("pg: apply migration %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, insertSQL, version); err != nil {
			return fmt.Errorf("pg: record migration %s: %w", version, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("pg: commit migrations: %w", err)
	}
	return nil
}

func ReadTx(ctx context.Context, db *pgxpool.Pool, fn func(tx pgx.Tx) error) error {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	return fn(tx)
}

func WriteTx(ctx context.Context, db *pgxpool.Pool, fn func(tx pgx.Tx) error) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
