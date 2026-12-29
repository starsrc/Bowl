package pg

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNilContext   = errors.New("metadata: nil context")
	ErrInvalidInput = errors.New("metadata: invalid input")

	schemaNamePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)
)

const advisoryLockSQL = `SELECT pg_advisory_xact_lock($1)`

func migrationLockID(schema string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("bowl:" + schema + ":migrate"))
	return int64(h.Sum64())
}

func Migrate(ctx context.Context, db *pgxpool.Pool, schema string, migrationsFS fs.FS, migrationsDir string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if !schemaNamePattern.MatchString(schema) {
		return fmt.Errorf("%w: invalid schema name %q", ErrInvalidInput, schema)
	}
	if migrationsFS == nil {
		return fmt.Errorf("%w: migrations filesystem must not be nil", ErrInvalidInput)
	}
	if strings.TrimSpace(migrationsDir) == "" {
		return fmt.Errorf("%w: migrations directory must not be empty", ErrInvalidInput)
	}
	if db == nil {
		return fmt.Errorf("%w: database pool must not be nil", ErrInvalidInput)
	}

	createSchemaSQL := fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", schema)
	createMigrationsTable := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())", schema)
	selectAppliedMigrations := fmt.Sprintf("SELECT version FROM %s.schema_migrations", schema)
	insertAppliedMigration := fmt.Sprintf("INSERT INTO %s.schema_migrations (version) VALUES ($1)", schema)

	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("metadata: begin migration tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	if _, err := tx.Exec(ctx, advisoryLockSQL, migrationLockID(schema)); err != nil {
		return fmt.Errorf("metadata: acquire migration advisory lock: %w", err)
	}
	if _, err := tx.Exec(ctx, createSchemaSQL); err != nil {
		return fmt.Errorf("metadata: create %s schema: %w", schema, err)
	}
	if _, err := tx.Exec(ctx, createMigrationsTable); err != nil {
		return fmt.Errorf("metadata: create schema_migrations table: %w", err)
	}

	applied := make(map[string]struct{})
	rows, err := tx.Query(ctx, selectAppliedMigrations)
	if err != nil {
		return fmt.Errorf("metadata: query applied migrations: %w", err)
	}
	for rows.Next() {
		var version string
		if err := rows.Scan(&version); err != nil {
			rows.Close()
			return fmt.Errorf("metadata: scan applied migration: %w", err)
		}
		applied[version] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("metadata: iterate applied migrations: %w", err)
	}
	rows.Close()

	entries, err := fs.ReadDir(migrationsFS, migrationsDir)
	if err != nil {
		return fmt.Errorf("metadata: read embedded migrations: %w", err)
	}

	versions := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		versions = append(versions, entry.Name())
	}
	slices.Sort(versions)

	for _, version := range versions {
		if _, ok := applied[version]; ok {
			continue
		}
		raw, err := fs.ReadFile(migrationsFS, path.Join(migrationsDir, version))
		if err != nil {
			return fmt.Errorf("metadata: read migration %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, string(raw)); err != nil {
			return fmt.Errorf("metadata: apply migration %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, insertAppliedMigration, version); err != nil {
			return fmt.Errorf("metadata: record migration %s: %w", version, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("metadata: commit migrations: %w", err)
	}
	return nil
}

func RunMigrate(
	ctx context.Context,
	db *pgxpool.Pool,
	migrateFn func(context.Context, *pgxpool.Pool) error,
	errNilContext error,
	errInvalidInput error,
) error {
	if ctx == nil {
		return errNilContext
	}
	if migrateFn == nil {
		return fmt.Errorf("%w: %w: migrate function must not be nil", errInvalidInput, ErrInvalidInput)
	}
	if err := migrateFn(ctx, db); err != nil {
		if errors.Is(err, ErrNilContext) {
			return fmt.Errorf("%w: %w", errNilContext, err)
		}
		if errors.Is(err, ErrInvalidInput) {
			return fmt.Errorf("%w: %w", errInvalidInput, err)
		}
		return err
	}
	return nil
}
