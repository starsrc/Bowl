package pg

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/pg/pgtest"
)

func TestMigrateInvalidInputs(t *testing.T) {
	validFS := fstest.MapFS{
		"sql/migrations/0001_init.sql": &fstest.MapFile{Data: []byte("SELECT 1;")},
	}

	if err := Migrate(nil, nil, "layer", validFS, "sql/migrations"); !errors.Is(err, ErrNilContext) {
		t.Fatalf("Migrate(nil ctx) = %v, want ErrNilContext", err)
	}
	if err := Migrate(context.Background(), nil, "layer", validFS, "sql/migrations"); !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "database pool must not be nil") {
		t.Fatalf("Migrate(nil pool) = %v, want ErrInvalidInput for nil pool", err)
	}
	if err := Migrate(context.Background(), nil, "layer", nil, "sql/migrations"); !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "migrations filesystem must not be nil") {
		t.Fatalf("Migrate(nil fs) = %v, want ErrInvalidInput for nil fs", err)
	}
	if err := Migrate(context.Background(), nil, "layer", validFS, "   "); !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "migrations directory must not be empty") {
		t.Fatalf("Migrate(empty dir) = %v, want ErrInvalidInput for empty dir", err)
	}

	invalidSchemas := []string{
		"",
		" ",
		"Layer",
		"1layer",
		"layer-1",
		"layer.sub",
		"layer; DROP TABLE users;--",
		"layer\n",
	}
	for _, schema := range invalidSchemas {
		err := Migrate(context.Background(), nil, schema, validFS, "sql/migrations")
		if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "invalid schema name") {
			t.Fatalf("Migrate(schema=%q) = %v, want ErrInvalidInput for invalid schema name", schema, err)
		}
	}
}

func TestMigrationLockIDDeterminism(t *testing.T) {
	schemas := []string{"layer", "volume"}
	seen := make(map[int64]string, len(schemas))

	for _, schema := range schemas {
		h := fnv.New64a()
		_, _ = h.Write([]byte("bowl:" + schema + ":migrate"))
		want := int64(h.Sum64())

		got1 := migrationLockID(schema)
		got2 := migrationLockID(schema)
		if got1 != want || got2 != want {
			t.Fatalf("migrationLockID(%q) = (%d, %d), want %d", schema, got1, got2, want)
		}
		if prev, exists := seen[got1]; exists {
			t.Fatalf("migrationLockID collision between %q and %q: %d", prev, schema, got1)
		}
		seen[got1] = schema
	}
}

func TestMigrateIdempotentAndConcurrent(t *testing.T) {
	pool := pgtest.OpenPool(t)
	migrationsFS := fstest.MapFS{
		"sql/migrations/0002_seed.sql": &fstest.MapFile{
			Data: []byte(`INSERT INTO bowl_migrate_test.items (name) VALUES ('from-0002');`),
		},
		"sql/migrations/0001_init.sql": &fstest.MapFile{
			Data: []byte(`CREATE TABLE bowl_migrate_test.items (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL);`),
		},
		"sql/migrations/README.txt": &fstest.MapFile{
			Data: []byte(`ignored non-sql file`),
		},
		"sql/migrations/nested/0003_ignored.sql": &fstest.MapFile{
			Data: []byte(`INVALID SQL`),
		},
	}

	const workers = 8
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			<-start
			errs <- Migrate(context.Background(), pool, "bowl_migrate_test", migrationsFS, "sql/migrations")
		})
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Migrate failed: %v", err)
		}
	}

	if err := Migrate(context.Background(), pool, "bowl_migrate_test", migrationsFS, "sql/migrations"); err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}

	var migrationCount int
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM bowl_migrate_test.schema_migrations`).Scan(&migrationCount); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if migrationCount != 2 {
		t.Fatalf("schema_migrations count = %d, want 2", migrationCount)
	}

	var itemCount int
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM bowl_migrate_test.items WHERE name = 'from-0002'`).Scan(&itemCount); err != nil {
		t.Fatalf("count items: %v", err)
	}
	if itemCount != 1 {
		t.Fatalf("items count = %d, want 1", itemCount)
	}
}

func TestRunMigrate(t *testing.T) {
	localNilCtx := errors.New("store: nil context")
	localInvalid := errors.New("store: invalid input")
	otherErr := errors.New("store: boom")

	t.Run("nil context returns local ErrNilContext without calling migrateFn", func(t *testing.T) {
		called := false
		err := RunMigrate(nil, nil, func(context.Context, *pgxpool.Pool) error {
			called = true
			return nil
		}, localNilCtx, localInvalid)
		if called {
			t.Fatal("migrateFn was called for nil context")
		}
		if !errors.Is(err, localNilCtx) {
			t.Fatalf("RunMigrate(nil ctx) = %v, want %v", err, localNilCtx)
		}
	})

	t.Run("nil migrateFn returns wrapped invalid input", func(t *testing.T) {
		err := RunMigrate(context.Background(), nil, nil, localNilCtx, localInvalid)
		if !errors.Is(err, localInvalid) || !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("RunMigrate(nil migrateFn) = %v, want both localInvalid and ErrInvalidInput", err)
		}
	})

	t.Run("wraps pg.ErrNilContext with local sentinel", func(t *testing.T) {
		wrapped := fmt.Errorf("inner: %w", ErrNilContext)
		err := RunMigrate(context.Background(), nil, func(context.Context, *pgxpool.Pool) error {
			return wrapped
		}, localNilCtx, localInvalid)
		if !errors.Is(err, localNilCtx) || !errors.Is(err, ErrNilContext) {
			t.Fatalf("RunMigrate(ErrNilContext) = %v, want both localNilCtx and ErrNilContext", err)
		}
	})

	t.Run("wraps pg.ErrInvalidInput with local sentinel", func(t *testing.T) {
		wrapped := fmt.Errorf("%w: database pool must not be nil", ErrInvalidInput)
		err := RunMigrate(context.Background(), nil, func(context.Context, *pgxpool.Pool) error {
			return wrapped
		}, localNilCtx, localInvalid)
		if !errors.Is(err, localInvalid) || !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("RunMigrate(ErrInvalidInput) = %v, want both localInvalid and ErrInvalidInput", err)
		}
	})

	t.Run("passes through unrelated error unchanged", func(t *testing.T) {
		err := RunMigrate(context.Background(), nil, func(context.Context, *pgxpool.Pool) error {
			return otherErr
		}, localNilCtx, localInvalid)
		if err != otherErr {
			t.Fatalf("RunMigrate(otherErr) = %v, want %v", err, otherErr)
		}
	})

	t.Run("returns nil on success", func(t *testing.T) {
		called := false
		err := RunMigrate(context.Background(), nil, func(context.Context, *pgxpool.Pool) error {
			called = true
			return nil
		}, localNilCtx, localInvalid)
		if !called {
			t.Fatal("migrateFn was not called")
		}
		if err != nil {
			t.Fatalf("RunMigrate(success) = %v, want nil", err)
		}
	})
}
