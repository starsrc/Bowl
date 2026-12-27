package pgmigrate

import (
	"context"
	"errors"
	"hash/fnv"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/starsrc/bowl/internal/objectstore/pgtest"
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
	schemas := []string{"layer", "oci", "volume", "sandbox", "egress"}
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
			Data: []byte(`INSERT INTO pgmigrate_test.items (name) VALUES ('from-0002');`),
		},
		"sql/migrations/0001_init.sql": &fstest.MapFile{
			Data: []byte(`CREATE TABLE pgmigrate_test.items (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL);`),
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
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- Migrate(context.Background(), pool, "pgmigrate_test", migrationsFS, "sql/migrations")
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Migrate failed: %v", err)
		}
	}

	if err := Migrate(context.Background(), pool, "pgmigrate_test", migrationsFS, "sql/migrations"); err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}

	var migrationCount int
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM pgmigrate_test.schema_migrations`).Scan(&migrationCount); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if migrationCount != 2 {
		t.Fatalf("schema_migrations count = %d, want 2", migrationCount)
	}

	var itemCount int
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM pgmigrate_test.items WHERE name = 'from-0002'`).Scan(&itemCount); err != nil {
		t.Fatalf("count items: %v", err)
	}
	if itemCount != 1 {
		t.Fatalf("items count = %d, want 1", itemCount)
	}
}
