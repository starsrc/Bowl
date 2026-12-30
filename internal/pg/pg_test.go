package pg_test

import (
	"context"
	"errors"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/pg"
	"github.com/starsrc/bowl/internal/pg/pgtest"
)

func TestMigrate(t *testing.T) {
	ctx := context.Background()
	fsys := fstest.MapFS{
		"migrations/0001_init.sql": &fstest.MapFile{
			Data: []byte(`CREATE TABLE test_mig.items (id INT PRIMARY KEY);`),
		},
	}

	if err := pg.Migrate(ctx, nil, "test_mig", fsys, "migrations"); !errors.Is(err, pg.ErrInvalidInput) {
		t.Fatalf("Migrate(nil pool) = %v, want ErrInvalidInput", err)
	}

	pool := pgtest.OpenPool(t)
	if err := pg.Migrate(ctx, pool, "bad-schema", fsys, "migrations"); !errors.Is(err, pg.ErrInvalidInput) {
		t.Fatalf("Migrate(bad schema) = %v, want ErrInvalidInput", err)
	}
	if err := pg.Migrate(ctx, pool, "test_mig", fsys, "migrations"); err != nil {
		t.Fatalf("Migrate(1) = %v", err)
	}
	if err := pg.Migrate(ctx, pool, "test_mig", fsys, "migrations"); err != nil {
		t.Fatalf("Migrate(2) = %v", err)
	}

	var count int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM test_mig.schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if count != 1 {
		t.Fatalf("schema_migrations count = %d, want 1", count)
	}
}

func TestTx(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.OpenPool(t)

	if _, err := pool.Exec(ctx, `CREATE TABLE tx_items (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	if err := pg.WriteTx(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO tx_items (id) VALUES (1)`)
		return err
	}); err != nil {
		t.Fatalf("WriteTx(commit) = %v", err)
	}

	wantErr := errors.New("abort")
	if err := pg.WriteTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO tx_items (id) VALUES (2)`); err != nil {
			return err
		}
		return wantErr
	}); !errors.Is(err, wantErr) {
		t.Fatalf("WriteTx(rollback) = %v, want %v", err, wantErr)
	}

	var count int
	if err := pg.ReadTx(ctx, pool, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT COUNT(*) FROM tx_items`).Scan(&count)
	}); err != nil {
		t.Fatalf("ReadTx = %v", err)
	}
	if count != 1 {
		t.Fatalf("row count = %d, want 1", count)
	}
}
