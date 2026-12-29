package pgtest

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type MigrateFunc func(context.Context, *pgxpool.Pool) error

func AssertMigrateInvalidInputs(t *testing.T, migrate MigrateFunc, errNilContext, errInvalidInput error) {
	t.Helper()

	if err := migrate(nil, nil); !errors.Is(err, errNilContext) {
		t.Fatalf("Migrate(nil ctx, nil pool) = %v, want ErrNilContext", err)
	}
	if err := migrate(context.Background(), nil); !errors.Is(err, errInvalidInput) {
		t.Fatalf("Migrate(nil pool) = %v, want ErrInvalidInput", err)
	}
}

func AssertMigrateIdempotentAndConcurrent(t *testing.T, migrate MigrateFunc, errNilContext error, schema string, wantCount int) {
	t.Helper()

	pool := OpenPool(t)

	const workers = 8
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			<-start
			errs <- migrate(context.Background(), pool)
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

	if err := migrate(nil, pool); !errors.Is(err, errNilContext) {
		t.Fatalf("Migrate(nil ctx) = %v, want ErrNilContext", err)
	}
	if err := migrate(context.Background(), pool); err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}

	query := "SELECT COUNT(*) FROM " + pgx.Identifier{schema, "schema_migrations"}.Sanitize()
	var count int
	if err := pool.QueryRow(context.Background(), query).Scan(&count); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if count != wantCount {
		t.Fatalf("schema_migrations count = %d, want %d", count, wantCount)
	}
}
