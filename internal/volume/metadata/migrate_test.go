package metadata_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/pg/pgtest"
	"github.com/starsrc/bowl/internal/volume/metadata"
)

func openMigratedDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := pgtest.OpenPool(t)
	if err := metadata.Migrate(t.Context(), pool); err != nil {
		t.Fatalf("metadata.Migrate() error = %v", err)
	}
	return pool
}

func TestMigrateInvalidInputs(t *testing.T) {
	pgtest.AssertMigrateInvalidInputs(t, metadata.Migrate, metadata.ErrNilContext, metadata.ErrInvalidInput)
}

func TestMigrateIdempotentAndConcurrent(t *testing.T) {
	pgtest.AssertMigrateIdempotentAndConcurrent(t, metadata.Migrate, metadata.ErrNilContext, "volume", 1)
}

func TestMigrateOnlyContainsCoreVolumeTables(t *testing.T) {
	pool := openMigratedDB(t)

	for _, absent := range []string{
		"volume.tags",
		"volume.tree_cache_entries",
		"volume.tree_cache_object_refs",
		"volume.tree_cache_pending_object_deletes",
	} {
		var tbl *string
		if err := pool.QueryRow(t.Context(), `SELECT to_regclass($1)::text`, absent).Scan(&tbl); err != nil {
			t.Fatalf("query %s regclass: %v", absent, err)
		}
		if tbl != nil {
			t.Errorf("to_regclass(%q) = %q, want nil", absent, *tbl)
		}
	}
}
