package metadata_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/pgmigrate/migratetest"
	"github.com/starsrc/bowl/internal/pgtest"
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
	migratetest.AssertInvalidInputs(t, metadata.Migrate, metadata.ErrNilContext, metadata.ErrInvalidInput)
}

func TestMigrateIdempotentAndConcurrent(t *testing.T) {
	migratetest.AssertIdempotentAndConcurrent(t, metadata.Migrate, metadata.ErrNilContext, "volume", 2)
}

func TestMigrateExcludesVolumeTagsTable(t *testing.T) {
	pool := openMigratedDB(t)

	var tagsTable *string
	if err := pool.QueryRow(t.Context(), `SELECT to_regclass('volume.tags')::text`).Scan(&tagsTable); err != nil {
		t.Fatalf("query volume.tags regclass: %v", err)
	}
	if tagsTable != nil {
		t.Errorf("to_regclass('volume.tags') = %q, want nil", *tagsTable)
	}
}
