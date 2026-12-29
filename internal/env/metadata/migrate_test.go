package metadata_test

import (
	"testing"

	"github.com/starsrc/bowl/internal/env/metadata"
	"github.com/starsrc/bowl/internal/pg/pgtest"
)

func TestMigrateInvalidInputs(t *testing.T) {
	pgtest.AssertMigrateInvalidInputs(t, metadata.Migrate, metadata.ErrNilContext, metadata.ErrInvalidInput)
}

func TestMigrateIdempotentAndConcurrent(t *testing.T) {
	pgtest.AssertMigrateIdempotentAndConcurrent(t, metadata.Migrate, metadata.ErrNilContext, "env", 1)
}
