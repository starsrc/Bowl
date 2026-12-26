package metadata

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/pgmigrate"
)

var (
	ErrNilContext   = pgmigrate.ErrNilContext
	ErrInvalidInput = pgmigrate.ErrInvalidInput
)

const (
	schemaName    = "sandbox"
	migrationsDir = "sql/migrations"
)

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pgmigrate.Migrate(ctx, db, schemaName, migrationsFS, migrationsDir)
}
