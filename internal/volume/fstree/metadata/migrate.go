package metadata

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/pg"
)

var (
	ErrNilContext   = pg.ErrNilContext
	ErrInvalidInput = pg.ErrInvalidInput
)

const (
	schemaName    = "fstree"
	migrationsDir = "sql/migrations"
)

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pg.Migrate(ctx, db, schemaName, migrationsFS, migrationsDir)
}
