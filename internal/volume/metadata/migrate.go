package metadata

import (
	"context"
	"embed"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/pg"
)

var (
	ErrNilContext   = pg.ErrNilContext
	ErrInvalidInput = pg.ErrInvalidInput
)

const (
	schemaName    = "volume"
	migrationsDir = "sql/migrations"
)

//go:embed sql/migrations/*.sql
var migrationsFS embed.FS

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pg.Migrate(ctx, db, schemaName, migrationsFS, migrationsDir)
}
