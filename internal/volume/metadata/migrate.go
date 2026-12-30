package metadata

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/pg"
)

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pg.Migrate(ctx, db, "volume", migrationsFS, "sql/migrations")
}
