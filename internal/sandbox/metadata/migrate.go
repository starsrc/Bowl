package metadata

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/pkg/pg"
)

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pg.Migrate(ctx, db, "sandbox", migrationsFS, "sql/migrations")
}
