package fstree

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/volume/fstree/metadata"
	"github.com/starsrc/bowl/internal/pg"
)

type Options struct {
	DB                 *pgxpool.Pool
	Objects            ObjectStore
	PendingDeleteGrace time.Duration
}

type Store struct {
	db                 *pgxpool.Pool
	objects            ObjectStore
	now                func() time.Time
	pendingDeleteGrace time.Duration
}

func migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pg.RunMigrate(ctx, db, metadata.Migrate, ErrNilContext, ErrInvalidInput)
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Objects == nil {
		return nil, fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	}
	if opts.PendingDeleteGrace < 0 {
		return nil, fmt.Errorf("%w: PendingDeleteGrace must not be negative", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	return &Store{
		db:                 opts.DB,
		objects:            opts.Objects,
		now:                time.Now,
		pendingDeleteGrace: opts.PendingDeleteGrace,
	}, nil
}
