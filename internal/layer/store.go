package layer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer/metadata"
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
	if ctx == nil {
		return ErrNilContext
	}
	if err := metadata.Migrate(ctx, db); err != nil {
		if errors.Is(err, metadata.ErrNilContext) {
			return fmt.Errorf("%w: %w", ErrNilContext, err)
		}
		if errors.Is(err, metadata.ErrInvalidInput) {
			return fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return err
	}
	return nil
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
