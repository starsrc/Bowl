package pgmigrate

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

func Run(
	ctx context.Context,
	db *pgxpool.Pool,
	migrateFn func(context.Context, *pgxpool.Pool) error,
	errNilContext error,
	errInvalidInput error,
) error {
	if ctx == nil {
		return errNilContext
	}
	if migrateFn == nil {
		return fmt.Errorf("%w: %w: migrate function must not be nil", errInvalidInput, ErrInvalidInput)
	}
	if err := migrateFn(ctx, db); err != nil {
		if errors.Is(err, ErrNilContext) {
			return fmt.Errorf("%w: %w", errNilContext, err)
		}
		if errors.Is(err, ErrInvalidInput) {
			return fmt.Errorf("%w: %w", errInvalidInput, err)
		}
		return err
	}
	return nil
}
