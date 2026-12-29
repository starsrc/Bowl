package pgmigrate

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestRun(t *testing.T) {
	localNilCtx := errors.New("store: nil context")
	localInvalid := errors.New("store: invalid input")
	otherErr := errors.New("store: boom")

	t.Run("nil context returns local ErrNilContext without calling migrateFn", func(t *testing.T) {
		called := false
		err := Run(nil, nil, func(context.Context, *pgxpool.Pool) error {
			called = true
			return nil
		}, localNilCtx, localInvalid)
		if called {
			t.Fatal("migrateFn was called for nil context")
		}
		if !errors.Is(err, localNilCtx) {
			t.Fatalf("Run(nil ctx) = %v, want %v", err, localNilCtx)
		}
	})

	t.Run("nil migrateFn returns wrapped invalid input", func(t *testing.T) {
		err := Run(context.Background(), nil, nil, localNilCtx, localInvalid)
		if !errors.Is(err, localInvalid) || !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("Run(nil migrateFn) = %v, want both localInvalid and ErrInvalidInput", err)
		}
	})

	t.Run("wraps pgmigrate.ErrNilContext with local sentinel", func(t *testing.T) {
		wrapped := fmt.Errorf("inner: %w", ErrNilContext)
		err := Run(context.Background(), nil, func(context.Context, *pgxpool.Pool) error {
			return wrapped
		}, localNilCtx, localInvalid)
		if !errors.Is(err, localNilCtx) || !errors.Is(err, ErrNilContext) {
			t.Fatalf("Run(ErrNilContext) = %v, want both localNilCtx and ErrNilContext", err)
		}
	})

	t.Run("wraps pgmigrate.ErrInvalidInput with local sentinel", func(t *testing.T) {
		wrapped := fmt.Errorf("%w: database pool must not be nil", ErrInvalidInput)
		err := Run(context.Background(), nil, func(context.Context, *pgxpool.Pool) error {
			return wrapped
		}, localNilCtx, localInvalid)
		if !errors.Is(err, localInvalid) || !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("Run(ErrInvalidInput) = %v, want both localInvalid and ErrInvalidInput", err)
		}
	})

	t.Run("passes through unrelated error unchanged", func(t *testing.T) {
		err := Run(context.Background(), nil, func(context.Context, *pgxpool.Pool) error {
			return otherErr
		}, localNilCtx, localInvalid)
		if err != otherErr {
			t.Fatalf("Run(otherErr) = %v, want %v", err, otherErr)
		}
	})

	t.Run("returns nil on success", func(t *testing.T) {
		called := false
		err := Run(context.Background(), nil, func(context.Context, *pgxpool.Pool) error {
			called = true
			return nil
		}, localNilCtx, localInvalid)
		if !called {
			t.Fatal("migrateFn was not called")
		}
		if err != nil {
			t.Fatalf("Run(success) = %v, want nil", err)
		}
	})
}
