package env

import (
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/starsrc/bowl/internal/layer"
)

var (
	ErrNilContext        = errors.New("env: nil context")
	ErrInvalidInput      = errors.New("env: invalid input")
	ErrNotFound          = errors.New("env: not found")
	ErrAlreadyExists     = errors.New("env: already exists")
	ErrConflict          = errors.New("env: conflict")
	ErrPolicyViolation   = errors.New("env: policy violation")
	ErrIncompatible      = errors.New("env: incompatible")
	ErrIntegrityMismatch = errors.New("env: integrity mismatch")
	ErrClosed            = errors.New("env: closed")
	ErrOutOfRange        = errors.New("env: offset out of range")
	ErrInvalidFormat     = errors.New("env: invalid format")
)

const pgErrCodeUniqueViolation = "23505"

func isUniqueViolation(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == pgErrCodeUniqueViolation
}

func mapNotFoundErr(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func mapLayerErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, layer.ErrNilContext):
		return fmt.Errorf("%w: %w", ErrNilContext, err)
	case errors.Is(err, layer.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	case errors.Is(err, layer.ErrNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, layer.ErrConflict):
		return fmt.Errorf("%w: %w", ErrConflict, err)
	case errors.Is(err, layer.ErrPolicyViolation):
		return fmt.Errorf("%w: %w", ErrPolicyViolation, err)
	case errors.Is(err, layer.ErrIncompatible):
		return fmt.Errorf("%w: %w", ErrIncompatible, err)
	case errors.Is(err, layer.ErrIntegrityMismatch):
		return fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
	default:
		return err
	}
}
