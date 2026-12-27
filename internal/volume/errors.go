package volume

import (
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/starsrc/bowl/internal/layer"
)

var (
	ErrNilContext        = errors.New("volume: nil context")
	ErrInvalidInput      = errors.New("volume: invalid input")
	ErrNotFound          = errors.New("volume: not found")
	ErrAlreadyExists     = errors.New("volume: already exists")
	ErrConflict          = errors.New("volume: merge conflict")
	ErrQuotaExceeded     = errors.New("volume: quota exceeded")
	ErrProtectedBranch   = errors.New("volume: protected branch")
	ErrUpperClosed       = errors.New("volume: upper layer closed")
	ErrUpperDirty        = errors.New("volume: branch has uncommitted upper changes")
	ErrReadOnly          = errors.New("volume: mount is read-only")
	ErrMountActive       = errors.New("volume: mount active")
	ErrIntegrityMismatch = errors.New("volume: integrity mismatch")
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
	case errors.Is(err, layer.ErrNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, layer.ErrAlreadyExists):
		return fmt.Errorf("%w: %w", ErrAlreadyExists, err)
	case errors.Is(err, layer.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	default:
		return err
	}
}
