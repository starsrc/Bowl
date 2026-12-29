package volume

import (
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

var (
	ErrNilContext        = errors.New("volume: nil context")
	ErrInvalidInput      = errors.New("volume: invalid input")
	ErrNotFound          = errors.New("volume: not found")
	ErrAlreadyExists     = errors.New("volume: already exists")
	ErrConflict          = errors.New("volume: merge conflict")
	ErrQuotaExceeded     = errors.New("volume: quota exceeded")
	ErrProtectedBranch   = errors.New("volume: protected branch")
	ErrUpperClosed       = errors.New("volume: upper tree closed")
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

func mapTreeErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, fstree.ErrNilContext):
		return fmt.Errorf("%w: %w", ErrNilContext, err)
	case errors.Is(err, fstree.ErrNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, fstree.ErrAlreadyExists):
		return fmt.Errorf("%w: %w", ErrAlreadyExists, err)
	case errors.Is(err, fstree.ErrIntegrityMismatch):
		return fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
	case errors.Is(err, fstree.ErrReadOnly):
		return fmt.Errorf("%w: %w", ErrReadOnly, err)
	case errors.Is(err, fstree.ErrNotEmpty),
		errors.Is(err, fstree.ErrNotSealed):
		return fmt.Errorf("%w: %w", ErrConflict, err)
	case errors.Is(err, fstree.ErrInvalidInput),
		errors.Is(err, fstree.ErrNameTooLong),
		errors.Is(err, fstree.ErrOutOfRange),
		errors.Is(err, fstree.ErrNotDir),
		errors.Is(err, fstree.ErrIsDir),
		errors.Is(err, fstree.ErrNotRegular),
		errors.Is(err, fstree.ErrNotSymlink),
		errors.Is(err, fstree.ErrLoop):
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	default:
		return err
	}
}
