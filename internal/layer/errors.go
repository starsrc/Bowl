package layer

import (
	"errors"

	"github.com/jackc/pgx/v5"
)

var (
	ErrNilContext        = errors.New("layer: nil context")
	ErrInvalidInput      = errors.New("layer: invalid input")
	ErrNotFound          = errors.New("layer: not found")
	ErrIntegrityMismatch = errors.New("layer: integrity mismatch")
	ErrPolicyViolation   = errors.New("layer: policy violation")
	ErrIncompatible      = errors.New("layer: incompatible")
	ErrConflict          = errors.New("layer: conflict")
)

func mapNotFoundErr(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}
