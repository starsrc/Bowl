package control

import (
	"errors"
	"net/http"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume"
)

var (
	errInvalidInput = errors.New("control: invalid input")
	errUnsupported  = errors.New("control: unsupported")
)

func mapError(err error) (int, api.ErrorBody) {
	if err == nil {
		return http.StatusOK, api.ErrorBody{}
	}
	if conflictErr, ok := errors.AsType[*volume.ConflictError](err); ok {
		conflicts := make([]api.MergeConflict, len(conflictErr.Conflicts))
		for i, c := range conflictErr.Conflicts {
			conflicts[i] = api.MergeConflict{
				Path:   c.Path,
				Reason: string(c.Reason),
			}
		}
		return http.StatusConflict, api.ErrorBody{
			Code:      api.CodeConflict,
			Message:   err.Error(),
			Conflicts: conflicts,
		}
	}

	switch {
	case errors.Is(err, volume.ErrMountActive):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeMountActive, Message: err.Error()}
	case errors.Is(err, volume.ErrQuotaExceeded):
		return http.StatusRequestEntityTooLarge, api.ErrorBody{Code: api.CodeQuotaExceeded, Message: err.Error()}
	case errors.Is(err, volume.ErrAlreadyExists),
		errors.Is(err, env.ErrAlreadyExists):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeAlreadyExists, Message: err.Error()}
	case errors.Is(err, errUnsupported):
		return http.StatusNotImplemented, api.ErrorBody{Code: api.CodeUnsupported, Message: err.Error()}
	case errors.Is(err, volume.ErrIntegrityMismatch),
		errors.Is(err, layer.ErrIntegrityMismatch),
		errors.Is(err, env.ErrIntegrityMismatch),
		errors.Is(err, objectstore.ErrIntegrityMismatch):
		return http.StatusUnprocessableEntity, api.ErrorBody{Code: api.CodeIntegrityMismatch, Message: err.Error()}
	case errors.Is(err, layer.ErrPolicyViolation),
		errors.Is(err, env.ErrPolicyViolation):
		return http.StatusUnprocessableEntity, api.ErrorBody{Code: api.CodePolicyViolation, Message: err.Error()}
	case errors.Is(err, layer.ErrIncompatible),
		errors.Is(err, env.ErrIncompatible):
		return http.StatusUnprocessableEntity, api.ErrorBody{Code: api.CodeIncompatible, Message: err.Error()}
	case errors.Is(err, volume.ErrReadOnly),
		errors.Is(err, volume.ErrProtectedBranch):
		return http.StatusForbidden, api.ErrorBody{Code: api.CodeForbidden, Message: err.Error()}
	case errors.Is(err, volume.ErrNotFound),
		errors.Is(err, layer.ErrNotFound),
		errors.Is(err, env.ErrNotFound),
		errors.Is(err, objectstore.ErrNotFound):
		return http.StatusNotFound, api.ErrorBody{Code: api.CodeNotFound, Message: err.Error()}
	case errors.Is(err, volume.ErrConflict),
		errors.Is(err, volume.ErrUpperClosed),
		errors.Is(err, volume.ErrUpperDirty),
		errors.Is(err, layer.ErrConflict),
		errors.Is(err, env.ErrConflict):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeConflict, Message: err.Error()}
	case errors.Is(err, errInvalidInput),
		errors.Is(err, volume.ErrInvalidInput),
		errors.Is(err, layer.ErrInvalidInput),
		errors.Is(err, env.ErrInvalidInput),
		errors.Is(err, env.ErrInvalidFormat),
		errors.Is(err, env.ErrOutOfRange),
		errors.Is(err, objectstore.ErrInvalidInput):
		return http.StatusBadRequest, api.ErrorBody{Code: api.CodeInvalidInput, Message: err.Error()}
	default:
		return http.StatusInternalServerError, api.ErrorBody{Code: api.CodeInternal, Message: err.Error()}
	}
}
