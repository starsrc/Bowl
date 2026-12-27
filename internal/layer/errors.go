package layer

import "errors"

var (
	ErrNotFound          = errors.New("layer: not found")
	ErrAlreadyExists     = errors.New("layer: already exists")
	ErrReadOnly          = errors.New("layer: layer is read-only")
	ErrNotSealed         = errors.New("layer: layer is not sealed")
	ErrNotDir            = errors.New("layer: not a directory")
	ErrIsDir             = errors.New("layer: is a directory")
	ErrNotRegular        = errors.New("layer: not a regular file")
	ErrNotSymlink        = errors.New("layer: not a symlink")
	ErrNotEmpty          = errors.New("layer: directory not empty")
	ErrLoop              = errors.New("layer: too many levels of symbolic links")
	ErrXattrNotFound     = errors.New("layer: xattr not found")
	ErrNameTooLong       = errors.New("layer: entry name too long")
	ErrNilContext        = errors.New("layer: nil context")
	ErrInvalidInput      = errors.New("layer: invalid input")
	ErrOutOfRange        = errors.New("layer: offset out of range")
	ErrIntegrityMismatch = errors.New("layer: integrity mismatch")
)
