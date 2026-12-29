package fstree

import "errors"

var (
	ErrNotFound          = errors.New("fstree: not found")
	ErrAlreadyExists     = errors.New("fstree: already exists")
	ErrReadOnly          = errors.New("fstree: tree is read-only")
	ErrNotSealed         = errors.New("fstree: tree is not sealed")
	ErrNotDir            = errors.New("fstree: not a directory")
	ErrIsDir             = errors.New("fstree: is a directory")
	ErrNotRegular        = errors.New("fstree: not a regular file")
	ErrNotSymlink        = errors.New("fstree: not a symlink")
	ErrNotEmpty          = errors.New("fstree: directory not empty")
	ErrLoop              = errors.New("fstree: too many levels of symbolic links")
	ErrXattrNotFound     = errors.New("fstree: xattr not found")
	ErrNameTooLong       = errors.New("fstree: entry name too long")
	ErrNilContext        = errors.New("fstree: nil context")
	ErrInvalidInput      = errors.New("fstree: invalid input")
	ErrOutOfRange        = errors.New("fstree: offset out of range")
	ErrIntegrityMismatch = errors.New("fstree: integrity mismatch")
)
