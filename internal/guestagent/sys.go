package guestagent

import (
	"errors"
	"os"
)

var (
	ErrUnsupportedOS     = errors.New("guestagent: operation unsupported on this OS")
	ErrAlreadyMounted    = errors.New("guestagent: workspace already mounted")
	ErrProcessNotFound   = errors.New("guestagent: process not found")
	ErrPTYNotFound       = errors.New("guestagent: pty not found")
	ErrWatchNotFound     = errors.New("guestagent: watch not found")
	ErrNoDataLane        = errors.New("guestagent: data lane not connected")
	ErrInvalidArgument   = errors.New("guestagent: invalid argument")
	ErrAgentShuttingDown = errors.New("guestagent: agent shutting down")
)

const (
	MSReadOnly uintptr = 0x1
	MSNoSUID   uintptr = 0x2
	MSNoDev    uintptr = 0x4
	MSNoExec   uintptr = 0x8

	MNTDetach = 0x2
)

type SysOps interface {
	Mount(source, target, fstype string, flags uintptr, data string) error
	Unmount(target string, flags int) error
	MkdirAll(path string, perm os.FileMode) error
	OpenDirFD(path string) (int, error)
	CloseFD(fd int) error
	PivotRoot(newRoot, putOld string) error
	Chdir(path string) error
}
