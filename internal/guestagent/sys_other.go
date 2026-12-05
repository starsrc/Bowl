//go:build !linux

package guestagent

import "os"

type unsupportedSysOps struct{}

func DefaultSysOps() SysOps {
	return unsupportedSysOps{}
}

func (unsupportedSysOps) Mount(_, _, _ string, _ uintptr, _ string) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) Unmount(_ string, _ int) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) MkdirAll(path string, perm os.FileMode) error {
	return os.MkdirAll(path, perm)
}

func (unsupportedSysOps) OpenDirFD(_ string) (int, error) {
	return -1, ErrUnsupportedOS
}

func (unsupportedSysOps) CloseFD(_ int) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) PivotRoot(_, _ string) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) Chdir(path string) error {
	return os.Chdir(path)
}
