//go:build !linux

package guestagent

import (
	"context"
	"os"
	"time"
)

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

func (unsupportedSysOps) OpenCgroupFD(_ string) (int, error) {
	return -1, ErrUnsupportedOS
}

func (unsupportedSysOps) CloseCgroupFD(_ int) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) FreezeCgroup(_ context.Context, _ string) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) ThawCgroup(_ context.Context, _ string) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) FIFreeze(_ int) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) FIThaw(_ int) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) AddEntropy(_ []byte) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) NotifyVMGenID(_ string) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) SetWallClock(_ time.Time) error {
	return ErrUnsupportedOS
}

func (unsupportedSysOps) DropCaches() error {
	return ErrUnsupportedOS
}
