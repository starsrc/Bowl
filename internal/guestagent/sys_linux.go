//go:build linux

package guestagent

import (
	"os"

	"golang.org/x/sys/unix"
)

type linuxSysOps struct{}

func DefaultSysOps() SysOps {
	return linuxSysOps{}
}

func (linuxSysOps) Mount(source, target, fstype string, flags uintptr, data string) error {
	return unix.Mount(source, target, fstype, flags, data)
}

func (linuxSysOps) Unmount(target string, flags int) error {
	return unix.Unmount(target, flags)
}

func (linuxSysOps) MkdirAll(path string, perm os.FileMode) error {
	return os.MkdirAll(path, perm)
}

func (linuxSysOps) OpenDirFD(path string) (int, error) {
	return unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
}

func (linuxSysOps) CloseFD(fd int) error {
	return unix.Close(fd)
}

func (linuxSysOps) PivotRoot(newRoot, putOld string) error {
	return unix.PivotRoot(newRoot, putOld)
}

func (linuxSysOps) Chdir(path string) error {
	return unix.Chdir(path)
}
