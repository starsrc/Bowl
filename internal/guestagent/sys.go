package guestagent

import (
	"context"
	"errors"
	"os"
	"time"
)

var (
	ErrUnsupportedOS             = errors.New("guestagent: operation unsupported on this OS")
	ErrAlreadyMounted            = errors.New("guestagent: workspace already mounted")
	ErrWorkspaceNotMounted       = errors.New("guestagent: workspace not mounted")
	ErrProcessNotFound           = errors.New("guestagent: process not found")
	ErrPTYNotFound               = errors.New("guestagent: pty not found")
	ErrWatchNotFound             = errors.New("guestagent: watch not found")
	ErrNoDataLane                = errors.New("guestagent: data lane not connected")
	ErrInvalidArgument           = errors.New("guestagent: invalid argument")
	ErrAgentShuttingDown         = errors.New("guestagent: agent shutting down")
	ErrAgentQuiesced             = errors.New("guestagent: agent is quiesced")
	ErrUnauthorizedVsockPeer     = errors.New("guestagent: unauthorized vsock peer CID")
	ErrPreviewStreamLimitReached = errors.New("guestagent: preview stream limit reached")
)

const (
	MSReadOnly uintptr = 0x1
	MSNoSUID   uintptr = 0x2
	MSNoDev    uintptr = 0x4
	MSNoExec   uintptr = 0x8

	MNTDetach = 0x2

	DefaultWorkloadCgroupDir        = "/sys/fs/cgroup/workload"
	VMAddrCIDHost            uint32 = 2
)

type SysOps interface {
	Mount(source, target, fstype string, flags uintptr, data string) error
	Unmount(target string, flags int) error
	MkdirAll(path string, perm os.FileMode) error
	OpenDirFD(path string) (int, error)
	CloseFD(fd int) error
	PivotRoot(newRoot, putOld string) error
	Chdir(path string) error
	OpenCgroupFD(path string) (int, error)
	CloseCgroupFD(fd int) error
	FreezeCgroup(ctx context.Context, cgroupDir string) error
	ThawCgroup(ctx context.Context, cgroupDir string) error
	FIFreeze(fd int) error
	FIThaw(fd int) error
	AddEntropy(seed []byte) error
	NotifyVMGenID(id string) error
	SetWallClock(t time.Time) error
	DropCaches() error
}
