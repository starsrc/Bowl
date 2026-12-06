//go:build linux

package guestagent

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	ioctlFIFreeze uintptr = 0xc0045877
	ioctlFIThaw   uintptr = 0xc0045878

	cgroupPollInterval = 5 * time.Millisecond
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

func (linuxSysOps) OpenCgroupFD(path string) (int, error) {
	return unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
}

func (linuxSysOps) CloseCgroupFD(fd int) error {
	return unix.Close(fd)
}

func (linuxSysOps) FreezeCgroup(ctx context.Context, cgroupDir string) error {
	return setCgroupFreezeState(ctx, cgroupDir, true)
}

func (linuxSysOps) ThawCgroup(ctx context.Context, cgroupDir string) error {
	return setCgroupFreezeState(ctx, cgroupDir, false)
}

func setCgroupFreezeState(ctx context.Context, cgroupDir string, freeze bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	val := "0\n"
	if freeze {
		val = "1\n"
	}
	freezePath := filepath.Join(cgroupDir, "cgroup.freeze")
	if err := os.WriteFile(freezePath, []byte(val), 0); err != nil {
		return fmt.Errorf("write %s: %w", freezePath, err)
	}
	eventsPath := filepath.Join(cgroupDir, "cgroup.events")
	for {
		raw, err := os.ReadFile(eventsPath)
		if err != nil {
			return fmt.Errorf("read %s: %w", eventsPath, err)
		}
		if got, ok := parseCgroupFrozen(raw); ok && got == freeze {
			return nil
		}
		timer := time.NewTimer(cgroupPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (linuxSysOps) FIFreeze(fd int) error {
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), ioctlFIFreeze, 0)
	if errno != 0 {
		return errno
	}
	return nil
}

func (linuxSysOps) FIThaw(fd int) error {
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), ioctlFIThaw, 0)
	if errno != 0 {
		return errno
	}
	return nil
}

func (linuxSysOps) AddEntropy(seed []byte) error {
	if len(seed) == 0 {
		return nil
	}
	fd, err := unix.Open("/dev/urandom", unix.O_WRONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open /dev/urandom: %w", err)
	}
	defer func() { _ = unix.Close(fd) }()

	buf := make([]byte, 8+len(seed))
	binary.NativeEndian.PutUint32(buf[0:4], uint32(len(seed)*8))
	binary.NativeEndian.PutUint32(buf[4:8], uint32(len(seed)))
	copy(buf[8:], seed)

	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), uintptr(unix.RNDADDENTROPY), uintptr(unsafe.Pointer(&buf[0])))
	runtime.KeepAlive(buf)
	if errno != 0 {
		return errno
	}
	return nil
}

func (linuxSysOps) NotifyVMGenID(id string) error {
	if id == "" {
		return nil
	}
	fd, err := unix.Open("/dev/urandom", unix.O_WRONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open /dev/urandom for vmgenid: %w", err)
	}
	defer func() { _ = unix.Close(fd) }()
	_, err = unix.Write(fd, []byte(id))
	return err
}

func (linuxSysOps) SetWallClock(t time.Time) error {
	ts := unix.NsecToTimespec(t.UnixNano())
	return unix.ClockSettime(unix.CLOCK_REALTIME, &ts)
}

func (linuxSysOps) DropCaches() error {
	return os.WriteFile("/proc/sys/vm/drop_caches", []byte("3\n"), 0)
}
