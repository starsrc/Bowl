//go:build linux

package ext4blk

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func enableDirectIO(f *os.File) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return fmt.Errorf("syscall conn for O_DIRECT: %w", err)
	}
	var setErr error
	err = rc.Control(func(fd uintptr) {
		flags, err := unix.FcntlInt(fd, unix.F_GETFL, 0)
		if err != nil {
			setErr = fmt.Errorf("fcntl(F_GETFL): %w", err)
			return
		}
		if _, err := unix.FcntlInt(fd, unix.F_SETFL, flags|unix.O_DIRECT); err != nil {
			setErr = fmt.Errorf("fcntl(F_SETFL, O_DIRECT): %w", err)
		}
	})
	if err != nil {
		return fmt.Errorf("control fd for O_DIRECT: %w", err)
	}
	return setErr
}
