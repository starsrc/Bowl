//go:build linux

package bowlvs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

const netnsRunDir = "/run/netns"

func enterOrCreateNetNS(name string) error {
	if err := os.MkdirAll(netnsRunDir, 0o755); err != nil {
		return fmt.Errorf("create netns dir %s: %w", netnsRunDir, err)
	}
	nsPath := filepath.Join(netnsRunDir, name)

	fd, err := unix.Open(nsPath, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err == nil {
		setErr := unix.Setns(fd, unix.CLONE_NEWNET)
		_ = unix.Close(fd)
		if setErr == nil {
			return nil
		}
		if !errors.Is(setErr, unix.EINVAL) {
			return fmt.Errorf("setns %s: %w", nsPath, setErr)
		}
	} else if !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("open netns %s: %w", nsPath, err)
	}

	if err = unix.Unshare(unix.CLONE_NEWNET); err != nil {
		return fmt.Errorf("unshare CLONE_NEWNET for %s: %w", name, err)
	}

	f, err := os.OpenFile(nsPath, os.O_CREATE|os.O_RDONLY, 0o444)
	if err != nil {
		return fmt.Errorf("create netns mount target %s: %w", nsPath, err)
	}
	_ = f.Close()

	if err = unix.Mount("/proc/thread-self/ns/net", nsPath, "none", unix.MS_BIND, ""); err != nil {
		return fmt.Errorf("bind-mount netns %s: %w", nsPath, err)
	}
	return nil
}
