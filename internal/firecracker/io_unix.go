//go:build unix

package firecracker

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func openNoFollowRegularFile(path string) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, fmt.Errorf("%w: %q is a symlink (%w)", ErrUnsafeSnapshotArtifact, path, err)
		}
		return nil, fmt.Errorf("open %q with O_NOFOLLOW: %w", path, err)
	}
	f := os.NewFile(uintptr(fd), path)
	if f == nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("wrap fd for %q", path)
	}
	info, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		return nil, fmt.Errorf("stat %q: %w", path, statErr)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("%w: %q has mode %s", ErrUnsafeSnapshotArtifact, path, info.Mode())
	}
	return f, nil
}
