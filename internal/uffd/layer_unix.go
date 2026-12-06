//go:build linux || darwin

package uffd

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func openValidatedSnapshotFile(path string, policy FileSecurityPolicy) (*os.File, uint64, error) {
	var lstat unix.Stat_t
	if err := unix.Lstat(path, &lstat); err != nil {
		return nil, 0, fmt.Errorf("%w: lstat %q: %w", ErrInvalidSnapshotFile, path, err)
	}
	if lstat.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, 0, fmt.Errorf("%w: %q is not a regular file", ErrInvalidSnapshotFile, path)
	}
	if err := validateUnixStat(path, &lstat, policy); err != nil {
		return nil, 0, err
	}

	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: open %q: %w", ErrInvalidSnapshotFile, path, err)
	}

	var fstat unix.Stat_t
	if err := unix.Fstat(fd, &fstat); err != nil {
		_ = unix.Close(fd)
		return nil, 0, fmt.Errorf("%w: fstat %q: %w", ErrInvalidSnapshotFile, path, err)
	}
	if fstat.Mode&unix.S_IFMT != unix.S_IFREG || fstat.Dev != lstat.Dev || fstat.Ino != lstat.Ino {
		_ = unix.Close(fd)
		return nil, 0, fmt.Errorf("%w: %q changed identity during open", ErrInvalidSnapshotFile, path)
	}
	if err := validateUnixStat(path, &fstat, policy); err != nil {
		_ = unix.Close(fd)
		return nil, 0, err
	}
	if fstat.Size < 0 {
		_ = unix.Close(fd)
		return nil, 0, fmt.Errorf("%w: %q has negative size", ErrInvalidSnapshotFile, path)
	}
	return os.NewFile(uintptr(fd), path), uint64(fstat.Size), nil
}

func validateUnixStat(path string, st *unix.Stat_t, policy FileSecurityPolicy) error {
	perm := os.FileMode(st.Mode) & os.ModePerm
	if policy.RequireMode0600 && perm != DefaultSnapshotFileMode {
		return fmt.Errorf("%w: %q mode %04o must be %04o", ErrInvalidSnapshotFile, path, perm, DefaultSnapshotFileMode)
	}
	if policy.ExpectedOwner != nil {
		if st.Uid != policy.ExpectedOwner.UID || st.Gid != policy.ExpectedOwner.GID {
			return fmt.Errorf(
				"%w: %q owner %d:%d does not match required %d:%d",
				ErrInvalidSnapshotFile,
				path,
				st.Uid,
				st.Gid,
				policy.ExpectedOwner.UID,
				policy.ExpectedOwner.GID,
			)
		}
	}
	return nil
}
