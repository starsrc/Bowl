//go:build linux

package uffd

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func checkSparseHole(file *os.File, offset, length uint64) (sparseHoleState, error) {
	nextData, err := unix.Seek(int(file.Fd()), int64(offset), unix.SEEK_DATA)
	if err != nil {
		if errors.Is(err, unix.ENXIO) {
			return sparseHoleConfirmed, nil
		}
		if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP) {
			return sparseSeekUnsupported, nil
		}
		return sparseDataPresent, fmt.Errorf("seek_data at offset %d: %w", offset, err)
	}
	if nextData < 0 || uint64(nextData) >= offset+length {
		return sparseHoleConfirmed, nil
	}
	return sparseDataPresent, nil
}
