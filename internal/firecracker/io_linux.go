//go:build linux

package firecracker

import (
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

func copyPreservingSparseness(dst, src *os.File) error {
	info, err := src.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	if size == 0 {
		return nil
	}

	srcFD := int(src.Fd())
	firstData, err := unix.Seek(srcFD, 0, unix.SEEK_DATA)
	if err != nil {
		if errors.Is(err, unix.ENXIO) {
			return dst.Truncate(size)
		}
		if _, seekErr := src.Seek(0, io.SeekStart); seekErr != nil {
			return seekErr
		}
		_, copyErr := io.Copy(dst, src)
		return copyErr
	}

	if truncErr := dst.Truncate(size); truncErr != nil {
		return truncErr
	}

	buf := make([]byte, 64*1024)
	off := firstData
	for off < size {
		holeStart, holeErr := unix.Seek(srcFD, off, unix.SEEK_HOLE)
		if holeErr != nil {
			if errors.Is(holeErr, unix.ENXIO) {
				holeStart = size
			} else {
				return holeErr
			}
		}
		if holeStart > size {
			holeStart = size
		}
		if _, seekErr := src.Seek(off, io.SeekStart); seekErr != nil {
			return seekErr
		}
		if _, seekErr := dst.Seek(off, io.SeekStart); seekErr != nil {
			return seekErr
		}
		if _, copyErr := io.CopyBuffer(dst, io.LimitReader(src, holeStart-off), buf); copyErr != nil {
			return copyErr
		}
		if holeStart >= size {
			break
		}
		nextData, nextErr := unix.Seek(srcFD, holeStart, unix.SEEK_DATA)
		if nextErr != nil {
			if errors.Is(nextErr, unix.ENXIO) {
				break
			}
			return nextErr
		}
		off = nextData
	}
	return nil
}
