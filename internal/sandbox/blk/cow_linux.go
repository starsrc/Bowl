//go:build linux

package blk

import (
	"os"

	"golang.org/x/sys/unix"
)

const deltaDirectFlag = unix.O_DIRECT

func punchHole(f *os.File, off, length int64) error {
	return unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, off, length)
}

func syncDelta(f *os.File) error {
	return unix.Fdatasync(int(f.Fd()))
}
