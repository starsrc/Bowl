//go:build linux

package disk

import (
	"os"
	"syscall"
)

func syncFileData(file *os.File) error {
	return syscall.Fdatasync(int(file.Fd()))
}
