//go:build !linux

package firecracker

import (
	"io"
	"os"
)

func copyPreservingSparseness(dst, src *os.File) error {
	_, err := io.Copy(dst, src)
	return err
}
