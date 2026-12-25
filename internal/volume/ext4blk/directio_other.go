//go:build !linux

package ext4blk

import "os"

func createTempDeltaFile(dir, prefix string, _ bool) (*os.File, error) {
	return os.CreateTemp(dir, prefix+"-*.delta")
}
