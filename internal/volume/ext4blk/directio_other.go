//go:build !linux

package ext4blk

import "os"

func enableDirectIO(_ *os.File) error {
	return nil
}
