//go:build !linux

package blk

import "os"

const deltaDirectFlag = 0

func punchHole(*os.File, int64, int64) error {
	return nil
}
