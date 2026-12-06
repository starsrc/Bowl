//go:build !linux

package uffd

import "os"

func checkSparseHole(file *os.File, offset, length uint64) (sparseHoleState, error) {
	_ = file
	_ = offset
	_ = length
	return sparseSeekUnsupported, nil
}
