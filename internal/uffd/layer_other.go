//go:build !linux && !darwin

package uffd

import (
	"fmt"
	"os"
)

func openValidatedSnapshotFile(path string, policy FileSecurityPolicy) (*os.File, uint64, error) {
	_ = path
	_ = policy
	return nil, 0, fmt.Errorf("%w: snapshot file layer requires unix", ErrUnsupportedPlatform)
}
