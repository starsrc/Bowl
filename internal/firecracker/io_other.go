//go:build !unix

package firecracker

import (
	"fmt"
	"os"
)

func openNoFollowRegularFile(path string) (*os.File, error) {
	return nil, fmt.Errorf("%w: O_NOFOLLOW file open for %q", ErrUnsupportedPlatform, path)
}
