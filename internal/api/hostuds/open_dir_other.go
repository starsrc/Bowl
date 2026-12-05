//go:build !linux

package hostuds

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	wire "github.com/starsrc/bowl/internal/hostuds"
)

func openDirPinned(cleanAbsPath, _ string) (*os.File, *wire.APIError) {
	var (
		curFD int
		err   error
	)
	for {
		curFD, err = unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		return nil, &wire.APIError{
			StatusCode: http.StatusInternalServerError,
			Code:       wire.CodeInternal,
			Message:    fmt.Sprintf("open root directory: %v", err),
		}
	}

	parts := strings.Split(strings.TrimPrefix(cleanAbsPath, "/"), "/")
	curPath := ""
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		curPath = curPath + "/" + part
		var (
			nextFD  int
			openErr error
		)
		for {
			nextFD, openErr = unix.Openat(curFD, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			if !errors.Is(openErr, syscall.EINTR) {
				break
			}
		}
		_ = unix.Close(curFD)
		if openErr != nil {
			return nil, mapMountPointOpenError(curPath, openErr)
		}
		curFD = nextFD
	}
	if curPath == "" {
		_ = unix.Close(curFD)
		return nil, &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point cannot be '/'",
		}
	}
	return os.NewFile(uintptr(curFD), cleanAbsPath), nil
}
