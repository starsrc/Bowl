//go:build linux

package hostuds

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	wire "github.com/starsrc/bowl/internal/hostuds"
)

func openRootDirFD() (int, error) {
	for {
		fd, err := unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		return fd, err
	}
}

func openat2Pinned(dirFD int, relPath string) (int, error) {
	how := &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS,
	}
	for {
		fd, err := unix.Openat2(dirFD, relPath, how)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		return fd, err
	}
}

func openDirPinned(cleanAbsPath, cleanMountRoot string) (*os.File, *wire.APIError) {
	rootFD, err := openRootDirFD()
	if err != nil {
		return nil, &wire.APIError{
			StatusCode: http.StatusInternalServerError,
			Code:       wire.CodeInternal,
			Message:    fmt.Sprintf("open root directory: %v", err),
		}
	}

	if cleanMountRoot != "" && cleanMountRoot != "/" {
		rootRel := strings.TrimPrefix(cleanMountRoot, "/")
		baseFD, baseErr := openat2Pinned(rootFD, rootRel)
		_ = unix.Close(rootFD)
		if baseErr != nil {
			return nil, mapMountPointOpenError(cleanMountRoot, baseErr)
		}

		rel, relErr := filepath.Rel(cleanMountRoot, cleanAbsPath)
		if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			_ = unix.Close(baseFD)
			return nil, &wire.APIError{
				StatusCode: http.StatusForbidden,
				Code:       wire.CodePermissionDenied,
				Message:    fmt.Sprintf("mount_point %q must reside strictly inside mount root %q", cleanAbsPath, cleanMountRoot),
			}
		}

		targetFD, targetErr := openat2Pinned(baseFD, rel)
		_ = unix.Close(baseFD)
		if targetErr != nil {
			return nil, mapMountPointOpenError(cleanAbsPath, targetErr)
		}
		return os.NewFile(uintptr(targetFD), cleanAbsPath), nil
	}

	rel := strings.TrimPrefix(cleanAbsPath, "/")
	targetFD, targetErr := openat2Pinned(rootFD, rel)
	_ = unix.Close(rootFD)
	if targetErr != nil {
		return nil, mapMountPointOpenError(cleanAbsPath, targetErr)
	}
	return os.NewFile(uintptr(targetFD), cleanAbsPath), nil
}
