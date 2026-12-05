package hostuds

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	wire "github.com/starsrc/bowl/internal/hostuds"
)

func hasDotDotSegment(rawPath string) bool {
	return slices.Contains(strings.Split(rawPath, "/"), "..")
}

func isStrictlyInsideRoot(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	if rel == "." || rel == ".." {
		return false
	}
	return !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func validateMountPoint(rawPath, mountRoot string) (string, *wire.APIError) {
	if rawPath == "" {
		return "", &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point is required",
		}
	}
	if strings.Contains(rawPath, "\x00") {
		return "", &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point must not contain NUL bytes",
		}
	}
	if !filepath.IsAbs(rawPath) {
		return "", &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point must be an absolute path",
		}
	}
	if hasDotDotSegment(rawPath) {
		return "", &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point must not contain '..' path segments",
		}
	}

	cleanPath := filepath.Clean(rawPath)
	if cleanPath == "/" {
		return "", &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point cannot be '/'",
		}
	}

	if mountRoot != "" {
		cleanRoot := filepath.Clean(mountRoot)
		if !isStrictlyInsideRoot(cleanRoot, cleanPath) {
			return "", &wire.APIError{
				StatusCode: http.StatusForbidden,
				Code:       wire.CodePermissionDenied,
				Message:    fmt.Sprintf("mount_point %q must reside strictly inside mount root %q", cleanPath, cleanRoot),
			}
		}
	}

	if err := verifyDirNoFollow(cleanPath); err != nil {
		return "", err
	}
	return cleanPath, nil
}

func verifyDirNoFollow(cleanAbsPath string) *wire.APIError {
	curFD, err := unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return &wire.APIError{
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
		nextFD, openErr := unix.Openat(curFD, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		_ = unix.Close(curFD)
		if openErr != nil {
			return mapMountPointOpenError(curPath, openErr)
		}
		curFD = nextFD
	}
	_ = unix.Close(curFD)
	return nil
}

func mapMountPointOpenError(path string, err error) *wire.APIError {
	if errors.Is(err, syscall.ELOOP) {
		return &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    fmt.Sprintf("mount_point %q must not traverse symlinks", path),
		}
	}
	if errors.Is(err, syscall.ENOENT) {
		return &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    fmt.Sprintf("mount_point %q does not exist", path),
		}
	}
	if errors.Is(err, syscall.ENOTDIR) {
		if fi, lerr := os.Lstat(path); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
			return &wire.APIError{
				StatusCode: http.StatusBadRequest,
				Code:       wire.CodeInvalidArgument,
				Message:    fmt.Sprintf("mount_point %q must not traverse symlinks", path),
			}
		}
		return &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    fmt.Sprintf("mount_point %q is not a directory", path),
		}
	}
	if errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) {
		return &wire.APIError{
			StatusCode: http.StatusForbidden,
			Code:       wire.CodePermissionDenied,
			Message:    fmt.Sprintf("mount_point %q cannot be accessed: %v", path, err),
		}
	}
	return &wire.APIError{
		StatusCode: http.StatusBadRequest,
		Code:       wire.CodeInvalidArgument,
		Message:    fmt.Sprintf("invalid mount_point %q: %v", path, err),
	}
}
