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

func openMountPointPinned(rawPath, mountRoot string) (string, *os.File, *wire.APIError) {
	if rawPath == "" {
		return "", nil, &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point is required",
		}
	}
	if strings.Contains(rawPath, "\x00") {
		return "", nil, &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point must not contain NUL bytes",
		}
	}
	if !filepath.IsAbs(rawPath) {
		return "", nil, &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point must be an absolute path",
		}
	}
	if hasDotDotSegment(rawPath) {
		return "", nil, &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point must not contain '..' path segments",
		}
	}

	cleanPath := filepath.Clean(rawPath)
	if cleanPath == "/" {
		return "", nil, &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "mount_point cannot be '/'",
		}
	}

	cleanRoot := ""
	if mountRoot != "" {
		cleanRoot = filepath.Clean(mountRoot)
		if !isStrictlyInsideRoot(cleanRoot, cleanPath) {
			return "", nil, &wire.APIError{
				StatusCode: http.StatusForbidden,
				Code:       wire.CodePermissionDenied,
				Message:    fmt.Sprintf("mount_point %q must reside strictly inside mount root %q", cleanPath, cleanRoot),
			}
		}
	}

	pinnedDir, err := openDirPinned(cleanPath, cleanRoot)
	if err != nil {
		return "", nil, err
	}
	return cleanPath, pinnedDir, nil
}

func mapMountPointOpenError(path string, err error) *wire.APIError {
	if errors.Is(err, syscall.EXDEV) {
		return &wire.APIError{
			StatusCode: http.StatusForbidden,
			Code:       wire.CodePermissionDenied,
			Message:    fmt.Sprintf("mount_point %q escapes allowed mount root", path),
		}
	}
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
