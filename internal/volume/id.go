package volume

import (
	"fmt"
	"path"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/idval"
)

type VolumeID string

type CommitID string

type MountID string

const (
	DefaultBranchName = "main"
	MaxIDLength       = idval.DefaultMaxLength
	MaxRefNameLength  = 128
)

func GenerateVolumeID() (VolumeID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("volume: generate volume uuid v7: %w", err)
	}
	return VolumeID(id.String()), nil
}

func GenerateCommitID() (CommitID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("volume: generate commit uuid v7: %w", err)
	}
	return CommitID(id.String()), nil
}

func GenerateMountID() (MountID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("volume: generate mount uuid v7: %w", err)
	}
	return MountID(id.String()), nil
}

func ValidateVolumeID(id VolumeID) error {
	return idval.Validate(string(id), "volume id", MaxIDLength, ErrInvalidInput)
}

func ValidateCommitID(id CommitID) error {
	return idval.Validate(string(id), "commit id", MaxIDLength, ErrInvalidInput)
}

func ValidateMountID(id MountID) error {
	return idval.Validate(string(id), "mount id", MaxIDLength, ErrInvalidInput)
}

func ValidateRefName(name string) error {
	if len(name) == 0 {
		return fmt.Errorf("%w: ref name must not be empty", ErrInvalidInput)
	}
	if len(name) > MaxRefNameLength {
		return fmt.Errorf("%w: ref name length %d exceeds max %d", ErrInvalidInput, len(name), MaxRefNameLength)
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("%w: ref name is not valid UTF-8", ErrInvalidInput)
	}
	if name == "HEAD" {
		return fmt.Errorf("%w: ref name must not be %q", ErrInvalidInput, name)
	}
	if strings.HasPrefix(name, "/") || strings.HasSuffix(name, "/") {
		return fmt.Errorf("%w: ref name must not start or end with '/'", ErrInvalidInput)
	}
	if strings.Contains(name, "//") {
		return fmt.Errorf("%w: ref name must not contain '//'", ErrInvalidInput)
	}
	if strings.Contains(name, "..") {
		return fmt.Errorf("%w: ref name must not contain '..'", ErrInvalidInput)
	}
	for _, r := range name {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return fmt.Errorf("%w: ref name must not contain control or whitespace characters", ErrInvalidInput)
		}
	}
	for seg := range strings.SplitSeq(name, "/") {
		if seg == "." {
			return fmt.Errorf("%w: ref name must not contain '.' path segment", ErrInvalidInput)
		}
	}
	return nil
}

func NormalizePath(p string) (string, error) {
	if !utf8.ValidString(p) {
		return "", fmt.Errorf("%w: path is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(p, 0) >= 0 {
		return "", fmt.Errorf("%w: path must not contain NUL byte", ErrInvalidInput)
	}
	return path.Clean("/" + p), nil
}
