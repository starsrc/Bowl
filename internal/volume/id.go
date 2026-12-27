package volume

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/idval"
)

type VolumeID string

type CommitID string

type MountID string

const (
	maxIDLength      = idval.DefaultMaxLength
	maxRefNameLength = 128
)

func newUUIDv7(kind string) (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("volume: generate %s uuid v7: %w", kind, err)
	}
	return id.String(), nil
}

func generateVolumeID() (VolumeID, error) {
	id, err := newUUIDv7("volume")
	return VolumeID(id), err
}

func generateCommitID() (CommitID, error) {
	id, err := newUUIDv7("commit")
	return CommitID(id), err
}

func generateMountID() (MountID, error) {
	id, err := newUUIDv7("mount")
	return MountID(id), err
}

func ValidateVolumeID(id VolumeID) error {
	return idval.Validate(string(id), "volume id", maxIDLength, ErrInvalidInput)
}

func validateCommitID(id CommitID) error {
	return idval.Validate(string(id), "commit id", maxIDLength, ErrInvalidInput)
}

func validateMountID(id MountID) error {
	return idval.Validate(string(id), "mount id", maxIDLength, ErrInvalidInput)
}

func validateNonEmptyText(label, raw string) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: %s must not be empty", ErrInvalidInput, label)
	}
	if !utf8.ValidString(raw) {
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalidInput, label)
	}
	if strings.IndexByte(raw, 0) >= 0 {
		return fmt.Errorf("%w: %s must not contain NUL byte", ErrInvalidInput, label)
	}
	return nil
}
