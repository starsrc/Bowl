package layer

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/idval"
)

type LayerID string

type Ino uint64

const (
	RootIno            Ino = 1
	MaxLayerIDLength       = idval.DefaultMaxLength
	MaxEntryNameLength     = 255
)

var (
	ErrNilContext        = errors.New("layer: nil context")
	ErrInvalidInput      = errors.New("layer: invalid input")
	ErrOutOfRange        = errors.New("layer: offset out of range")
	ErrIntegrityMismatch = errors.New("layer: integrity mismatch")
)

func GenerateLayerID() (LayerID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("layer: generate uuid v7: %w", err)
	}
	return LayerID(id.String()), nil
}

func ValidateLayerID(id LayerID) error {
	return idval.Validate(string(id), "layer id", MaxLayerIDLength, ErrInvalidInput)
}

func ValidateEntryName(name string) error {
	if len(name) == 0 {
		return fmt.Errorf("%w: entry name must not be empty", ErrInvalidInput)
	}
	if len(name) > MaxEntryNameLength {
		return fmt.Errorf("%w: %w: entry name length %d exceeds max %d", ErrNameTooLong, ErrInvalidInput, len(name), MaxEntryNameLength)
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("%w: entry name is not valid UTF-8", ErrInvalidInput)
	}
	if name == "." || name == ".." {
		return fmt.Errorf("%w: entry name must not be %q", ErrInvalidInput, name)
	}
	if strings.IndexByte(name, '/') >= 0 {
		return fmt.Errorf("%w: entry name must not contain '/'", ErrInvalidInput)
	}
	if strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("%w: entry name must not contain NUL byte", ErrInvalidInput)
	}
	return nil
}

func ValidateXattrName(name string) error {
	if len(name) == 0 {
		return fmt.Errorf("%w: xattr name must not be empty", ErrInvalidInput)
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("%w: xattr name is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("%w: xattr name must not contain NUL byte", ErrInvalidInput)
	}
	return nil
}
