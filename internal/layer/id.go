package layer

import (
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/idval"
)

func generateLayerID() (LayerID, error) {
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

func validateIno(ino Ino) error {
	if ino == 0 || ino > math.MaxInt64 {
		return fmt.Errorf("%w: invalid inode number %d", ErrInvalidInput, ino)
	}
	return nil
}

func validateMode(mode uint32) error {
	if mode > 0o7777 {
		return fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, mode)
	}
	return nil
}

func checkRegular(kind Kind) error {
	if kind == KindDir {
		return ErrIsDir
	}
	if kind != KindRegular {
		return ErrNotRegular
	}
	return nil
}
