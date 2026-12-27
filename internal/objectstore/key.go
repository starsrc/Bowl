package objectstore

import (
	"crypto/sha256"
	"fmt"
	"path/filepath"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/idval"
)

const (
	MaxKeyLength = idval.DefaultMaxLength
	hexDigits    = "0123456789abcdef"
)

func GenerateObjectKey() (ObjectKey, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("objectstore: generate uuid v7: %w", err)
	}
	return ObjectKey(id.String()), nil
}

func ValidateKey(key ObjectKey) error {
	return idval.Validate(string(key), "key", MaxKeyLength, ErrInvalidInput)
}

func ShardPrefix(key ObjectKey) (string, string) {
	sum := sha256.Sum256([]byte(key))
	return byteToHex(sum[0]), byteToHex(sum[1])
}

func byteToHex(b byte) string {
	return string([]byte{hexDigits[b>>4], hexDigits[b&0x0f]})
}

func LocalObjectRelPath(key ObjectKey) (string, error) {
	if err := ValidateKey(key); err != nil {
		return "", err
	}
	h0, h1 := ShardPrefix(key)
	return filepath.Join("objects", h0, h1, string(key)+".data"), nil
}
