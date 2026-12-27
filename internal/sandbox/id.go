package sandbox

import (
	"fmt"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/idval"
)

type SandboxID string

const MaxSandboxIDLength = idval.DefaultMaxLength

func GenerateSandboxID() (SandboxID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("sandbox: generate uuid v7: %w", err)
	}
	return SandboxID(id.String()), nil
}

func ValidateSandboxID(id SandboxID) error {
	return idval.Validate(string(id), "sandbox id", MaxSandboxIDLength, ErrInvalidInput)
}
