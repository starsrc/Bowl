package egress_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/egress"
)

func TestMaxIDLength(t *testing.T) {
	t.Parallel()
	if egress.MaxIDLength != 128 {
		t.Errorf("MaxIDLength = %d, want 128", egress.MaxIDLength)
	}
}

func assertIDValidation[T ~string](
	t *testing.T,
	generate func() (T, error),
	validate func(T) error,
	fillChar string,
) {
	t.Helper()

	generated, err := generate()
	if err != nil {
		t.Fatalf("generate() error = %v", err)
	}

	validCases := []struct {
		name string
		id   T
	}{
		{name: "generated", id: generated},
		{name: "uuid", id: "0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a"},
		{name: "max_length", id: T(strings.Repeat(fillChar, egress.MaxIDLength))},
	}
	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := validate(tc.id); err != nil {
				t.Errorf("validate(%q) = %v, want nil", tc.id, err)
			}
		})
	}

	invalidCases := []struct {
		name string
		id   T
	}{
		{name: "empty", id: ""},
		{name: "too_long", id: T(strings.Repeat(fillChar, egress.MaxIDLength+1))},
		{name: "dot", id: "."},
		{name: "dot_dot", id: ".."},
		{name: "invalid_byte", id: "a/b"},
	}
	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := validate(tc.id)
			if !errors.Is(err, egress.ErrInvalidInput) {
				t.Errorf("validate(%q) = %v, want errors.Is(_, ErrInvalidInput)", tc.id, err)
			}
		})
	}
}

func TestValidatePolicyID(t *testing.T) {
	t.Parallel()
	assertIDValidation(t, egress.GeneratePolicyID, egress.ValidatePolicyID, "p")
}

func TestValidateSecretID(t *testing.T) {
	t.Parallel()
	assertIDValidation(t, egress.GenerateSecretID, egress.ValidateSecretID, "s")
}
