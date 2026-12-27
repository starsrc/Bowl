package sandbox_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox"
)

func TestMaxIDLength(t *testing.T) {
	if got, want := sandbox.MaxIDLength, 128; got != want {
		t.Errorf("MaxIDLength = %d, want %d", got, want)
	}
}

func TestValidateID(t *testing.T) {
	validCases := []struct {
		name string
		id   sandbox.ID
	}{
		{name: "uuid", id: "0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a"},
		{name: "max_length", id: sandbox.ID(strings.Repeat("s", sandbox.MaxIDLength))},
		{name: "short_alnum", id: "sb-1_ok"},
	}
	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := tc.id.Validate(); err != nil {
				t.Errorf("ID(%q).Validate() = %v, want nil", tc.id, err)
			}
		})
	}

	invalidCases := []struct {
		name string
		id   sandbox.ID
	}{
		{name: "empty", id: ""},
		{name: "too_long", id: sandbox.ID(strings.Repeat("s", sandbox.MaxIDLength+1))},
		{name: "dot", id: "."},
		{name: "dot_dot", id: ".."},
		{name: "slash", id: "a/b"},
	}
	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			if err := tc.id.Validate(); !errors.Is(err, sandbox.ErrInvalidInput) {
				t.Errorf("ID(%q).Validate() = %v, want ErrInvalidInput", tc.id, err)
			}
		})
	}
}
