package sandbox_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox"
)

func TestValidateSandboxID(t *testing.T) {
	if sandbox.MaxSandboxIDLength != 128 {
		t.Fatalf("MaxSandboxIDLength = %d, want 128", sandbox.MaxSandboxIDLength)
	}

	generated, err := sandbox.GenerateSandboxID()
	if err != nil {
		t.Fatalf("GenerateSandboxID() error = %v", err)
	}
	for _, id := range []sandbox.SandboxID{
		generated,
		"0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a",
		sandbox.SandboxID(strings.Repeat("s", sandbox.MaxSandboxIDLength)),
	} {
		if err := sandbox.ValidateSandboxID(id); err != nil {
			t.Fatalf("ValidateSandboxID(%q) = %v, want nil", id, err)
		}
	}

	invalidCases := []struct {
		name    string
		id      sandbox.SandboxID
		wantMsg string
	}{
		{
			name:    "empty",
			id:      "",
			wantMsg: "sandbox: invalid input: sandbox id must not be empty",
		},
		{
			name:    "too_long",
			id:      sandbox.SandboxID(strings.Repeat("s", sandbox.MaxSandboxIDLength+1)),
			wantMsg: "sandbox: invalid input: sandbox id length 129 exceeds max 128",
		},
		{
			name:    "dot",
			id:      ".",
			wantMsg: `sandbox: invalid input: sandbox id must not be "."`,
		},
		{
			name:    "dot_dot",
			id:      "..",
			wantMsg: `sandbox: invalid input: sandbox id must not be ".."`,
		},
		{
			name:    "invalid_byte",
			id:      "a/b",
			wantMsg: "sandbox: invalid input: sandbox id contains invalid byte 0x2f at index 1",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			err := sandbox.ValidateSandboxID(tc.id)
			if !errors.Is(err, sandbox.ErrInvalidInput) {
				t.Fatalf("ValidateSandboxID(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.id, err)
			}
			if err.Error() != tc.wantMsg {
				t.Fatalf("ValidateSandboxID(%q) error = %q, want %q", tc.id, err.Error(), tc.wantMsg)
			}
		})
	}
}
