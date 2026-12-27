package egress_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/egress"
)

func TestValidatePolicyID(t *testing.T) {
	if egress.MaxIDLength != 128 {
		t.Fatalf("MaxIDLength = %d, want 128", egress.MaxIDLength)
	}

	generated, err := egress.GeneratePolicyID()
	if err != nil {
		t.Fatalf("GeneratePolicyID() error = %v", err)
	}
	for _, id := range []egress.PolicyID{
		generated,
		"0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a",
		egress.PolicyID(strings.Repeat("p", egress.MaxIDLength)),
	} {
		if err := egress.ValidatePolicyID(id); err != nil {
			t.Fatalf("ValidatePolicyID(%q) = %v, want nil", id, err)
		}
	}

	invalidCases := []struct {
		name    string
		id      egress.PolicyID
		wantMsg string
	}{
		{
			name:    "empty",
			id:      "",
			wantMsg: "egress: invalid input: policy id must not be empty",
		},
		{
			name:    "too_long",
			id:      egress.PolicyID(strings.Repeat("p", egress.MaxIDLength+1)),
			wantMsg: "egress: invalid input: policy id length 129 exceeds max 128",
		},
		{
			name:    "dot",
			id:      ".",
			wantMsg: `egress: invalid input: policy id must not be "."`,
		},
		{
			name:    "dot_dot",
			id:      "..",
			wantMsg: `egress: invalid input: policy id must not be ".."`,
		},
		{
			name:    "invalid_byte",
			id:      "a/b",
			wantMsg: "egress: invalid input: policy id contains invalid byte 0x2f at index 1",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			err := egress.ValidatePolicyID(tc.id)
			if !errors.Is(err, egress.ErrInvalidInput) {
				t.Fatalf("ValidatePolicyID(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.id, err)
			}
			if err.Error() != tc.wantMsg {
				t.Fatalf("ValidatePolicyID(%q) error = %q, want %q", tc.id, err.Error(), tc.wantMsg)
			}
		})
	}
}

func TestValidateSecretID(t *testing.T) {
	generated, err := egress.GenerateSecretID()
	if err != nil {
		t.Fatalf("GenerateSecretID() error = %v", err)
	}
	for _, id := range []egress.SecretID{
		generated,
		"0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a",
		egress.SecretID(strings.Repeat("s", egress.MaxIDLength)),
	} {
		if err := egress.ValidateSecretID(id); err != nil {
			t.Fatalf("ValidateSecretID(%q) = %v, want nil", id, err)
		}
	}

	invalidCases := []struct {
		name    string
		id      egress.SecretID
		wantMsg string
	}{
		{
			name:    "empty",
			id:      "",
			wantMsg: "egress: invalid input: secret id must not be empty",
		},
		{
			name:    "too_long",
			id:      egress.SecretID(strings.Repeat("s", egress.MaxIDLength+1)),
			wantMsg: "egress: invalid input: secret id length 129 exceeds max 128",
		},
		{
			name:    "dot",
			id:      ".",
			wantMsg: `egress: invalid input: secret id must not be "."`,
		},
		{
			name:    "dot_dot",
			id:      "..",
			wantMsg: `egress: invalid input: secret id must not be ".."`,
		},
		{
			name:    "invalid_byte",
			id:      "a/b",
			wantMsg: "egress: invalid input: secret id contains invalid byte 0x2f at index 1",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			err := egress.ValidateSecretID(tc.id)
			if !errors.Is(err, egress.ErrInvalidInput) {
				t.Fatalf("ValidateSecretID(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.id, err)
			}
			if err.Error() != tc.wantMsg {
				t.Fatalf("ValidateSecretID(%q) error = %q, want %q", tc.id, err.Error(), tc.wantMsg)
			}
		})
	}
}
