package volume

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestIDValidationRejectsInvalid(t *testing.T) {
	validators := []struct {
		name     string
		validate func(string) error
	}{
		{"ValidateVolumeID", func(s string) error { return ValidateVolumeID(VolumeID(s)) }},
		{"validateCommitID", func(s string) error { return validateCommitID(CommitID(s)) }},
		{"validateMountID", func(s string) error { return validateMountID(MountID(s)) }},
	}
	bad := []string{"", ".", "..", "a/b", "a b", strings.Repeat("a", maxIDLength+1)}
	for _, v := range validators {
		t.Run(v.name, func(t *testing.T) {
			for _, id := range bad {
				if err := v.validate(id); !errors.Is(err, ErrInvalidInput) {
					t.Errorf("%s(%q) = %v, want ErrInvalidInput", v.name, id, err)
				}
			}
		})
	}
}

func TestGenerateIDsAreValid(t *testing.T) {
	tests := []struct {
		name     string
		generate func() (string, error)
		validate func(string) error
	}{
		{
			name:     "volume",
			generate: func() (string, error) { id, err := generateVolumeID(); return string(id), err },
			validate: func(s string) error { return ValidateVolumeID(VolumeID(s)) },
		},
		{
			name:     "commit",
			generate: func() (string, error) { id, err := generateCommitID(); return string(id), err },
			validate: func(s string) error { return validateCommitID(CommitID(s)) },
		},
		{
			name:     "mount",
			generate: func() (string, error) { id, err := generateMountID(); return string(id), err },
			validate: func(s string) error { return validateMountID(MountID(s)) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id, err := tt.generate()
			if err != nil {
				t.Fatalf("generate %s id error = %v", tt.name, err)
			}
			if err := tt.validate(id); err != nil {
				t.Errorf("validate(%q) = %v, want nil", id, err)
			}
		})
	}
}

func TestValidateRefName(t *testing.T) {
	tests := []struct {
		name    string
		wantErr bool
	}{
		{"", true},
		{"HEAD", true},
		{"/lead", true},
		{"trail/", true},
		{"a//b", true},
		{"a..b", true},
		{"a/./b", true},
		{".", true},
		{"with space", true},
		{"with\ttab", true},
		{"with\nnewline", true},
		{"bad\x00nul", true},
		{string([]byte{0xff, 0xfe}), true},
		{strings.Repeat("x", maxRefNameLength+1), true},
		{"main", false},
		{"feature/sub-1_0", false},
		{"v1.2.3", false},
		{"release/2026", false},
	}
	for _, tt := range tests {
		err := ValidateRefName(tt.name)
		switch {
		case tt.wantErr && !errors.Is(err, ErrInvalidInput):
			t.Errorf("ValidateRefName(%q) = %v, want ErrInvalidInput", tt.name, err)
		case !tt.wantErr && err != nil:
			t.Errorf("ValidateRefName(%q) = %v, want nil", tt.name, err)
		}
	}
}

func TestNormalizePath(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{"", "/"},
		{"/", "/"},
		{"a/b", "/a/b"},
		{"/a//b/", "/a/b"},
		{"/a/b/../c", "/a/c"},
		{"../../../x", "/x"},
		{"///./sub///", "/sub"},
	}
	for _, tt := range tests {
		got, err := normalizePath(tt.in)
		if err != nil || got != tt.want {
			t.Errorf("normalizePath(%q) = (%q, %v), want (%q, nil)", tt.in, got, err, tt.want)
		}
	}
	for _, bad := range []string{"a\x00b", string([]byte{0xff})} {
		if _, err := normalizePath(bad); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("normalizePath(%q) error = %v, want ErrInvalidInput", bad, err)
		}
	}
}

func TestConflictErrorWrapsErrConflict(t *testing.T) {
	ce := &ConflictError{Conflicts: []Conflict{
		{Path: "/a", Reason: ConflictBothModified},
		{Path: "/b", Reason: ConflictTypeMismatch},
	}}
	if !errors.Is(ce, ErrConflict) {
		t.Errorf("errors.Is(ConflictError, ErrConflict) = false, want true")
	}
	msg := ce.Error()
	for _, p := range []string{"/a", "/b"} {
		if !strings.Contains(msg, p) {
			t.Errorf("ConflictError.Error() = %q, want it to contain %q", msg, p)
		}
	}
}

func TestMigrateAndNewRejectInvalidInput(t *testing.T) {
	var nilCtx context.Context
	tests := []struct {
		name string
		call func() error
		want error
	}{
		{"Migrate(nil, nil)", func() error { return Migrate(nilCtx, nil) }, ErrNilContext},
		{"Migrate(ctx, nil)", func() error { return Migrate(t.Context(), nil) }, ErrInvalidInput},
		{"New(nil, Options{})", func() error { _, err := New(nilCtx, Options{}); return err }, ErrNilContext},
		{"New(ctx, Options{})", func() error { _, err := New(t.Context(), Options{}); return err }, ErrInvalidInput},
	}
	for _, tt := range tests {
		if err := tt.call(); !errors.Is(err, tt.want) {
			t.Errorf("%s = %v, want %v", tt.name, err, tt.want)
		}
	}
}
