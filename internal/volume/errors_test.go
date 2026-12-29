package volume

import (
	"errors"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

func TestMapTreeErr(t *testing.T) {
	if err := mapTreeErr(nil); err != nil {
		t.Fatalf("mapTreeErr(nil) = %v, want nil", err)
	}

	cases := []struct {
		name string
		in   error
		want error
	}{
		{"nil_context", fstree.ErrNilContext, ErrNilContext},
		{"not_found", fstree.ErrNotFound, ErrNotFound},
		{"already_exists", fstree.ErrAlreadyExists, ErrAlreadyExists},
		{"integrity_mismatch", fstree.ErrIntegrityMismatch, ErrIntegrityMismatch},
		{"read_only", fstree.ErrReadOnly, ErrReadOnly},
		{"not_empty", fstree.ErrNotEmpty, ErrConflict},
		{"not_sealed", fstree.ErrNotSealed, ErrConflict},
		{"invalid_input", fstree.ErrInvalidInput, ErrInvalidInput},
		{"name_too_long", fstree.ErrNameTooLong, ErrInvalidInput},
		{"out_of_range", fstree.ErrOutOfRange, ErrInvalidInput},
		{"not_dir", fstree.ErrNotDir, ErrInvalidInput},
		{"is_dir", fstree.ErrIsDir, ErrInvalidInput},
		{"not_regular", fstree.ErrNotRegular, ErrInvalidInput},
		{"not_symlink", fstree.ErrNotSymlink, ErrInvalidInput},
		{"loop", fstree.ErrLoop, ErrInvalidInput},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mapTreeErr(tc.in)
			if !errors.Is(got, tc.want) {
				t.Fatalf("mapTreeErr(%v) = %v, want errors.Is(_, %v)", tc.in, got, tc.want)
			}
			if !errors.Is(got, tc.in) {
				t.Fatalf("mapTreeErr(%v) = %v, want wrapped original %v", tc.in, got, tc.in)
			}
		})
	}

	other := errors.New("other error")
	if got := mapTreeErr(other); !errors.Is(got, other) {
		t.Fatalf("mapTreeErr(other) = %v, want %v", got, other)
	}
}

func TestValidateOptionsNegativePendingDeleteGrace(t *testing.T) {
	err := validateOptions(Options{
		PendingDeleteGrace: -time.Second,
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("validateOptions() = %v, want ErrInvalidInput", err)
	}
}
