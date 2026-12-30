package idval_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/idval"
)

func TestValidate(t *testing.T) {
	sentinel := errors.New("test: invalid")

	for _, valid := range []string{"AZaz09._-", strings.Repeat("k", idval.DefaultMaxLength)} {
		if err := idval.Validate(valid, "id", sentinel); err != nil {
			t.Fatalf("Validate(%q) = %v, want nil", valid, err)
		}
	}

	for _, invalid := range []string{"", strings.Repeat("k", idval.DefaultMaxLength+1), ".", "..", "a/b"} {
		if err := idval.Validate(invalid, "id", sentinel); !errors.Is(err, sentinel) {
			t.Fatalf("Validate(%q) = %v, want %v", invalid, err, sentinel)
		}
	}
}
