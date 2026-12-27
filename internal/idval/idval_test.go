package idval_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/idval"
)

func TestDefaultMaxLength(t *testing.T) {
	if idval.DefaultMaxLength != 128 {
		t.Fatalf("DefaultMaxLength = %d, want 128", idval.DefaultMaxLength)
	}
}

func TestValidate(t *testing.T) {
	sentinel := errors.New("test: invalid input")

	validCases := []struct {
		name string
		raw  string
	}{
		{name: "single_alpha", raw: "a"},
		{name: "single_digit", raw: "0"},
		{name: "single_underscore", raw: "_"},
		{name: "single_hyphen", raw: "-"},
		{name: "all_allowed_classes", raw: "AZaz09._-"},
		{name: "uuid_like", raw: "0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a"},
		{name: "triple_dot", raw: "..."},
		{name: "leading_dot", raw: ".hidden"},
		{name: "inner_double_dot", raw: "foo..bar"},
		{name: "max_length_128", raw: strings.Repeat("k", idval.DefaultMaxLength)},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := idval.Validate(tc.raw, "item id", idval.DefaultMaxLength, sentinel); err != nil {
				t.Fatalf("Validate(%q) = %v, want nil", tc.raw, err)
			}
		})
	}

	invalidCases := []struct {
		name    string
		raw     string
		wantMsg string
	}{
		{
			name:    "empty",
			raw:     "",
			wantMsg: "test: invalid input: item id must not be empty",
		},
		{
			name:    "too_long_129",
			raw:     strings.Repeat("k", idval.DefaultMaxLength+1),
			wantMsg: "test: invalid input: item id length 129 exceeds max 128",
		},
		{
			name:    "dot",
			raw:     ".",
			wantMsg: `test: invalid input: item id must not be "."`,
		},
		{
			name:    "dot_dot",
			raw:     "..",
			wantMsg: `test: invalid input: item id must not be ".."`,
		},
		{
			name:    "forward_slash",
			raw:     "a/b",
			wantMsg: "test: invalid input: item id contains invalid byte 0x2f at index 1",
		},
		{
			name:    "backslash",
			raw:     `a\b`,
			wantMsg: "test: invalid input: item id contains invalid byte 0x5c at index 1",
		},
		{
			name:    "traversal",
			raw:     "../secret",
			wantMsg: "test: invalid input: item id contains invalid byte 0x2f at index 2",
		},
		{
			name:    "leading_slash",
			raw:     "/abs",
			wantMsg: "test: invalid input: item id contains invalid byte 0x2f at index 0",
		},
		{
			name:    "space",
			raw:     "foo bar",
			wantMsg: "test: invalid input: item id contains invalid byte 0x20 at index 3",
		},
		{
			name:    "tab",
			raw:     "foo\tbar",
			wantMsg: "test: invalid input: item id contains invalid byte 0x09 at index 3",
		},
		{
			name:    "newline",
			raw:     "foo\nbar",
			wantMsg: "test: invalid input: item id contains invalid byte 0x0a at index 3",
		},
		{
			name:    "null_byte",
			raw:     "foo\x00bar",
			wantMsg: "test: invalid input: item id contains invalid byte 0x00 at index 3",
		},
		{
			name:    "colon",
			raw:     "foo:bar",
			wantMsg: "test: invalid input: item id contains invalid byte 0x3a at index 3",
		},
		{
			name:    "at_sign",
			raw:     "foo@bar",
			wantMsg: "test: invalid input: item id contains invalid byte 0x40 at index 3",
		},
		{
			name:    "asterisk",
			raw:     "foo*bar",
			wantMsg: "test: invalid input: item id contains invalid byte 0x2a at index 3",
		},
		{
			name:    "non_ascii_utf8",
			raw:     "café",
			wantMsg: "test: invalid input: item id contains invalid byte 0xc3 at index 3",
		},
		{
			name:    "cjk_utf8",
			raw:     "对象",
			wantMsg: "test: invalid input: item id contains invalid byte 0xe5 at index 0",
		},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := idval.Validate(tc.raw, "item id", idval.DefaultMaxLength, sentinel)
			if err == nil {
				t.Fatalf("Validate(%q) = nil, want error", tc.raw)
			}
			if !errors.Is(err, sentinel) {
				t.Fatalf("Validate(%q) error = %v, want errors.Is(_, sentinel)", tc.raw, err)
			}
			if err.Error() != tc.wantMsg {
				t.Fatalf("Validate(%q) error = %q, want %q", tc.raw, err.Error(), tc.wantMsg)
			}
		})
	}
}

func TestValidateCustomMaxLenAndOrder(t *testing.T) {
	sentinel := errors.New("custom: invalid")

	if err := idval.Validate("abcd", "token", 4, sentinel); err != nil {
		t.Fatalf("Validate(abcd, maxLen=4) = %v, want nil", err)
	}

	err := idval.Validate("a/bcde", "token", 4, sentinel)
	if !errors.Is(err, sentinel) {
		t.Fatalf("Validate(a/bcde, maxLen=4) error = %v, want errors.Is(_, sentinel)", err)
	}
	wantLenMsg := "custom: invalid: token length 6 exceeds max 4"
	if err.Error() != wantLenMsg {
		t.Fatalf("Validate(a/bcde, maxLen=4) error = %q, want %q", err.Error(), wantLenMsg)
	}

	err = idval.Validate("..", "token", 1, sentinel)
	if !errors.Is(err, sentinel) {
		t.Fatalf("Validate(.., maxLen=1) error = %v, want errors.Is(_, sentinel)", err)
	}
	wantDotLenMsg := "custom: invalid: token length 2 exceeds max 1"
	if err.Error() != wantDotLenMsg {
		t.Fatalf("Validate(.., maxLen=1) error = %q, want %q", err.Error(), wantDotLenMsg)
	}
}
