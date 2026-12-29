package fstree_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

func TestConstants(t *testing.T) {
	if fstree.RootIno != 1 {
		t.Fatalf("RootIno = %d, want 1", fstree.RootIno)
	}
	if fstree.MaxTreeIDLength != 128 {
		t.Fatalf("MaxTreeIDLength = %d, want 128", fstree.MaxTreeIDLength)
	}
	if fstree.MaxEntryNameLength != 255 {
		t.Fatalf("MaxEntryNameLength = %d, want 255", fstree.MaxEntryNameLength)
	}
}

func TestValidateTreeID(t *testing.T) {
	for _, id := range []fstree.TreeID{
		"0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a",
		fstree.TreeID(strings.Repeat("k", fstree.MaxTreeIDLength)),
	} {
		if err := fstree.ValidateTreeID(id); err != nil {
			t.Fatalf("ValidateTreeID(%q) = %v, want nil", id, err)
		}
	}

	invalidCases := []struct {
		name    string
		id      fstree.TreeID
		wantMsg string
	}{
		{
			name:    "empty",
			id:      "",
			wantMsg: "fstree: invalid input: tree id must not be empty",
		},
		{
			name:    "too_long",
			id:      fstree.TreeID(strings.Repeat("k", fstree.MaxTreeIDLength+1)),
			wantMsg: "fstree: invalid input: tree id length 129 exceeds max 128",
		},
		{
			name:    "dot_dot",
			id:      "..",
			wantMsg: `fstree: invalid input: tree id must not be ".."`,
		},
		{
			name:    "invalid_byte",
			id:      "a/b",
			wantMsg: "fstree: invalid input: tree id contains invalid byte 0x2f at index 1",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			err := fstree.ValidateTreeID(tc.id)
			if !errors.Is(err, fstree.ErrInvalidInput) {
				t.Fatalf("ValidateTreeID(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.id, err)
			}
			if err.Error() != tc.wantMsg {
				t.Fatalf("ValidateTreeID(%q) error = %q, want %q", tc.id, err.Error(), tc.wantMsg)
			}
		})
	}
}

func TestValidateEntryName(t *testing.T) {
	validCases := []struct {
		name  string
		entry string
	}{
		{name: "simple", entry: "hello.txt"},
		{name: "with_spaces", entry: "my file name.tar.gz"},
		{name: "hidden", entry: ".gitignore"},
		{name: "triple_dot", entry: "..."},
		{name: "inner_dots", entry: "a..b"},
		{name: "backslash", entry: `a\b`},
		{name: "utf8_cjk", entry: "文档说明.md"},
		{name: "utf8_emoji", entry: "bowl_🥣.bin"},
		{name: "max_ascii_255", entry: strings.Repeat("a", 255)},
		{name: "max_utf8_255_bytes", entry: strings.Repeat("中", 85)},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := fstree.ValidateEntryName(tc.entry); err != nil {
				t.Fatalf("ValidateEntryName(%q) = %v, want nil", tc.entry, err)
			}
		})
	}

	invalidCases := []struct {
		name  string
		entry string
	}{
		{name: "empty", entry: ""},
		{name: "dot", entry: "."},
		{name: "dot_dot", entry: ".."},
		{name: "slash_only", entry: "/"},
		{name: "contains_slash", entry: "dir/file"},
		{name: "leading_slash", entry: "/file"},
		{name: "trailing_slash", entry: "file/"},
		{name: "null_only", entry: "\x00"},
		{name: "contains_null", entry: "abc\x00def"},
		{name: "too_long_ascii_256", entry: strings.Repeat("a", 256)},
		{name: "too_long_utf8_258_bytes", entry: strings.Repeat("中", 86)},
		{name: "invalid_utf8_ff", entry: string([]byte{0xff})},
		{name: "invalid_utf8_mid", entry: "abc" + string([]byte{0xc3, 0x28}) + "def"},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := fstree.ValidateEntryName(tc.entry)
			if err == nil {
				t.Fatalf("ValidateEntryName(%q) = nil, want ErrInvalidInput", tc.entry)
			}
			if !errors.Is(err, fstree.ErrInvalidInput) {
				t.Fatalf("ValidateEntryName(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.entry, err)
			}
			if len(tc.entry) > fstree.MaxEntryNameLength {
				if !errors.Is(err, fstree.ErrNameTooLong) {
					t.Fatalf("ValidateEntryName(%q) error = %v, want errors.Is(_, ErrNameTooLong)", tc.entry, err)
				}
			} else if errors.Is(err, fstree.ErrNameTooLong) {
				t.Fatalf("ValidateEntryName(%q) error = %v, unexpected ErrNameTooLong", tc.entry, err)
			}
		})
	}
}

func TestValidateXattrName(t *testing.T) {
	validCases := []struct {
		name string
		attr string
	}{
		{name: "user_ns", attr: "user.comment"},
		{name: "security_ns", attr: "security.selinux"},
		{name: "with_slash", attr: "user.path/key"},
		{name: "dot", attr: "."},
		{name: "dot_dot", attr: ".."},
		{name: "utf8", attr: "user.标签"},
		{name: "long_name", attr: "user." + strings.Repeat("x", 300)},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := fstree.ValidateXattrName(tc.attr); err != nil {
				t.Fatalf("ValidateXattrName(%q) = %v, want nil", tc.attr, err)
			}
		})
	}

	invalidCases := []struct {
		name string
		attr string
	}{
		{name: "empty", attr: ""},
		{name: "null_only", attr: "\x00"},
		{name: "contains_null", attr: "user.foo\x00bar"},
		{name: "invalid_utf8", attr: "user." + string([]byte{0x80, 0xff})},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := fstree.ValidateXattrName(tc.attr)
			if err == nil {
				t.Fatalf("ValidateXattrName(%q) = nil, want ErrInvalidInput", tc.attr)
			}
			if !errors.Is(err, fstree.ErrInvalidInput) {
				t.Fatalf("ValidateXattrName(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.attr, err)
			}
		})
	}
}
