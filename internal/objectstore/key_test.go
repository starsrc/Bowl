package objectstore_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/objectstore"
)

func TestGenerateObjectKey(t *testing.T) {
	const count = 256
	seen := make(map[objectstore.ObjectKey]struct{}, count)

	for i := range count {
		key, err := objectstore.GenerateObjectKey()
		if err != nil {
			t.Fatalf("GenerateObjectKey() iteration %d error = %v", i, err)
		}
		if err := objectstore.ValidateKey(key); err != nil {
			t.Fatalf("generated key %q failed ValidateKey: %v", key, err)
		}

		parsed, err := uuid.Parse(string(key))
		if err != nil {
			t.Fatalf("generated key %q is not a valid UUID: %v", key, err)
		}
		if parsed.Version() != 7 {
			t.Fatalf("generated key %q UUID version = %d, want 7", key, parsed.Version())
		}
		if _, dup := seen[key]; dup {
			t.Fatalf("duplicate generated key %q", key)
		}
		seen[key] = struct{}{}
	}
}

func TestValidateKey(t *testing.T) {
	for _, key := range []objectstore.ObjectKey{
		"0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a",
		objectstore.ObjectKey(strings.Repeat("k", objectstore.MaxKeyLength)),
	} {
		if err := objectstore.ValidateKey(key); err != nil {
			t.Fatalf("ValidateKey(%q) = %v, want nil", key, err)
		}
	}

	invalidCases := []struct {
		name    string
		key     objectstore.ObjectKey
		wantMsg string
	}{
		{
			name:    "empty",
			key:     "",
			wantMsg: "objectstore: invalid input: key must not be empty",
		},
		{
			name:    "too_long",
			key:     objectstore.ObjectKey(strings.Repeat("k", objectstore.MaxKeyLength+1)),
			wantMsg: "objectstore: invalid input: key length 129 exceeds max 128",
		},
		{
			name:    "dot_dot",
			key:     "..",
			wantMsg: `objectstore: invalid input: key must not be ".."`,
		},
		{
			name:    "invalid_byte",
			key:     "a/b",
			wantMsg: "objectstore: invalid input: key contains invalid byte 0x2f at index 1",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			err := objectstore.ValidateKey(tc.key)
			if !errors.Is(err, objectstore.ErrInvalidInput) {
				t.Fatalf("ValidateKey(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.key, err)
			}
			if err.Error() != tc.wantMsg {
				t.Fatalf("ValidateKey(%q) error = %q, want %q", tc.key, err.Error(), tc.wantMsg)
			}
		})
	}
}

func TestShardPrefix(t *testing.T) {
	keys := []objectstore.ObjectKey{
		"0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a",
		"object-1",
		"alpha_beta.gamma",
	}

	for i := range 10000 {
		candidate := objectstore.ObjectKey(fmt.Sprintf("leadzero-%d", i))
		sum := sha256.Sum256([]byte(candidate))
		if sum[0] < 0x10 && sum[1] < 0x10 {
			keys = append(keys, candidate)
			break
		}
	}

	for _, key := range keys {
		h0, h1 := objectstore.ShardPrefix(key)
		sum := sha256.Sum256([]byte(key))
		wantH0 := hex.EncodeToString(sum[0:1])
		wantH1 := hex.EncodeToString(sum[1:2])

		if h0 != wantH0 || h1 != wantH1 {
			t.Fatalf("ShardPrefix(%q) = (%q, %q), want (%q, %q)", key, h0, h1, wantH0, wantH1)
		}
		if len(h0) != 2 || len(h1) != 2 {
			t.Fatalf("ShardPrefix(%q) lengths = (%d, %d), want (2, 2)", key, len(h0), len(h1))
		}
		if h0 != strings.ToLower(h0) || h1 != strings.ToLower(h1) {
			t.Fatalf("ShardPrefix(%q) = (%q, %q), must be lowercase hex", key, h0, h1)
		}
	}
}

func TestLocalObjectRelPath(t *testing.T) {
	key := objectstore.ObjectKey("0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a")
	h0, h1 := objectstore.ShardPrefix(key)

	localPath, err := objectstore.LocalObjectRelPath(key)
	if err != nil {
		t.Fatalf("LocalObjectRelPath(%q) error = %v", key, err)
	}
	wantLocal := filepath.Join("objects", h0, h1, string(key)+".data")
	if localPath != wantLocal {
		t.Fatalf("LocalObjectRelPath(%q) = %q, want %q", key, localPath, wantLocal)
	}

	for _, bad := range []objectstore.ObjectKey{"", ".", "..", "a/b", objectstore.ObjectKey(strings.Repeat("x", 129))} {
		if _, err := objectstore.LocalObjectRelPath(bad); !errors.Is(err, objectstore.ErrInvalidInput) {
			t.Fatalf("LocalObjectRelPath(%q) error = %v, want ErrInvalidInput", bad, err)
		}
	}
}
