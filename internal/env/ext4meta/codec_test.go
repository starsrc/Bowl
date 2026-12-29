package ext4meta_test

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/starsrc/bowl/internal/env/ext4meta"
)

func TestBundleCodec(t *testing.T) {
	inodes, _ := buildRichInodes()
	bundle, err := ext4meta.Synthesize(inodes, 128<<20)
	if err != nil {
		t.Fatalf("Synthesize: %v", err)
	}

	compressed, rawBytes, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	if rawBytes <= 0 || len(compressed) == 0 {
		t.Errorf("EncodeBundle sizes = (raw=%d, compressed=%d), want both > 0", rawBytes, len(compressed))
	}
	decoded, err := ext4meta.DecodeBundle(bytes.NewReader(compressed))
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if !reflect.DeepEqual(decoded, bundle) {
		t.Errorf("DecodeBundle round-trip diverged (metaBlocks=%d/%d dataRuns=%d/%d)",
			len(decoded.MetaBlocks), len(bundle.MetaBlocks),
			len(decoded.DataRuns), len(bundle.DataRuns))
	}

	t.Run("errors", func(t *testing.T) {
		if _, _, err := ext4meta.EncodeBundle(nil); !errors.Is(err, ext4meta.ErrInvalidFormat) {
			t.Errorf("EncodeBundle(nil) error = %v, want ErrInvalidFormat", err)
		}
		if _, _, err := ext4meta.EncodeBundle(&ext4meta.Bundle{DiskSizeBytes: 0, BlockSize: ext4meta.BlockSize}); !errors.Is(err, ext4meta.ErrInvalidFormat) {
			t.Errorf("EncodeBundle(zero disk) error = %v, want ErrInvalidFormat", err)
		}
		cases := []struct {
			name string
			r    io.Reader
		}{
			{"nil_reader", nil},
			{"corrupt", bytes.NewReader([]byte("corrupt"))},
			{"truncated", bytes.NewReader(compressed[:len(compressed)/2])},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := ext4meta.DecodeBundle(tc.r); !errors.Is(err, ext4meta.ErrInvalidFormat) {
					t.Errorf("DecodeBundle(%s) error = %v, want ErrInvalidFormat", tc.name, err)
				}
			})
		}
	})
}
