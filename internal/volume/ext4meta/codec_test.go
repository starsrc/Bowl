package ext4meta_test

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestRawTreeCodec(t *testing.T) {
	inodes, _ := buildRichInodes()

	rawCompressed, rawBytes, err := ext4meta.EncodeRawTree(inodes)
	if err != nil {
		t.Fatalf("EncodeRawTree: %v", err)
	}
	if rawBytes <= 0 || len(rawCompressed) == 0 {
		t.Errorf("EncodeRawTree sizes = (raw=%d, compressed=%d), want both > 0", rawBytes, len(rawCompressed))
	}
	decodedInodes, err := ext4meta.DecodeRawTree(bytes.NewReader(rawCompressed))
	if err != nil {
		t.Fatalf("DecodeRawTree: %v", err)
	}
	if !reflect.DeepEqual(decodedInodes, inodes) {
		t.Errorf("DecodeRawTree returned %d inodes, want %d identical inodes", len(decodedInodes), len(inodes))
	}

	t.Run("errors", func(t *testing.T) {
		cases := []struct {
			name string
			r    io.Reader
		}{
			{"nil_reader", nil},
			{"corrupt", bytes.NewReader([]byte("corrupt"))},
			{"truncated", bytes.NewReader(rawCompressed[:len(rawCompressed)/2])},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := ext4meta.DecodeRawTree(tc.r); !errors.Is(err, ext4meta.ErrInvalidFormat) {
					t.Errorf("DecodeRawTree(%s) error = %v, want ErrInvalidFormat", tc.name, err)
				}
			})
		}
	})
}

func TestBundleCodec(t *testing.T) {
	inodes, _ := buildRichInodes()
	bundle, err := ext4meta.SynthesizeBundle(inodes, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	appendUnwrittenLeaf(&bundle.BaseManifest)

	rawCompressed, _, err := ext4meta.EncodeRawTree(inodes)
	if err != nil {
		t.Fatalf("EncodeRawTree: %v", err)
	}

	ext4Compressed, ext4Bytes, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	if ext4Bytes <= 0 || len(ext4Compressed) == 0 {
		t.Errorf("EncodeBundle sizes = (raw=%d, compressed=%d), want both > 0", ext4Bytes, len(ext4Compressed))
	}
	decodedBundle, err := ext4meta.DecodeBundle(bytes.NewReader(ext4Compressed))
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if !reflect.DeepEqual(decodedBundle, bundle) {
		t.Errorf("DecodeBundle round-trip diverged (metaBlocks=%d/%d dataRuns=%d/%d manifest=%d/%d)",
			len(decodedBundle.MetaBlocks), len(bundle.MetaBlocks),
			len(decodedBundle.DataRuns), len(bundle.DataRuns),
			len(decodedBundle.BaseManifest.Entries), len(bundle.BaseManifest.Entries))
	}
	wantSparse := bundle.BaseManifest.ByPath()["/sparse_multi.bin"]
	gotSparse := decodedBundle.BaseManifest.ByPath()["/sparse_multi.bin"]
	if gotSparse == nil || !reflect.DeepEqual(gotSparse.Ext4Leaves, wantSparse.Ext4Leaves) {
		t.Errorf("decoded /sparse_multi.bin Ext4Leaves = %+v, want %+v", gotSparse, wantSparse.Ext4Leaves)
	}

	t.Run("errors", func(t *testing.T) {
		if _, _, err := ext4meta.EncodeBundle(nil); !errors.Is(err, ext4meta.ErrInvalidFormat) {
			t.Errorf("EncodeBundle(nil) error = %v, want ErrInvalidFormat", err)
		}
		cases := []struct {
			name string
			r    io.Reader
		}{
			{"nil_reader", nil},
			{"corrupt", bytes.NewReader([]byte("corrupt"))},
			{"truncated", bytes.NewReader(ext4Compressed[:len(ext4Compressed)/2])},
			{"raw_tree_magic", bytes.NewReader(rawCompressed)},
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

func TestBaseManifestCodec(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		emptyCompressed, emptyRaw, err := ext4meta.EncodeBaseManifest(&ext4meta.BaseManifest{})
		if err != nil {
			t.Fatalf("EncodeBaseManifest(empty): %v", err)
		}
		if emptyRaw <= 0 || len(emptyCompressed) == 0 {
			t.Errorf("EncodeBaseManifest(empty) sizes = (raw=%d, compressed=%d), want both > 0", emptyRaw, len(emptyCompressed))
		}
		decodedEmpty, err := ext4meta.DecodeBaseManifest(bytes.NewReader(emptyCompressed))
		if err != nil {
			t.Fatalf("DecodeBaseManifest(empty): %v", err)
		}
		if len(decodedEmpty.Entries) != 0 {
			t.Errorf("DecodeBaseManifest(empty) entries = %d, want 0", len(decodedEmpty.Entries))
		}
	})

	inodes, _ := buildRichInodes()
	bundle, err := ext4meta.SynthesizeBundle(inodes, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	appendUnwrittenLeaf(&bundle.BaseManifest)

	manifestCompressed, manifestRaw, err := ext4meta.EncodeBaseManifest(&bundle.BaseManifest)
	if err != nil {
		t.Fatalf("EncodeBaseManifest(rich): %v", err)
	}
	if manifestRaw <= 0 || len(manifestCompressed) == 0 {
		t.Errorf("EncodeBaseManifest(rich) sizes = (raw=%d, compressed=%d), want both > 0", manifestRaw, len(manifestCompressed))
	}
	decodedRich, err := ext4meta.DecodeBaseManifest(bytes.NewReader(manifestCompressed))
	if err != nil {
		t.Fatalf("DecodeBaseManifest(rich): %v", err)
	}
	if !reflect.DeepEqual(decodedRich, &bundle.BaseManifest) {
		t.Errorf("DecodeBaseManifest(rich) entries = %d, want %d identical entries", len(decodedRich.Entries), len(bundle.BaseManifest.Entries))
	}
	if decodedRich.FormatVersion != ext4meta.ManifestFormatV2 {
		t.Errorf("decodedRich.FormatVersion = %d, want %d", decodedRich.FormatVersion, ext4meta.ManifestFormatV2)
	}

	t.Run("v1_compat", func(t *testing.T) {
		v1Manifest := ext4meta.BaseManifest{
			FormatVersion: ext4meta.ManifestFormatV1,
			Entries:       make([]ext4meta.ManifestEntry, len(bundle.BaseManifest.Entries)),
		}
		for i, e := range bundle.BaseManifest.Entries {
			e.MetaLBAs = nil
			v1Manifest.Entries[i] = e
		}
		v1Bytes, _, err := ext4meta.EncodeBaseManifest(&v1Manifest)
		if err != nil {
			t.Fatalf("EncodeBaseManifest(v1): %v", err)
		}
		gotV1, err := ext4meta.DecodeBaseManifest(bytes.NewReader(v1Bytes))
		if err != nil {
			t.Fatalf("DecodeBaseManifest(v1): %v", err)
		}
		if gotV1.FormatVersion != ext4meta.ManifestFormatV1 {
			t.Errorf("gotV1.FormatVersion = %d, want %d", gotV1.FormatVersion, ext4meta.ManifestFormatV1)
		}
		if !reflect.DeepEqual(gotV1, &v1Manifest) {
			t.Errorf("v1 manifest round-trip diverged")
		}

		v1Bundle := *bundle
		v1Bundle.BaseManifest = v1Manifest
		v1BundleBytes, _, err := ext4meta.EncodeBundle(&v1Bundle)
		if err != nil {
			t.Fatalf("EncodeBundle(v1): %v", err)
		}
		gotV1Bundle, err := ext4meta.DecodeBundle(bytes.NewReader(v1BundleBytes))
		if err != nil {
			t.Fatalf("DecodeBundle(v1): %v", err)
		}
		if gotV1Bundle.BaseManifest.FormatVersion != ext4meta.ManifestFormatV1 {
			t.Errorf("gotV1Bundle.BaseManifest.FormatVersion = %d, want %d", gotV1Bundle.BaseManifest.FormatVersion, ext4meta.ManifestFormatV1)
		}
		if !reflect.DeepEqual(gotV1Bundle, &v1Bundle) {
			t.Errorf("v1 bundle round-trip diverged")
		}
	})

	ext4Compressed, _, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}

	t.Run("errors", func(t *testing.T) {
		if _, _, err := ext4meta.EncodeBaseManifest(nil); !errors.Is(err, ext4meta.ErrInvalidFormat) {
			t.Errorf("EncodeBaseManifest(nil) error = %v, want ErrInvalidFormat", err)
		}
		cases := []struct {
			name string
			r    io.Reader
		}{
			{"nil_reader", nil},
			{"corrupt", bytes.NewReader([]byte("corrupt-bytes"))},
			{"truncated", bytes.NewReader(manifestCompressed[:len(manifestCompressed)/2])},
			{"bundle_magic", bytes.NewReader(ext4Compressed)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := ext4meta.DecodeBaseManifest(tc.r); !errors.Is(err, ext4meta.ErrInvalidFormat) {
					t.Errorf("DecodeBaseManifest(%s) error = %v, want ErrInvalidFormat", tc.name, err)
				}
			})
		}
		if _, err := ext4meta.DecodeBundle(bytes.NewReader(manifestCompressed)); !errors.Is(err, ext4meta.ErrInvalidFormat) {
			t.Errorf("DecodeBundle(BMAN) error = %v, want ErrInvalidFormat", err)
		}
	})
}

func TestBaseManifestByPath(t *testing.T) {
	t.Run("nil_empty_rootless", func(t *testing.T) {
		var nilManifest *ext4meta.BaseManifest
		if got := nilManifest.ByPath(); got == nil || len(got) != 0 {
			t.Errorf("(*BaseManifest)(nil).ByPath() = %v, want empty non-nil map", got)
		}
		empty := &ext4meta.BaseManifest{}
		if got := empty.ByPath(); got == nil || len(got) != 0 {
			t.Errorf("empty.ByPath() = %v, want empty non-nil map", got)
		}
		rootless := &ext4meta.BaseManifest{
			Entries: []ext4meta.ManifestEntry{
				{Ext4Ino: 12, TreeIno: 2, Attr: fstree.Attr{Ino: 2, Kind: fstree.KindRegular}},
			},
		}
		if got := rootless.ByPath(); got == nil || len(got) != 0 {
			t.Errorf("rootless.ByPath() = %v, want empty non-nil map", got)
		}
	})

	t.Run("nested_hardlink_orphan_and_cycle", func(t *testing.T) {
		m := &ext4meta.BaseManifest{
			Entries: []ext4meta.ManifestEntry{
				{
					Ext4Ino:  ext4meta.RootIno,
					TreeIno: fstree.RootIno,
					Attr:     fstree.Attr{Ino: fstree.RootIno, Kind: fstree.KindDir},
					Entries: []fstree.DirEntry{
						{Name: "sub", Ino: 2, Kind: fstree.KindDir},
						{Name: "link1", Ino: 3, Kind: fstree.KindRegular},
						{Name: "missing", Ino: 999, Kind: fstree.KindRegular},
					},
				},
				{
					Ext4Ino:  12,
					TreeIno: 2,
					Attr:     fstree.Attr{Ino: 2, Kind: fstree.KindDir},
					Entries: []fstree.DirEntry{
						{Name: "link2", Ino: 3, Kind: fstree.KindRegular},
						{Name: "loop", Ino: fstree.RootIno, Kind: fstree.KindDir},
					},
				},
				{
					Ext4Ino:  13,
					TreeIno: 3,
					Attr:     fstree.Attr{Ino: 3, Kind: fstree.KindRegular},
				},
				{
					Ext4Ino:  14,
					TreeIno: 4,
					Attr:     fstree.Attr{Ino: 4, Kind: fstree.KindRegular},
				},
			},
		}

		got := m.ByPath()
		if got["/"] != &m.Entries[0] {
			t.Errorf("ByPath()[\"/\"] = %p, want %p", got["/"], &m.Entries[0])
		}
		if got["/sub"] != &m.Entries[1] {
			t.Errorf("ByPath()[\"/sub\"] = %p, want %p", got["/sub"], &m.Entries[1])
		}
		if got["/link1"] != &m.Entries[2] || got["/sub/link2"] != &m.Entries[2] {
			t.Errorf("hardlinks = (%p, %p), want both %p", got["/link1"], got["/sub/link2"], &m.Entries[2])
		}
		if got["/sub/loop"] != &m.Entries[0] {
			t.Errorf("ByPath()[\"/sub/loop\"] = %p, want %p", got["/sub/loop"], &m.Entries[0])
		}
		if _, ok := got["/missing"]; ok {
			t.Errorf("ByPath() unexpectedly contains missing child")
		}
		if len(got) != 5 {
			t.Errorf("len(ByPath()) = %d, want 5", len(got))
		}
	})
}
