package env

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
)

func TestBlobManifestCodec(t *testing.T) {
	m := &BlobManifest{
		BlobDigest:  digest.FromString("blob-1"),
		DiffID:      digest.FromString("diff-1"),
		DetectedABI: layer.ABIMusl,
		Entries: []BlobEntry{
			{
				Path:      "/etc",
				Kind:      layer.TarEntryDir,
				Mode:      0o755,
				ModTimeNs: time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC).UnixNano(),
			},
			{
				Path:   "/etc/conf",
				Kind:   layer.TarEntryRegular,
				Mode:   0o644,
				UID:    1000,
				GID:    1000,
				Size:   12,
				Xattrs: map[string][]byte{"user.role": []byte("cfg")},
				Extents: []ext4meta.FileExtent{
					{FileOffset: 0, Length: 12, Key: objectstore.ObjectKey("01900000-0000-7000-8000-000000000001"), ObjectOffset: 0},
				},
			},
		},
	}

	raw, err := encodeBlobManifest(m)
	if err != nil {
		t.Fatalf("encodeBlobManifest() error = %v", err)
	}
	got, err := decodeBlobManifest(raw)
	if err != nil {
		t.Fatalf("decodeBlobManifest() error = %v", err)
	}
	if !reflect.DeepEqual(got, m) {
		t.Errorf("BlobManifest round-trip mismatch:\ngot  %+v\nwant %+v", got, m)
	}

	for name, bad := range map[string][]byte{
		"empty":     nil,
		"bad_magic": []byte("NOPE\x01abc"),
		"bad_ver":   []byte("BBLM\x09abc"),
		"corrupt":   append([]byte("BBLM\x01"), []byte("not-zstd")...),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeBlobManifest(bad); !errors.Is(err, ErrInvalidFormat) {
				t.Errorf("decodeBlobManifest(%s) error = %v, want ErrInvalidFormat", name, err)
			}
		})
	}
}

func TestMemFSMergeWhiteoutsHardlinksAndPolicies(t *testing.T) {
	now := time.Date(2026, 12, 29, 1, 0, 0, 0, time.UTC)
	fs := newMemFS(now)

	keyA := objectstore.ObjectKey("01900000-0000-7000-8000-000000000011")
	keyB := objectstore.ObjectKey("01900000-0000-7000-8000-000000000012")
	keyC := objectstore.ObjectKey("01900000-0000-7000-8000-000000000013")

	base := &BlobManifest{
		Entries: []BlobEntry{
			{Path: "/etc", Kind: layer.TarEntryDir, Mode: 0o755},
			{Path: "/etc/a.txt", Kind: layer.TarEntryRegular, Mode: 0o644, Size: 5, Extents: []ext4meta.FileExtent{{Length: 5, Key: keyA}}},
			{Path: "/etc/a-link.txt", Kind: layer.TarEntryHardlink, LinkTarget: "/etc/a.txt"},
			{Path: "/etc/remove-me.txt", Kind: layer.TarEntryRegular, Mode: 0o644, Size: 3, Extents: []ext4meta.FileExtent{{Length: 3, Key: keyA}}},
			{Path: "/var/cache", Kind: layer.TarEntryDir, Mode: 0o755},
			{Path: "/var/cache/old1", Kind: layer.TarEntryRegular, Mode: 0o644, Size: 2, Extents: []ext4meta.FileExtent{{Length: 2, Key: keyA}}},
			{Path: "/var/cache/old2", Kind: layer.TarEntryRegular, Mode: 0o644, Size: 2, Extents: []ext4meta.FileExtent{{Length: 2, Key: keyA}}},
			{Path: "/usr/bin/sudo", Kind: layer.TarEntryRegular, Mode: 0o4755, Size: 4, Extents: []ext4meta.FileExtent{{Length: 4, Key: keyA}}},
			{Path: "/usr/bin/ping", Kind: layer.TarEntryRegular, Mode: 0o755, Size: 4, Xattrs: map[string][]byte{"security.capability": []byte("cap")}, Extents: []ext4meta.FileExtent{{Length: 4, Key: keyA}}},
			{Path: "/dev/null", Kind: layer.TarEntryChar, Mode: 0o666, DevMajor: 1, DevMinor: 3},
		},
	}
	if err := fs.applyBlobManifest(base, layer.KindRootfs, "/", "/", ""); err != nil {
		t.Fatalf("apply base rootfs error = %v", err)
	}

	nA := fs.lookup("/etc/a.txt")
	nALink := fs.lookup("/etc/a-link.txt")
	if nA == nil || nALink == nil || nA.ino != nALink.ino || nA.nlink != 2 {
		t.Fatalf("hardlink state = (%v, %v), want shared ino with nlink=2", nA, nALink)
	}

	rootfsLayer2 := &BlobManifest{
		Entries: []BlobEntry{
			{Path: "/var/cache/fresh", Kind: layer.TarEntryRegular, Mode: 0o644, Size: 6, Extents: []ext4meta.FileExtent{{Length: 6, Key: keyB}}},
			{Path: "/etc/a.txt", Kind: layer.TarEntryRegular, Mode: 0o600, Size: 7, Extents: []ext4meta.FileExtent{{Length: 7, Key: keyB}}},
			{Path: "/etc/a.txt", Kind: layer.TarEntryWhiteout},
			{Path: "/etc/remove-me.txt", Kind: layer.TarEntryWhiteout},
			{Path: "/var/cache", Kind: layer.TarEntryOpaqueDir},
		},
	}
	if err := fs.applyBlobManifest(rootfsLayer2, layer.KindRootfs, "/", "/", ""); err != nil {
		t.Fatalf("apply rootfsLayer2 error = %v", err)
	}
	if fs.lookup("/etc/remove-me.txt") != nil {
		t.Errorf("/etc/remove-me.txt should have been removed by whiteout")
	}
	if fs.lookup("/var/cache/old1") != nil || fs.lookup("/var/cache/old2") != nil {
		t.Errorf("/var/cache old entries should have been cleared by opaque whiteout")
	}
	if fs.lookup("/var/cache/fresh") == nil {
		t.Errorf("/var/cache/fresh missing after opaque dir")
	}
	newA := fs.lookup("/etc/a.txt")
	oldLink := fs.lookup("/etc/a-link.txt")
	if newA == nil || oldLink == nil || newA.ino == oldLink.ino || oldLink.nlink != 1 || oldLink.extents[0].Key != keyA || newA.extents[0].Key != keyB {
		t.Errorf("overwrite did not preserve independent hardlink inode: newA=%+v oldLink=%+v", newA, oldLink)
	}

	dataLayer := &BlobManifest{
		Entries: []BlobEntry{
			{Path: "/", Kind: layer.TarEntryDir, Mode: 0o755},
			{Path: "/data", Kind: layer.TarEntryDir, Mode: 0o755},
			{Path: "/data/file.txt", Kind: layer.TarEntryRegular, Mode: 0o644, Size: 9, Extents: []ext4meta.FileExtent{{Length: 9, Key: keyC}}},
		},
	}
	if err := fs.applyBlobManifest(dataLayer, layer.KindData, "/data", "/workspace/data", StrategyStrict); err != nil {
		t.Fatalf("apply dataLayer error = %v", err)
	}
	if fs.lookup("/workspace/data/file.txt") == nil {
		t.Fatalf("remapped /workspace/data/file.txt not found")
	}

	if err := fs.applyBlobManifest(dataLayer, layer.KindData, "/data", "/workspace/data", StrategyStrict); !errors.Is(err, ErrConflict) {
		t.Errorf("strict conflict error = %v, want ErrConflict", err)
	}
	if err := fs.applyBlobManifest(dataLayer, layer.KindData, "/data", "/workspace/data", StrategyOverwrite); err != nil {
		t.Errorf("overwrite error = %v, want nil", err)
	}

	t.Run("policy_violations", func(t *testing.T) {
		cases := []struct {
			name    string
			kind    layer.Kind
			src     string
			dst     string
			strat   ConflictStrategy
			entries []BlobEntry
		}{
			{
				name:  "tool_whiteout",
				kind:  layer.KindTool,
				src:   "/opt/bowl/tools/t",
				dst:   "/opt/bowl/tools/t",
				strat: StrategyStrict,
				entries: []BlobEntry{
					{Path: "/opt/bowl/tools/t/x", Kind: layer.TarEntryWhiteout},
				},
			},
			{
				name:  "strict_data_whiteout",
				kind:  layer.KindData,
				src:   "/data",
				dst:   "/data",
				strat: StrategyStrict,
				entries: []BlobEntry{
					{Path: "/data/x", Kind: layer.TarEntryWhiteout},
				},
			},
			{
				name:  "tool_setuid",
				kind:  layer.KindTool,
				src:   "/opt/bowl/tools/t",
				dst:   "/opt/bowl/tools/t",
				strat: StrategyStrict,
				entries: []BlobEntry{
					{Path: "/opt/bowl/tools/t/bin/su", Kind: layer.TarEntryRegular, Mode: 0o4755},
				},
			},
			{
				name:  "tool_file_capability",
				kind:  layer.KindTool,
				src:   "/opt/bowl/tools/t",
				dst:   "/opt/bowl/tools/t",
				strat: StrategyStrict,
				entries: []BlobEntry{
					{Path: "/opt/bowl/tools/t/bin/cap", Kind: layer.TarEntryRegular, Mode: 0o755, Xattrs: map[string][]byte{"security.capability": []byte("cap")}},
				},
			},
			{
				name:  "data_file_capability",
				kind:  layer.KindData,
				src:   "/data",
				dst:   "/data",
				strat: StrategyOverwrite,
				entries: []BlobEntry{
					{Path: "/data/cap", Kind: layer.TarEntryRegular, Mode: 0o755, Xattrs: map[string][]byte{"security.capability": []byte("cap")}},
				},
			},
			{
				name:  "data_device_node",
				kind:  layer.KindData,
				src:   "/data",
				dst:   "/data",
				strat: StrategyOverwrite,
				entries: []BlobEntry{
					{Path: "/data/null", Kind: layer.TarEntryChar, Mode: 0o666, DevMajor: 1, DevMinor: 3},
				},
			},
			{
				name:  "prefix_escape",
				kind:  layer.KindTool,
				src:   "/opt/bowl/tools/t",
				dst:   "/opt/bowl/tools/t",
				strat: StrategyStrict,
				entries: []BlobEntry{
					{Path: "/etc/evil", Kind: layer.TarEntryRegular, Mode: 0o644},
				},
			},
			{
				name:  "hardlink_target_escape",
				kind:  layer.KindTool,
				src:   "/opt/bowl/tools/t",
				dst:   "/opt/bowl/tools/t",
				strat: StrategyStrict,
				entries: []BlobEntry{
					{Path: "/opt/bowl/tools/t/link", Kind: layer.TarEntryHardlink, LinkTarget: "/etc/a.txt"},
				},
			},
			{
				name:  "hardlink_replaces_root",
				kind:  layer.KindRootfs,
				src:   "/",
				dst:   "/",
				strat: StrategyOverwrite,
				entries: []BlobEntry{
					{Path: "/", Kind: layer.TarEntryHardlink, LinkTarget: "/etc/a.txt"},
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := fs.applyBlobManifest(&BlobManifest{Entries: tc.entries}, tc.kind, tc.src, tc.dst, tc.strat)
				if !errors.Is(err, ErrPolicyViolation) {
					t.Errorf("applyBlobManifest(%s) error = %v, want ErrPolicyViolation", tc.name, err)
				}
			})
		}
	})

	inodes := fs.toInputInodes()
	bundle, err := ext4meta.Synthesize(inodes, 0)
	if err != nil {
		t.Fatalf("ext4meta.Synthesize(merged) error = %v", err)
	}
	if len(bundle.MetaBlocks) == 0 || len(bundle.DataRuns) == 0 {
		t.Errorf("expected non-empty synthesized bundle")
	}
}
