package volume

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestBlockMountManifestSpillLifecycle(t *testing.T) {
	const diskSize = int64(128 << 20)
	env := newBlockTestEnv(t, diskSize)
	ctx := t.Context()

	vol, _ := env.createVolume(t, CreateOptions{Name: "blk-manifest-spill"})
	bm := env.openBlockMount(t, AcquireMountOptions{VolumeID: vol.ID, Branch: "main", Mode: MountModeRW, HolderID: "sb-manifest-spill", TTL: 30 * time.Second})
	workDir := env.store.mountDeltaDir(vol.ID, bm.Mount().ID)
	manifestFile := filepath.Join(workDir, lastManifestFileName)

	assertNoManifestTmps := func(t *testing.T, stage string) {
		t.Helper()
		entries, err := os.ReadDir(workDir)
		if err != nil {
			t.Fatalf("%s: ReadDir(%s) error = %v", stage, workDir, err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "manifest-") && strings.HasSuffix(e.Name(), ".tmp") {
				t.Errorf("%s: leaked temp manifest file %q in %s", stage, e.Name(), workDir)
			}
		}
	}
	readManifestBytes := func(t *testing.T, stage string) []byte {
		t.Helper()
		b, err := os.ReadFile(manifestFile)
		if err != nil {
			t.Fatalf("%s: ReadFile(%s) error = %v", stage, manifestFile, err)
		}
		return b
	}

	if _, err := os.Stat(manifestFile); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("os.Stat(%s) before first commit error = %v, want os.ErrNotExist", lastManifestFileName, err)
	}
	assertNoManifestTmps(t, "before-first-commit")

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{"a.txt": []byte("v1-a")})
	c1, err := bm.Commit(ctx, mustBlockSnapshot(t, bm), CommitOptions{Message: "c1"})
	if err != nil {
		t.Fatalf("Commit(c1) error = %v", err)
	}
	assertNoManifestTmps(t, "after-c1")
	m1, err := readBaseManifestFile(manifestFile)
	if err != nil {
		t.Fatalf("readBaseManifestFile() after c1 error = %v", err)
	}
	if m1.ByPath()["/a.txt"] == nil {
		t.Errorf("c1 spilled manifest ByPath()[/a.txt] = nil, want entry")
	}

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{
		"a.txt": []byte("v2-a"),
		"b.txt": []byte("v2-b"),
	})
	c2, err := bm.Commit(ctx, mustBlockSnapshot(t, bm), CommitOptions{Message: "c2"})
	if err != nil {
		t.Fatalf("Commit(c2) error = %v", err)
	}
	assertNoManifestTmps(t, "after-c2")
	c2ManifestBytes := readManifestBytes(t, "after-c2")
	env.assertFileContent(t, vol.ID, string(c2.ID), "/a.txt", "v2-a")
	env.assertFileContent(t, vol.ID, string(c2.ID), "/b.txt", "v2-b")

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{
		"a.txt": []byte("v2-a"),
		"b.txt": []byte("v2-b"),
		"c.txt": []byte("v3-c"),
	})
	if _, err := env.store.UpdateQuota(ctx, vol.ID, Quota{MaxBytes: diskSize, MaxFiles: 2}); err != nil {
		t.Fatalf("UpdateQuota(MaxFiles=2) error = %v", err)
	}
	snapQuota := mustBlockSnapshot(t, bm)
	if _, err := bm.Commit(ctx, snapQuota, CommitOptions{Message: "quota-fail"}); !errors.Is(err, ErrQuotaExceeded) {
		t.Errorf("Commit(quota-fail) error = %v, want ErrQuotaExceeded", err)
	}
	if err := bm.AbortSnapshot(snapQuota); err != nil {
		t.Fatalf("AbortSnapshot(quota-fail) error = %v", err)
	}
	assertNoManifestTmps(t, "after-quota-fail")
	if got := readManifestBytes(t, "after-quota-fail"); !bytes.Equal(got, c2ManifestBytes) {
		t.Errorf("%s changed after quota-failed commit", lastManifestFileName)
	}
	if _, err := env.store.UpdateQuota(ctx, vol.ID, Quota{MaxBytes: diskSize, MaxFiles: 100}); err != nil {
		t.Fatalf("UpdateQuota(restore) error = %v", err)
	}

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{
		"b.txt": []byte("v2-b"),
		"c.txt": []byte("v3-c"),
	})
	c3, err := bm.Commit(ctx, mustBlockSnapshot(t, bm), CommitOptions{Message: "c3"})
	if err != nil {
		t.Fatalf("Commit(c3) error = %v", err)
	}
	assertNoManifestTmps(t, "after-c3")
	if got := bm.BaseCommitID(); got != c3.ID {
		t.Errorf("BaseCommitID() after c3 = %s, want %s", got, c3.ID)
	}
	if c1.ID == c2.ID || c2.ID == c3.ID {
		t.Errorf("commit chain c1=%s c2=%s c3=%s, want distinct IDs", c1.ID, c2.ID, c3.ID)
	}
	if _, err := env.store.ReadFile(ctx, vol.ID, string(c3.ID), "/a.txt"); !errors.Is(err, ErrNotFound) {
		t.Errorf("ReadFile(c3, /a.txt) error = %v, want ErrNotFound", err)
	}
	env.assertFileContent(t, vol.ID, string(c3.ID), "/b.txt", "v2-b")
	env.assertFileContent(t, vol.ID, string(c3.ID), "/c.txt", "v3-c")
	c3ManifestBytes := readManifestBytes(t, "after-c3")
	m3, err := readBaseManifestFile(manifestFile)
	if err != nil {
		t.Fatalf("readBaseManifestFile() after c3 error = %v", err)
	}
	m3Paths := m3.ByPath()
	if m3Paths["/a.txt"] != nil || m3Paths["/b.txt"] == nil || m3Paths["/c.txt"] == nil {
		t.Errorf("c3 spilled manifest paths = %v, want /b.txt and /c.txt without /a.txt", m3Paths)
	}

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{
		"b.txt": []byte("v2-b"),
		"c.txt": []byte("v3-c"),
		"d.txt": []byte("failed-d"),
	})
	snapConflict := mustBlockSnapshot(t, bm)
	if _, err := bm.Commit(ctx, snapConflict, CommitOptions{ExpectedParent: c1.ID, Message: "conflict-fail"}); !errors.Is(err, ErrConflict) {
		t.Errorf("Commit(ExpectedParent=c1) error = %v, want ErrConflict", err)
	}
	if err := bm.AbortSnapshot(snapConflict); err != nil {
		t.Fatalf("AbortSnapshot(conflict) error = %v", err)
	}
	assertNoManifestTmps(t, "after-conflict-fail")
	if got := readManifestBytes(t, "after-conflict-fail"); !bytes.Equal(got, c3ManifestBytes) {
		t.Errorf("%s changed after store commit failure", lastManifestFileName)
	}
	if got := bm.BaseCommitID(); got != c3.ID {
		t.Errorf("BaseCommitID() after failed commit = %s, want %s", got, c3.ID)
	}

	if err := bm.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	assertBlockDirRemoved(t, manifestFile)
	assertBlockDirRemoved(t, workDir)
}

func TestBlockMountLoadLastManifestUnit(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	bundle, err := ext4meta.SynthesizeBundle([]layer.ExportedInode{
		{
			Attr:      layer.Attr{Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, Nlink: 2, Atime: now, Mtime: now, Ctime: now},
			ParentIno: layer.RootIno,
			Entries:   []layer.DirEntry{{Name: "from-image.txt", Ino: 2, Kind: layer.KindRegular}},
		},
		{
			Attr:      layer.Attr{Ino: 2, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Atime: now, Mtime: now, Ctime: now},
			ParentIno: layer.RootIno,
		},
	}, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle() error = %v", err)
	}

	ic, err := ext4blk.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache() error = %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img, err := ic.Acquire(t.Context(), layer.LayerID("block-mount-manifest-test"), func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, nil)
	if err != nil {
		t.Fatalf("Acquire() error = %v", err)
	}

	bm := &BlockMount{sharedImg: img}
	m0, err := bm.loadLastManifest("")
	if err != nil {
		t.Fatalf("loadLastManifest(\"\") error = %v", err)
	}
	if m0.ByPath()["/from-image.txt"] == nil {
		t.Errorf("loadLastManifest(\"\").ByPath()[/from-image.txt] = nil, want entry from SharedImage")
	}

	workDir := t.TempDir()
	diskManifest := &ext4meta.BaseManifest{
		Entries: []ext4meta.ManifestEntry{
			{
				Ext4Ino:  ext4meta.RootIno,
				LayerIno: layer.RootIno,
				Attr:     layer.Attr{Ino: layer.RootIno, Kind: layer.KindDir},
				Entries:  []layer.DirEntry{{Name: "from-disk.txt", Ino: 2, Kind: layer.KindRegular}},
			},
			{
				Ext4Ino:  12,
				LayerIno: 2,
				Attr:     layer.Attr{Ino: 2, Kind: layer.KindRegular},
			},
		},
	}
	staged, err := stageBaseManifestFile(workDir, diskManifest)
	if err != nil {
		t.Fatalf("stageBaseManifestFile() error = %v", err)
	}
	finalPath := filepath.Join(workDir, lastManifestFileName)
	if err := os.Rename(staged, finalPath); err != nil {
		t.Fatalf("Rename() error = %v", err)
	}

	m1, err := bm.loadLastManifest(finalPath)
	if err != nil {
		t.Fatalf("loadLastManifest(%s) error = %v", finalPath, err)
	}
	if m1Paths := m1.ByPath(); m1Paths["/from-disk.txt"] == nil || m1Paths["/from-image.txt"] != nil {
		t.Errorf("loadLastManifest(%s).ByPath() = %v, want /from-disk.txt only", finalPath, m1Paths)
	}

	if err := img.Release(); err != nil {
		t.Fatalf("Release() error = %v", err)
	}
	if _, err := bm.loadLastManifest(""); !errors.Is(err, ext4blk.ErrClosed) {
		t.Errorf("loadLastManifest(\"\") after Release error = %v, want ext4blk.ErrClosed", err)
	}
}

func TestStageAndReadBaseManifestFile(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 555666777, time.UTC)
	want := &ext4meta.BaseManifest{
		Entries: []ext4meta.ManifestEntry{
			{
				Ext4Ino:  ext4meta.RootIno,
				LayerIno: layer.RootIno,
				Attr:     layer.Attr{Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, Nlink: 2, Atime: now, Mtime: now, Ctime: now},
				Entries:  []layer.DirEntry{{Name: "a.txt", Ino: 2, Kind: layer.KindRegular}},
			},
			{
				Ext4Ino:  12,
				LayerIno: 2,
				Attr:     layer.Attr{Ino: 2, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Size: 4096, Atime: now, Mtime: now, Ctime: now},
				Xattrs:   map[string][]byte{"user.tag": []byte("v1")},
				Ext4Leaves: []ext4meta.ExtentLeaf{
					{LogicalBlock: 0, Length: 1, PhysicalBlock: 100},
					{LogicalBlock: 42, Length: 7, Unwritten: true, PhysicalBlock: 1<<33 + 99},
				},
			},
		},
	}

	dir := t.TempDir()
	if _, err := stageBaseManifestFile(dir, nil); !errors.Is(err, ext4meta.ErrInvalidFormat) {
		t.Errorf("stageBaseManifestFile(nil) error = %v, want ext4meta.ErrInvalidFormat", err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Errorf("ReadDir() after stageBaseManifestFile(nil) = (%v, %v), want (empty, nil)", entries, err)
	}
	if _, err := stageBaseManifestFile(filepath.Join(dir, "missing"), want); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stageBaseManifestFile(missing dir) error = %v, want os.ErrNotExist", err)
	}

	stagedPath, err := stageBaseManifestFile(dir, want)
	if err != nil {
		t.Fatalf("stageBaseManifestFile() error = %v", err)
	}
	if base := filepath.Base(stagedPath); !strings.HasPrefix(base, "manifest-") || !strings.HasSuffix(base, ".tmp") {
		t.Errorf("staged filename = %q, want manifest-*.tmp", base)
	}
	fromStaged, err := readBaseManifestFile(stagedPath)
	if err != nil {
		t.Fatalf("readBaseManifestFile(staged) error = %v", err)
	}
	if !reflect.DeepEqual(fromStaged, want) {
		t.Errorf("readBaseManifestFile(staged) = %+v, want %+v", fromStaged, want)
	}

	finalPath := filepath.Join(dir, lastManifestFileName)
	if err := os.Rename(stagedPath, finalPath); err != nil {
		t.Fatalf("Rename() error = %v", err)
	}
	fromFinal, err := readBaseManifestFile(finalPath)
	if err != nil {
		t.Fatalf("readBaseManifestFile(final) error = %v", err)
	}
	if !reflect.DeepEqual(fromFinal, want) {
		t.Errorf("readBaseManifestFile(final) = %+v, want %+v", fromFinal, want)
	}

	if _, err := readBaseManifestFile(filepath.Join(dir, "does-not-exist")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("readBaseManifestFile(missing) error = %v, want os.ErrNotExist", err)
	}
}
