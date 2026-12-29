package ext4blk_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type countingUpperWriter struct {
	maxBytes  int64
	maxFiles  int64
	usedBytes int64
	usedFiles int64
	nextIno   fstree.Ino
	mutations int
}

func (m *countingUpperWriter) QuotaLimits() (int64, int64)  { return m.maxBytes, m.maxFiles }
func (m *countingUpperWriter) CurrentUsage() (int64, int64) { return m.usedBytes, m.usedFiles }

func (m *countingUpperWriter) alloc(kind fstree.Kind) fstree.Attr {
	m.mutations++
	if m.nextIno < 2 {
		m.nextIno = 2
	}
	ino := m.nextIno
	m.nextIno++
	return fstree.Attr{Ino: ino, Kind: kind}
}

func (m *countingUpperWriter) CreateFile(_ context.Context, _ fstree.Ino, _ string, _ fstree.CreateMeta) (fstree.Attr, error) {
	return m.alloc(fstree.KindRegular), nil
}
func (m *countingUpperWriter) Mkdir(_ context.Context, _ fstree.Ino, _ string, _ fstree.CreateMeta) (fstree.Attr, error) {
	return m.alloc(fstree.KindDir), nil
}
func (m *countingUpperWriter) Symlink(_ context.Context, _ fstree.Ino, _, _ string, _ fstree.CreateMeta) (fstree.Attr, error) {
	return m.alloc(fstree.KindSymlink), nil
}
func (m *countingUpperWriter) Mknod(_ context.Context, _ fstree.Ino, _ string, kind fstree.Kind, _ fstree.CreateMeta) (fstree.Attr, error) {
	return m.alloc(kind), nil
}
func (m *countingUpperWriter) Link(_ context.Context, _ fstree.Ino, _ string, targetIno fstree.Ino) (fstree.Attr, error) {
	m.mutations++
	return fstree.Attr{Ino: targetIno}, nil
}
func (m *countingUpperWriter) Unlink(_ context.Context, _ fstree.Ino, _ string) error {
	m.mutations++
	return nil
}
func (m *countingUpperWriter) Rmdir(_ context.Context, _ fstree.Ino, _ string) error {
	m.mutations++
	return nil
}
func (m *countingUpperWriter) Rename(_ context.Context, _ fstree.Ino, _ string, _ fstree.Ino, _ string) error {
	m.mutations++
	return nil
}
func (m *countingUpperWriter) WriteFilesBatch(_ context.Context, _ []fstree.FileDataWrite) error {
	m.mutations++
	return nil
}
func (m *countingUpperWriter) SetAttr(_ context.Context, ino fstree.Ino, _ fstree.SetAttrInput) (fstree.Attr, error) {
	m.mutations++
	return fstree.Attr{Ino: ino}, nil
}
func (m *countingUpperWriter) SetXattr(_ context.Context, _ fstree.Ino, _ string, _ []byte) error {
	m.mutations++
	return nil
}
func (m *countingUpperWriter) RemoveXattr(_ context.Context, _ fstree.Ino, _ string) error {
	m.mutations++
	return nil
}

func TestReplayDiffToUpperQuotaPreCheck(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(1700000000, 0).UTC()

	inodes := []fstree.ExportedInode{
		{
			Attr: fstree.Attr{
				Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
			Entries: []fstree.DirEntry{
				{Name: "a.bin", Ino: 2, Kind: fstree.KindRegular},
				{Name: "b.bin", Ino: 3, Kind: fstree.KindRegular},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 2, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 2048,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
		},
		{
			Attr: fstree.Attr{
				Ino: 3, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 1024,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
		},
	}
	bundle, err := ext4meta.SynthesizeBundle(inodes, testDiskSizeBytes)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	ic, err := ext4blk.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img, err := ic.Acquire(ctx, nextTestTreeID("quota"), func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })

	dev := newTestCoWDevice(t, img, t.TempDir(), "quota-dev", false)
	snap, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	t.Cleanup(func() { _ = dev.AbortSnapshot(snap) })

	cases := []struct {
		name      string
		upper     *countingUpperWriter
		wantErr   error
		wantMut   bool
		wantCount int
	}{
		{
			name:    "max-files-exceeded",
			upper:   &countingUpperWriter{maxFiles: 2, usedFiles: 1},
			wantErr: ext4blk.ErrQuotaExceeded,
		},
		{
			name:    "max-bytes-exceeded",
			upper:   &countingUpperWriter{maxBytes: 4000, usedBytes: 1000},
			wantErr: ext4blk.ErrQuotaExceeded,
		},
		{
			name:      "within-quota",
			upper:     &countingUpperWriter{maxBytes: 4096, maxFiles: 5, usedBytes: 1000, usedFiles: 1},
			wantMut:   true,
			wantCount: 3,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			manifest, _, err := ext4blk.ReplayDiffToUpper(ctx, tc.upper, emptyRootManifest(), snap)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("ReplayDiffToUpper err = %v, want %v", err, tc.wantErr)
				}
				if tc.upper.mutations != 0 {
					t.Errorf("upper.mutations = %d, want 0", tc.upper.mutations)
				}
				return
			}
			if err != nil {
				t.Fatalf("ReplayDiffToUpper: %v", err)
			}
			if tc.wantMut && tc.upper.mutations == 0 {
				t.Errorf("upper.mutations = 0, want > 0")
			}
			if manifest == nil || len(manifest.Entries) != tc.wantCount {
				t.Errorf("len(manifest.Entries) = %d, want %d", len(manifest.Entries), tc.wantCount)
			}
		})
	}
}

func TestReplayDiffToUpperHTreeDir(t *testing.T) {
	_, snap, _ := setupHTreeSnapshot(t)
	u := &countingUpperWriter{maxBytes: 1 << 20, maxFiles: 100}
	nextManifest, _, err := ext4blk.ReplayDiffToUpper(t.Context(), u, emptyRootManifest(), snap)
	if err != nil {
		t.Fatalf("ReplayDiffToUpper on HTree dir: %v", err)
	}
	nextByPath := nextManifest.ByPath()
	for _, path := range []string{"/htree", "/htree/a.txt", "/htree/b.txt"} {
		if nextByPath[path] == nil {
			t.Errorf("nextManifest.ByPath()[%q] = nil, want entry", path)
		}
	}
}
