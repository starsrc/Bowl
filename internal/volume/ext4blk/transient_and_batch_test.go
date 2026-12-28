package ext4blk_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestOpenTransientImage(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	key1 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000101")
	payload := bytes.Repeat([]byte("transient-ext4-"), 512)

	inodes := []layer.ExportedInode{
		{
			Attr: layer.Attr{
				Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
			Entries:   []layer.DirEntry{{Name: "hello.bin", Ino: 2, Kind: layer.KindRegular}},
		},
		{
			Attr: layer.Attr{
				Ino: 2, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Size: int64(len(payload)),
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
			Extents: []layer.FileExtent{
				{FileOffset: 0, Length: int64(len(payload)), Key: key1, ObjectOffset: 0},
			},
		},
	}

	bundle, err := ext4meta.SynthesizeBundle(inodes, testDiskSizeBytes)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}

	if _, err := ext4blk.OpenTransientImage("", bundle, nil); !errors.Is(err, ext4blk.ErrInvalidInput) {
		t.Errorf("OpenTransientImage(empty path) error = %v, want ErrInvalidInput", err)
	}
	if _, err := ext4blk.OpenTransientImage(filepath.Join(t.TempDir(), "x.meta"), nil, nil); !errors.Is(err, ext4blk.ErrInvalidFormat) {
		t.Errorf("OpenTransientImage(nil bundle) error = %v, want ErrInvalidFormat", err)
	}

	metaPath := filepath.Join(t.TempDir(), "sub", "transient.meta")
	img, err := ext4blk.OpenTransientImage(metaPath, bundle, mapExtentReader{objs: map[objectstore.ObjectKey][]byte{key1: payload}})
	if err != nil {
		t.Fatalf("OpenTransientImage: %v", err)
	}
	if _, err := os.Stat(metaPath); err != nil {
		t.Fatalf("os.Stat(%s) error = %v", metaPath, err)
	}

	m, err := img.LoadBaseManifest()
	if err != nil {
		t.Fatalf("LoadBaseManifest: %v", err)
	}
	if !reflect.DeepEqual(m, &bundle.BaseManifest) {
		t.Errorf("LoadBaseManifest() mismatch")
	}

	parsed, err := ext4blk.ReadFS(img)
	if err != nil {
		t.Fatalf("ReadFS(transient): %v", err)
	}
	if parsed.ByPath["/hello.bin"] == nil {
		t.Fatalf("ReadFS(transient).ByPath[/hello.bin] = nil, want entry")
	}
	got, err := parsed.ReadFile(parsed.ByPath["/hello.bin"])
	if err != nil {
		t.Fatalf("parsed.ReadFile: %v", err)
	}
	assertBytesEqual(t, "/hello.bin", got, payload)

	if err := img.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := img.Release(); err != nil {
		t.Errorf("second Release: %v", err)
	}
	if _, err := os.Stat(metaPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("os.Stat(%s) after Release error = %v, want ErrNotExist", metaPath, err)
	}
	if _, err := img.LoadBaseManifest(); !errors.Is(err, ext4blk.ErrClosed) {
		t.Errorf("LoadBaseManifest after Release error = %v, want ErrClosed", err)
	}
}

type batchRecordingUpperWriter struct {
	countingUpperWriter
	batchCalls      int
	batchOps        [][]layer.TreeOp
	writeBatchCalls int
	writeBatchOps   [][]layer.FileDataWrite
	singleOpCalls   int
}

func (b *batchRecordingUpperWriter) CreateFile(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error) {
	b.singleOpCalls++
	return b.countingUpperWriter.CreateFile(ctx, dirIno, name, meta)
}
func (b *batchRecordingUpperWriter) Mkdir(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error) {
	b.singleOpCalls++
	return b.countingUpperWriter.Mkdir(ctx, dirIno, name, meta)
}
func (b *batchRecordingUpperWriter) Symlink(ctx context.Context, dirIno layer.Ino, name, target string, meta layer.CreateMeta) (layer.Attr, error) {
	b.singleOpCalls++
	return b.countingUpperWriter.Symlink(ctx, dirIno, name, target, meta)
}
func (b *batchRecordingUpperWriter) Mknod(ctx context.Context, dirIno layer.Ino, name string, kind layer.Kind, meta layer.CreateMeta) (layer.Attr, error) {
	b.singleOpCalls++
	return b.countingUpperWriter.Mknod(ctx, dirIno, name, kind, meta)
}
func (b *batchRecordingUpperWriter) Link(ctx context.Context, dirIno layer.Ino, name string, targetIno layer.Ino) (layer.Attr, error) {
	b.singleOpCalls++
	return b.countingUpperWriter.Link(ctx, dirIno, name, targetIno)
}
func (b *batchRecordingUpperWriter) Unlink(ctx context.Context, dirIno layer.Ino, name string) error {
	b.singleOpCalls++
	return b.countingUpperWriter.Unlink(ctx, dirIno, name)
}
func (b *batchRecordingUpperWriter) Rmdir(ctx context.Context, dirIno layer.Ino, name string) error {
	b.singleOpCalls++
	return b.countingUpperWriter.Rmdir(ctx, dirIno, name)
}
func (b *batchRecordingUpperWriter) Rename(ctx context.Context, oldDirIno layer.Ino, oldName string, newDirIno layer.Ino, newName string) error {
	b.singleOpCalls++
	return b.countingUpperWriter.Rename(ctx, oldDirIno, oldName, newDirIno, newName)
}
func (b *batchRecordingUpperWriter) SetAttr(ctx context.Context, ino layer.Ino, in layer.SetAttrInput) (layer.Attr, error) {
	b.singleOpCalls++
	return b.countingUpperWriter.SetAttr(ctx, ino, in)
}
func (b *batchRecordingUpperWriter) SetXattr(ctx context.Context, ino layer.Ino, name string, value []byte) error {
	b.singleOpCalls++
	return b.countingUpperWriter.SetXattr(ctx, ino, name, value)
}
func (b *batchRecordingUpperWriter) RemoveXattr(ctx context.Context, ino layer.Ino, name string) error {
	b.singleOpCalls++
	return b.countingUpperWriter.RemoveXattr(ctx, ino, name)
}

func (b *batchRecordingUpperWriter) WriteFilesBatch(_ context.Context, writes []layer.FileDataWrite) error {
	b.writeBatchCalls++
	cp := make([]layer.FileDataWrite, len(writes))
	copy(cp, writes)
	b.writeBatchOps = append(b.writeBatchOps, cp)
	return nil
}

func (b *batchRecordingUpperWriter) ApplyTreeOpsBatch(_ context.Context, ops []layer.TreeOp) (layer.TreeBatchResult, error) {
	b.batchCalls++
	cp := make([]layer.TreeOp, len(ops))
	copy(cp, ops)
	b.batchOps = append(b.batchOps, cp)

	if b.nextIno < 2 {
		b.nextIno = 2
	}
	res := layer.TreeBatchResult{TempToIno: make(map[uint32]layer.Ino)}
	for _, op := range ops {
		if op.AssignTempID != 0 {
			ino := b.nextIno
			b.nextIno++
			res.TempToIno[op.AssignTempID] = ino
			res.FilesDelta++
		}
	}
	return res, nil
}

func TestReplayDiffToUpperUsesTreeBatchWriter(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(1700000100, 0).UTC()
	key1 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000201")
	payload := []byte("nested-batch-payload")

	inodes := []layer.ExportedInode{
		{
			Attr: layer.Attr{
				Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, Nlink: 3,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
			Entries: []layer.DirEntry{
				{Name: "dir", Ino: 2, Kind: layer.KindDir},
				{Name: "sym", Ino: 4, Kind: layer.KindSymlink},
			},
		},
		{
			Attr: layer.Attr{
				Ino: 2, Kind: layer.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
			Entries: []layer.DirEntry{
				{Name: "a.txt", Ino: 3, Kind: layer.KindRegular},
				{Name: "a-link.txt", Ino: 3, Kind: layer.KindRegular},
			},
		},
		{
			Attr: layer.Attr{
				Ino: 3, Kind: layer.KindRegular, Mode: 0o644, Nlink: 2, Size: int64(len(payload)),
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: 2,
			Xattrs:    map[string][]byte{"user.k": []byte("v")},
			Extents: []layer.FileExtent{
				{FileOffset: 0, Length: int64(len(payload)), Key: key1, ObjectOffset: 0},
			},
		},
		{
			Attr: layer.Attr{
				Ino: 4, Kind: layer.KindSymlink, Mode: 0o777, Nlink: 1, Size: int64(len("dir/a.txt")),
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno:     layer.RootIno,
			SymlinkTarget: "dir/a.txt",
		},
	}

	bundle, err := ext4meta.SynthesizeBundle(inodes, testDiskSizeBytes)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	img, err := ext4blk.OpenTransientImage(filepath.Join(t.TempDir(), "b.meta"), bundle, mapExtentReader{
		objs: map[objectstore.ObjectKey][]byte{key1: payload},
	})
	if err != nil {
		t.Fatalf("OpenTransientImage: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })

	dev, err := ext4blk.NewCoWDevice(img, t.TempDir(), "batch-dev", false, ext4blk.CoWDeviceOptions{})
	if err != nil {
		t.Fatalf("NewCoWDevice: %v", err)
	}
	t.Cleanup(func() { _ = dev.Close() })

	snap, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	bw := &batchRecordingUpperWriter{}
	nextManifest, res, err := ext4blk.ReplayDiffToUpper(ctx, bw, nil, snap)
	if err != nil {
		t.Fatalf("ReplayDiffToUpper: %v", err)
	}
	if !res.Changed {
		t.Errorf("ReplayResult.Changed = false, want true")
	}
	if bw.singleOpCalls != 0 {
		t.Errorf("singleOpCalls = %d, want 0 when TreeBatchUpperWriter is implemented", bw.singleOpCalls)
	}
	if bw.batchCalls != 2 {
		t.Errorf("ApplyTreeOpsBatch calls = %d, want 2 (namespace + metadata)", bw.batchCalls)
	}
	if bw.writeBatchCalls != 1 {
		t.Errorf("WriteFilesBatch calls = %d, want 1", bw.writeBatchCalls)
	}

	byPath := nextManifest.ByPath()
	for _, p := range []string{"/dir", "/dir/a.txt", "/dir/a-link.txt", "/sym"} {
		if byPath[p] == nil {
			t.Errorf("nextManifest.ByPath()[%q] = nil, want entry", p)
		}
	}
	if byPath["/dir/a.txt"].LayerIno != byPath["/dir/a-link.txt"].LayerIno {
		t.Errorf("hardlink LayerIno mismatch: %d vs %d", byPath["/dir/a.txt"].LayerIno, byPath["/dir/a-link.txt"].LayerIno)
	}
	if byPath["/dir/a.txt"].LayerIno == 0 || byPath["/dir/a.txt"].LayerIno >= 1<<63 {
		t.Errorf("hardlink LayerIno = %d, want resolved real inode", byPath["/dir/a.txt"].LayerIno)
	}
}
