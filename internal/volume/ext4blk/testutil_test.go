package ext4blk_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const (
	testDiskSizeBytes = 128 << 20

	dxRootDotInoOff      = 0
	dxRootDotRecLenOff   = 4
	dxRootDotNameLenOff  = 6
	dxRootDotFileTypeOff = 7
	dxRootDotNameOff     = 8
	dxRootDotDotOff      = 12
	dxRootHashVerOff     = 28
	dxRootInfoLenOff     = 29
	dxRootIndirectOff    = 30
	dxRootLimitOff       = 32
	dxRootCountOff       = 34
	dxRootBlockOff       = 36

	dxNodeFakeRecLenOff = 4
	dxNodeLimitOff      = 8
	dxNodeCountOff      = 10
	dxNodeFirstBlockOff = 12
	dxNodeHashOff       = 16
	dxNodeSecondBlkOff  = 20
)

var testLayerSeq atomic.Uint64

func nextTestTreeID(prefix string) fstree.TreeID {
	return fstree.TreeID(fmt.Sprintf("%s-%d", prefix, testLayerSeq.Add(1)))
}

func newTestCoWDevice(t *testing.T, base *ext4blk.SharedImage, workDir, id string, readOnly bool) *ext4blk.CoWDevice {
	t.Helper()
	dev, err := ext4blk.NewCoWDevice(base, workDir, id, readOnly, ext4blk.CoWDeviceOptions{})
	if err != nil {
		t.Fatalf("NewCoWDevice(%q, readOnly=%v): %v", id, readOnly, err)
	}
	t.Cleanup(func() { _ = dev.Close() })
	return dev
}

func makeEmptyBaseImage(t *testing.T, ic *ext4blk.ImageCache) *ext4blk.SharedImage {
	t.Helper()
	now := time.Unix(1700000000, 0).UTC()
	baseBundle, err := ext4meta.SynthesizeBundle([]fstree.ExportedInode{
		{
			Attr: fstree.Attr{
				Ino:   fstree.RootIno,
				Kind:  fstree.KindDir,
				Mode:  0o755,
				Nlink: 2,
				Ctime: now,
				Mtime: now,
				Atime: now,
			},
			ParentIno: fstree.RootIno,
		},
	}, testDiskSizeBytes)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	img, err := ic.Acquire(t.Context(), nextTestTreeID("ext4blk-empty"), func(context.Context) (*ext4meta.Bundle, error) {
		return baseBundle, nil
	}, nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })
	return img
}

func emptyRootManifest() *ext4meta.BaseManifest {
	return &ext4meta.BaseManifest{
		Entries: []ext4meta.ManifestEntry{
			{
				Ext4Ino:  ext4meta.RootIno,
				TreeIno: fstree.RootIno,
				Attr:     fstree.Attr{Ino: fstree.RootIno, Kind: fstree.KindDir},
			},
		},
	}
}

func assertBytesEqual(t *testing.T, label string, got, want []byte) {
	t.Helper()
	if bytes.Equal(got, want) {
		return
	}
	if len(got) != len(want) {
		t.Errorf("%s: len(got) = %d, want %d", label, len(got), len(want))
		return
	}
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("%s: first diff at offset %d: got 0x%02x, want 0x%02x", label, i, got[i], want[i])
			return
		}
	}
}

type mapExtentReader struct {
	objs map[objectstore.ObjectKey][]byte
}

func (m mapExtentReader) ReadExtent(_ context.Context, ext fstree.FileExtent, dst []byte, relOff int64) (int, error) {
	raw, ok := m.objs[ext.Key]
	if !ok {
		return 0, fmt.Errorf("missing object %s", ext.Key)
	}
	start := ext.ObjectOffset + relOff
	end := min(start+int64(len(dst)), ext.ObjectOffset+ext.Length)
	n := copy(dst, raw[start:end])
	return n, nil
}

type recordedWriteOp struct {
	Ino       fstree.Ino
	Offset    int64
	Size      int64
	Replace   bool
	PunchHole bool
	Truncate  bool
	BytesRead int64
}

func assertRecordedOps(t *testing.T, label string, got, want []recordedWriteOp) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s ops = %+v, want %+v", label, got, want)
	}
}

type recordingUpperWriter struct {
	nextIno      fstree.Ino
	files        map[fstree.Ino][]byte
	attrs        map[fstree.Ino]fstree.Attr
	batchCalls   int
	recordedOps  []recordedWriteOp
	setAttrCalls int
}

func newRecordingUpperWriter(initial map[fstree.Ino][]byte, attrs map[fstree.Ino]fstree.Attr) *recordingUpperWriter {
	u := &recordingUpperWriter{
		nextIno: 100,
		files:   make(map[fstree.Ino][]byte, len(initial)),
		attrs:   make(map[fstree.Ino]fstree.Attr, len(attrs)),
	}
	for ino, data := range initial {
		u.files[ino] = slices.Clone(data)
		if ino >= u.nextIno {
			u.nextIno = ino + 1
		}
	}
	for ino, a := range attrs {
		u.attrs[ino] = a
		if ino >= u.nextIno {
			u.nextIno = ino + 1
		}
	}
	return u
}

func (u *recordingUpperWriter) resetStats() {
	u.batchCalls = 0
	u.recordedOps = nil
	u.setAttrCalls = 0
}

func (u *recordingUpperWriter) allocIno(kind fstree.Kind, meta fstree.CreateMeta) fstree.Attr {
	ino := u.nextIno
	u.nextIno++
	a := fstree.Attr{
		Ino:  ino,
		Kind: kind,
		Mode: meta.Mode,
		UID:  meta.UID,
		GID:  meta.GID,
		Rdev: meta.Rdev,
	}
	if meta.Atime != nil {
		a.Atime = *meta.Atime
	}
	if meta.Mtime != nil {
		a.Mtime = *meta.Mtime
	}
	if meta.Ctime != nil {
		a.Ctime = *meta.Ctime
	}
	u.attrs[ino] = a
	if kind == fstree.KindRegular {
		u.files[ino] = nil
	}
	return a
}

func (u *recordingUpperWriter) CreateFile(_ context.Context, _ fstree.Ino, _ string, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.allocIno(fstree.KindRegular, meta), nil
}

func (u *recordingUpperWriter) Mkdir(_ context.Context, _ fstree.Ino, _ string, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.allocIno(fstree.KindDir, meta), nil
}

func (u *recordingUpperWriter) Symlink(_ context.Context, _ fstree.Ino, _, _ string, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.allocIno(fstree.KindSymlink, meta), nil
}

func (u *recordingUpperWriter) Mknod(_ context.Context, _ fstree.Ino, _ string, kind fstree.Kind, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.allocIno(kind, meta), nil
}

func (u *recordingUpperWriter) Link(_ context.Context, _ fstree.Ino, _ string, targetIno fstree.Ino) (fstree.Attr, error) {
	return u.attrs[targetIno], nil
}

func (u *recordingUpperWriter) Unlink(_ context.Context, _ fstree.Ino, _ string) error { return nil }
func (u *recordingUpperWriter) Rmdir(_ context.Context, _ fstree.Ino, _ string) error  { return nil }
func (u *recordingUpperWriter) Rename(_ context.Context, _ fstree.Ino, _ string, _ fstree.Ino, _ string) error {
	return nil
}

func (u *recordingUpperWriter) WriteFilesBatch(_ context.Context, writes []fstree.FileDataWrite) error {
	u.batchCalls++
	for i, w := range writes {
		op := recordedWriteOp{
			Ino:       w.Ino,
			Offset:    w.Offset,
			Size:      w.Size,
			Replace:   w.Replace,
			PunchHole: w.PunchHole,
			Truncate:  w.Truncate,
		}
		switch {
		case w.PunchHole:
			if w.Replace || w.Truncate || w.Size <= 0 || w.Reader != nil {
				return fmt.Errorf("invalid PunchHole op %d: %+v", i, w)
			}
			cur := u.files[w.Ino]
			end := min(w.Offset+w.Size, int64(len(cur)))
			if w.Offset < end {
				clear(cur[w.Offset:end])
			}
		case w.Truncate:
			if w.Replace || w.PunchHole || w.Size != 0 || w.Reader != nil {
				return fmt.Errorf("invalid Truncate op %d: %+v", i, w)
			}
			cur := u.files[w.Ino]
			if w.Offset <= int64(len(cur)) {
				u.files[w.Ino] = cur[:w.Offset]
			} else {
				next := make([]byte, w.Offset)
				copy(next, cur)
				u.files[w.Ino] = next
			}
		case w.Replace:
			if w.Offset != 0 {
				return fmt.Errorf("invalid Replace op %d with offset %d", i, w.Offset)
			}
			if w.Size == 0 {
				u.files[w.Ino] = nil
			} else {
				if w.Reader == nil {
					return fmt.Errorf("Replace op %d nil reader", i)
				}
				data, err := io.ReadAll(w.Reader)
				if err != nil {
					return err
				}
				if int64(len(data)) != w.Size {
					return fmt.Errorf("Replace op %d read %d != declared %d", i, len(data), w.Size)
				}
				op.BytesRead = int64(len(data))
				u.files[w.Ino] = data
			}
		default:
			if w.Size < 0 || (w.Size > 0 && w.Reader == nil) {
				return fmt.Errorf("invalid partial write op %d: %+v", i, w)
			}
			var data []byte
			if w.Size > 0 {
				var err error
				data, err = io.ReadAll(w.Reader)
				if err != nil {
					return err
				}
				if int64(len(data)) != w.Size {
					return fmt.Errorf("partial write op %d read %d != declared %d", i, len(data), w.Size)
				}
				op.BytesRead = int64(len(data))
			}
			cur := u.files[w.Ino]
			end := w.Offset + w.Size
			if end > int64(len(cur)) {
				next := make([]byte, end)
				copy(next, cur)
				cur = next
			}
			copy(cur[w.Offset:end], data)
			u.files[w.Ino] = cur
		}
		u.recordedOps = append(u.recordedOps, op)
	}
	return nil
}

func (u *recordingUpperWriter) SetAttr(_ context.Context, ino fstree.Ino, in fstree.SetAttrInput) (fstree.Attr, error) {
	u.setAttrCalls++
	a := u.attrs[ino]
	a.Ino = ino
	if in.Mode != nil {
		a.Mode = *in.Mode
	}
	if in.UID != nil {
		a.UID = *in.UID
	}
	if in.GID != nil {
		a.GID = *in.GID
	}
	if in.Rdev != nil {
		a.Rdev = *in.Rdev
	}
	if in.Atime != nil {
		a.Atime = *in.Atime
	}
	if in.Mtime != nil {
		a.Mtime = *in.Mtime
	}
	if in.Ctime != nil {
		a.Ctime = *in.Ctime
	}
	u.attrs[ino] = a
	return a, nil
}

func (u *recordingUpperWriter) SetXattr(_ context.Context, _ fstree.Ino, _ string, _ []byte) error {
	return nil
}
func (u *recordingUpperWriter) RemoveXattr(_ context.Context, _ fstree.Ino, _ string) error {
	return nil
}
func (u *recordingUpperWriter) QuotaLimits() (int64, int64)  { return 0, 0 }
func (u *recordingUpperWriter) CurrentUsage() (int64, int64) { return 0, 0 }

type ext4TestDisk struct {
	dev      *ext4blk.CoWDevice
	manifest *ext4meta.BaseManifest
	upper    *recordingUpperWriter
	sb       ext4meta.Superblock
	itableLo uint32
	nextLBA  uint64
}

func newExt4TestDisk(t *testing.T, files map[string][]byte) *ext4TestDisk {
	t.Helper()
	now := time.Unix(1700000000, 0).UTC()

	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)

	objs := make(map[objectstore.ObjectKey][]byte, len(names))
	initialUpper := make(map[fstree.Ino][]byte, len(names))
	initialAttrs := make(map[fstree.Ino]fstree.Attr, len(names)+1)

	rootEntries := make([]fstree.DirEntry, 0, len(names))
	inodes := make([]fstree.ExportedInode, 0, len(names)+1)
	rootAttr := fstree.Attr{
		Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
		Ctime: now, Mtime: now, Atime: now,
	}
	initialAttrs[fstree.RootIno] = rootAttr

	for i, name := range names {
		ino := fstree.Ino(i + 2)
		data := files[name]
		rootEntries = append(rootEntries, fstree.DirEntry{
			Name: name,
			Ino:  ino,
			Kind: fstree.KindRegular,
		})
		attr := fstree.Attr{
			Ino: ino, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: int64(len(data)),
			Ctime: now, Mtime: now, Atime: now,
		}
		initialAttrs[ino] = attr
		initialUpper[ino] = data

		var exts []fstree.FileExtent
		if len(data) > 0 {
			key := objectstore.ObjectKey(fmt.Sprintf("01900000-0000-7000-8000-%012d", i+1))
			objs[key] = slices.Clone(data)
			exts = []fstree.FileExtent{{
				FileOffset:   0,
				Length:       int64(len(data)),
				Key:          key,
				ObjectOffset: 0,
			}}
		}
		inodes = append(inodes, fstree.ExportedInode{
			Attr:      attr,
			ParentIno: fstree.RootIno,
			Extents:   exts,
		})
	}
	allInodes := append([]fstree.ExportedInode{{
		Attr:      rootAttr,
		ParentIno: fstree.RootIno,
		Entries:   rootEntries,
	}}, inodes...)

	bundle, err := ext4meta.SynthesizeBundle(allInodes, testDiskSizeBytes)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	ic, err := ext4blk.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img, err := ic.Acquire(t.Context(), nextTestTreeID("replay-inc"), func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, mapExtentReader{objs: objs})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })

	dev := newTestCoWDevice(t, img, t.TempDir(), "inc-dev", false)

	sbBuf := make([]byte, ext4meta.SuperblockSize)
	if _, err := dev.ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("ReadAt sb: %v", err)
	}
	sb, err := ext4meta.DecodeSuperblock(sbBuf)
	if err != nil {
		t.Fatalf("DecodeSuperblock: %v", err)
	}
	gdBuf := make([]byte, ext4meta.GroupDescSize)
	if _, err := dev.ReadAt(gdBuf, ext4meta.BlockSize); err != nil {
		t.Fatalf("ReadAt gd: %v", err)
	}
	gd, err := ext4meta.DecodeGroupDesc(gdBuf)
	if err != nil {
		t.Fatalf("DecodeGroupDesc: %v", err)
	}

	manifest, err := img.LoadBaseManifest()
	if err != nil {
		t.Fatalf("LoadBaseManifest: %v", err)
	}

	return &ext4TestDisk{
		dev:      dev,
		manifest: manifest,
		upper:    newRecordingUpperWriter(initialUpper, initialAttrs),
		sb:       sb,
		itableLo: gd.InodeTableLo,
		nextLBA:  20000,
	}
}

func (d *ext4TestDisk) allocLBAs(count uint64) uint64 {
	start := d.nextLBA
	d.nextLBA += count
	return start
}

func (d *ext4TestDisk) inodeOffset(ext4Ino uint32) int64 {
	local := (ext4Ino - 1) % d.sb.InodesPerGroup
	return int64(d.itableLo)*ext4meta.BlockSize + int64(local)*int64(d.sb.InodeSize)
}

func (d *ext4TestDisk) readInode(t *testing.T, ext4Ino uint32) ext4meta.RawInode {
	t.Helper()
	raw := make([]byte, d.sb.InodeSize)
	if _, err := d.dev.ReadAt(raw, d.inodeOffset(ext4Ino)); err != nil {
		t.Fatalf("ReadAt inode %d: %v", ext4Ino, err)
	}
	in, err := ext4meta.DecodeInode(raw)
	if err != nil {
		t.Fatalf("DecodeInode %d: %v", ext4Ino, err)
	}
	return in
}

func (d *ext4TestDisk) writeInode(t *testing.T, ext4Ino uint32, in ext4meta.RawInode) {
	t.Helper()
	raw := make([]byte, d.sb.InodeSize)
	if err := ext4meta.EncodeInode(raw, in); err != nil {
		t.Fatalf("EncodeInode %d: %v", ext4Ino, err)
	}
	if _, err := d.dev.WriteAt(raw, d.inodeOffset(ext4Ino)); err != nil {
		t.Fatalf("WriteAt inode %d: %v", ext4Ino, err)
	}
}

func setInlineExtents(t *testing.T, in *ext4meta.RawInode, leaves []ext4meta.ExtentLeaf) {
	t.Helper()
	if len(leaves) > int(ext4meta.ExtentMaxEntriesInode) {
		t.Fatalf("len(leaves) = %d, exceeds max %d", len(leaves), ext4meta.ExtentMaxEntriesInode)
	}
	in.Flags |= ext4meta.InodeFlagExtents
	clear(in.Block[:])
	if err := ext4meta.EncodeExtentHeader(in.Block[0:12], ext4meta.ExtentHeader{
		Magic:   ext4meta.ExtentMagic,
		Entries: uint16(len(leaves)),
		Max:     ext4meta.ExtentMaxEntriesInode,
		Depth:   0,
	}); err != nil {
		t.Fatalf("EncodeExtentHeader: %v", err)
	}
	for i, lf := range leaves {
		off := 12 + i*12
		if err := ext4meta.EncodeExtentLeaf(in.Block[off:off+12], lf); err != nil {
			t.Fatalf("EncodeExtentLeaf[%d]: %v", i, err)
		}
	}
}

func (d *ext4TestDisk) commit(t *testing.T) {
	t.Helper()
	d.upper.resetStats()
	snap, err := d.dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	next, _, err := ext4blk.ReplayDiffToUpper(t.Context(), d.upper, d.manifest, snap)
	if err != nil {
		_ = d.dev.AbortSnapshot(snap)
		t.Fatalf("ReplayDiffToUpper: %v", err)
	}
	if err := d.dev.CommitSnapshot(snap); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
	d.manifest = next
}

func makePattern(n int, seed byte) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte((i*31 + int(seed)*17 + 3) & 0xFF)
	}
	return out
}

func setupHTreeSnapshot(t *testing.T) (*ext4blk.CoWDevice, *ext4blk.FrozenSnapshot, ext4meta.Superblock) {
	t.Helper()
	now := time.Unix(1700000000, 0).UTC()
	inodes := []fstree.ExportedInode{
		{
			Attr: fstree.Attr{
				Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 3,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
			Entries:   []fstree.DirEntry{{Name: "htree", Ino: 2, Kind: fstree.KindDir}},
		},
		{
			Attr: fstree.Attr{
				Ino: 2, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
			Entries: []fstree.DirEntry{
				{Name: "a.txt", Ino: 3, Kind: fstree.KindRegular},
				{Name: "b.txt", Ino: 4, Kind: fstree.KindRegular},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 3, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 0,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: 2,
		},
		{
			Attr: fstree.Attr{
				Ino: 4, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 0,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: 2,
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

	img, err := ic.Acquire(t.Context(), nextTestTreeID("htree"), func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })

	dev := newTestCoWDevice(t, img, t.TempDir(), "htree-dev", false)

	sbBuf := make([]byte, ext4meta.SuperblockSize)
	if _, err := dev.ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("ReadAt superblock: %v", err)
	}
	sb, err := ext4meta.DecodeSuperblock(sbBuf)
	if err != nil {
		t.Fatalf("DecodeSuperblock: %v", err)
	}
	gdBuf := make([]byte, ext4meta.GroupDescSize)
	if _, err := dev.ReadAt(gdBuf, ext4meta.BlockSize); err != nil {
		t.Fatalf("ReadAt GDT: %v", err)
	}
	gd, err := ext4meta.DecodeGroupDesc(gdBuf)
	if err != nil {
		t.Fatalf("DecodeGroupDesc: %v", err)
	}

	byPath := bundle.BaseManifest.ByPath()
	htreeExt4Ino := byPath["/htree"].Ext4Ino
	aExt4Ino := byPath["/htree/a.txt"].Ext4Ino
	bExt4Ino := byPath["/htree/b.txt"].Ext4Ino

	const (
		dxRootLBA = 3000
		dxNodeLBA = 3001
		leafLBA   = 3002
	)

	dxRoot := make([]byte, ext4meta.BlockSize)
	binary.LittleEndian.PutUint32(dxRoot[dxRootDotInoOff:dxRootDotInoOff+4], htreeExt4Ino)
	binary.LittleEndian.PutUint16(dxRoot[dxRootDotRecLenOff:dxRootDotRecLenOff+2], 12)
	dxRoot[dxRootDotNameLenOff] = 1
	dxRoot[dxRootDotFileTypeOff] = ext4meta.FTDir
	dxRoot[dxRootDotNameOff] = '.'
	binary.LittleEndian.PutUint32(dxRoot[dxRootDotDotOff:dxRootDotDotOff+4], ext4meta.RootIno)
	binary.LittleEndian.PutUint16(dxRoot[dxRootDotDotOff+4:dxRootDotDotOff+6], ext4meta.BlockSize-12)
	dxRoot[dxRootDotDotOff+6] = 2
	dxRoot[dxRootDotDotOff+7] = ext4meta.FTDir
	copy(dxRoot[dxRootDotDotOff+8:dxRootDotDotOff+10], "..")
	dxRoot[dxRootHashVerOff] = 1
	dxRoot[dxRootInfoLenOff] = 8
	dxRoot[dxRootIndirectOff] = 1
	binary.LittleEndian.PutUint16(dxRoot[dxRootLimitOff:dxRootLimitOff+2], 508)
	binary.LittleEndian.PutUint16(dxRoot[dxRootCountOff:dxRootCountOff+2], 2)
	binary.LittleEndian.PutUint32(dxRoot[dxRootBlockOff:dxRootBlockOff+4], 1)

	dxNode := make([]byte, ext4meta.BlockSize)
	binary.LittleEndian.PutUint32(dxNode[0:4], 0)
	binary.LittleEndian.PutUint16(dxNode[dxNodeFakeRecLenOff:dxNodeFakeRecLenOff+2], ext4meta.BlockSize)
	binary.LittleEndian.PutUint16(dxNode[dxNodeLimitOff:dxNodeLimitOff+2], 510)
	binary.LittleEndian.PutUint16(dxNode[dxNodeCountOff:dxNodeCountOff+2], 2)
	binary.LittleEndian.PutUint32(dxNode[dxNodeFirstBlockOff:dxNodeFirstBlockOff+4], 2)
	binary.LittleEndian.PutUint32(dxNode[dxNodeHashOff:dxNodeHashOff+4], 0x12345678)
	binary.LittleEndian.PutUint32(dxNode[dxNodeSecondBlkOff:dxNodeSecondBlkOff+4], 2)

	leafBlk := make([]byte, ext4meta.BlockSize)
	binary.LittleEndian.PutUint32(leafBlk[0:4], aExt4Ino)
	binary.LittleEndian.PutUint16(leafBlk[4:6], 16)
	leafBlk[6] = 5
	leafBlk[7] = ext4meta.FTRegFile
	copy(leafBlk[8:13], "a.txt")
	binary.LittleEndian.PutUint32(leafBlk[16:20], bExt4Ino)
	binary.LittleEndian.PutUint16(leafBlk[20:22], ext4meta.BlockSize-16)
	leafBlk[22] = 5
	leafBlk[23] = ext4meta.FTRegFile
	copy(leafBlk[24:29], "b.txt")

	if _, err := dev.WriteAt(dxRoot, dxRootLBA*ext4meta.BlockSize); err != nil {
		t.Fatalf("WriteAt dxRoot: %v", err)
	}
	if _, err := dev.WriteAt(dxNode, dxNodeLBA*ext4meta.BlockSize); err != nil {
		t.Fatalf("WriteAt dxNode: %v", err)
	}
	if _, err := dev.WriteAt(leafBlk, leafLBA*ext4meta.BlockSize); err != nil {
		t.Fatalf("WriteAt leafBlk: %v", err)
	}

	local := (htreeExt4Ino - 1) % sb.InodesPerGroup
	inoOff := int64(gd.InodeTableLo)*ext4meta.BlockSize + int64(local)*int64(sb.InodeSize)
	inoRaw := make([]byte, sb.InodeSize)
	if _, err := dev.ReadAt(inoRaw, inoOff); err != nil {
		t.Fatalf("ReadAt htree inode: %v", err)
	}
	parsedIno, err := ext4meta.DecodeInode(inoRaw)
	if err != nil {
		t.Fatalf("DecodeInode: %v", err)
	}
	parsedIno.Flags |= ext4meta.InodeFlagIndex | ext4meta.InodeFlagExtents
	parsedIno.Size = 3 * ext4meta.BlockSize
	parsedIno.Blocks512 = 3 * (ext4meta.BlockSize / 512)
	setInlineExtents(t, &parsedIno, []ext4meta.ExtentLeaf{{
		LogicalBlock:  0,
		Length:        3,
		PhysicalBlock: dxRootLBA,
	}})
	if err := ext4meta.EncodeInode(inoRaw, parsedIno); err != nil {
		t.Fatalf("EncodeInode: %v", err)
	}
	if _, err := dev.WriteAt(inoRaw, inoOff); err != nil {
		t.Fatalf("WriteAt htree inode: %v", err)
	}

	snap, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	t.Cleanup(func() { _ = dev.AbortSnapshot(snap) })
	return dev, snap, sb
}
