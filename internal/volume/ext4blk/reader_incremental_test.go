package ext4blk_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type fullMemUpper struct {
	nextIno   fstree.Ino
	maxBytes  int64
	maxFiles  int64
	usedBytes int64
	usedFiles int64
	mutations int

	attrs    map[fstree.Ino]fstree.Attr
	files    map[fstree.Ino][]byte
	symlinks map[fstree.Ino]string
	xattrs   map[fstree.Ino]map[string][]byte
	dirs     map[fstree.Ino]map[string]fstree.Ino
}

func newFullMemUpperFromManifest(m *ext4meta.BaseManifest, initialFiles map[fstree.Ino][]byte) *fullMemUpper {
	u := &fullMemUpper{
		nextIno:  fstree.RootIno + 1,
		attrs:    make(map[fstree.Ino]fstree.Attr),
		files:    make(map[fstree.Ino][]byte),
		symlinks: make(map[fstree.Ino]string),
		xattrs:   make(map[fstree.Ino]map[string][]byte),
		dirs:     make(map[fstree.Ino]map[string]fstree.Ino),
	}
	for i := range m.Entries {
		e := &m.Entries[i]
		if e.TreeIno >= u.nextIno {
			u.nextIno = e.TreeIno + 1
		}
		u.attrs[e.TreeIno] = e.Attr
		if e.Attr.Kind == fstree.KindDir {
			dm := make(map[string]fstree.Ino, len(e.Entries))
			for _, de := range e.Entries {
				dm[de.Name] = de.Ino
			}
			u.dirs[e.TreeIno] = dm
		}
		if e.Attr.Kind == fstree.KindRegular {
			u.files[e.TreeIno] = slices.Clone(initialFiles[e.TreeIno])
		}
		if e.Attr.Kind == fstree.KindSymlink {
			u.symlinks[e.TreeIno] = e.SymlinkTarget
		}
		if len(e.Xattrs) > 0 {
			xm := make(map[string][]byte, len(e.Xattrs))
			for k, v := range e.Xattrs {
				xm[k] = slices.Clone(v)
			}
			u.xattrs[e.TreeIno] = xm
		}
	}
	return u
}

func (u *fullMemUpper) clone() *fullMemUpper {
	c := &fullMemUpper{
		nextIno:   u.nextIno,
		maxBytes:  u.maxBytes,
		maxFiles:  u.maxFiles,
		usedBytes: u.usedBytes,
		usedFiles: u.usedFiles,
		attrs:     make(map[fstree.Ino]fstree.Attr, len(u.attrs)),
		files:     make(map[fstree.Ino][]byte, len(u.files)),
		symlinks:  make(map[fstree.Ino]string, len(u.symlinks)),
		xattrs:    make(map[fstree.Ino]map[string][]byte, len(u.xattrs)),
		dirs:      make(map[fstree.Ino]map[string]fstree.Ino, len(u.dirs)),
	}
	maps.Copy(c.attrs, u.attrs)
	for k, v := range u.files {
		c.files[k] = slices.Clone(v)
	}
	maps.Copy(c.symlinks, u.symlinks)
	for k, xm := range u.xattrs {
		cm := make(map[string][]byte, len(xm))
		for xk, xv := range xm {
			cm[xk] = slices.Clone(xv)
		}
		c.xattrs[k] = cm
	}
	for k, dm := range u.dirs {
		cm := make(map[string]fstree.Ino, len(dm))
		maps.Copy(cm, dm)
		c.dirs[k] = cm
	}
	return c
}

func (u *fullMemUpper) alloc(dirIno fstree.Ino, name string, kind fstree.Kind, meta fstree.CreateMeta) (fstree.Attr, error) {
	u.mutations++
	dm, ok := u.dirs[dirIno]
	if !ok {
		return fstree.Attr{}, fmt.Errorf("missing dir %d", dirIno)
	}
	if _, exists := dm[name]; exists {
		return fstree.Attr{}, fmt.Errorf("entry %q already exists in dir %d", name, dirIno)
	}
	ino := u.nextIno
	u.nextIno++
	a := fstree.Attr{
		Ino:   ino,
		Kind:  kind,
		Mode:  meta.Mode,
		UID:   meta.UID,
		GID:   meta.GID,
		Rdev:  meta.Rdev,
		Nlink: 1,
	}
	if kind == fstree.KindDir {
		a.Nlink = 2
		u.dirs[ino] = make(map[string]fstree.Ino)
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
	dm[name] = ino
	if kind == fstree.KindRegular {
		u.files[ino] = nil
	}
	return a, nil
}

func (u *fullMemUpper) CreateFile(_ context.Context, dirIno fstree.Ino, name string, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.alloc(dirIno, name, fstree.KindRegular, meta)
}

func (u *fullMemUpper) Mkdir(_ context.Context, dirIno fstree.Ino, name string, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.alloc(dirIno, name, fstree.KindDir, meta)
}

func (u *fullMemUpper) Symlink(_ context.Context, dirIno fstree.Ino, name, target string, meta fstree.CreateMeta) (fstree.Attr, error) {
	a, err := u.alloc(dirIno, name, fstree.KindSymlink, meta)
	if err != nil {
		return fstree.Attr{}, err
	}
	u.symlinks[a.Ino] = target
	return a, nil
}

func (u *fullMemUpper) Mknod(_ context.Context, dirIno fstree.Ino, name string, kind fstree.Kind, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.alloc(dirIno, name, kind, meta)
}

func (u *fullMemUpper) Link(_ context.Context, dirIno fstree.Ino, name string, targetIno fstree.Ino) (fstree.Attr, error) {
	u.mutations++
	dm, ok := u.dirs[dirIno]
	if !ok {
		return fstree.Attr{}, fmt.Errorf("missing dir %d", dirIno)
	}
	if _, exists := dm[name]; exists {
		return fstree.Attr{}, fmt.Errorf("entry %q already exists in dir %d", name, dirIno)
	}
	a, ok := u.attrs[targetIno]
	if !ok {
		return fstree.Attr{}, fmt.Errorf("missing target inode %d", targetIno)
	}
	dm[name] = targetIno
	a.Nlink++
	u.attrs[targetIno] = a
	return a, nil
}

func (u *fullMemUpper) Unlink(_ context.Context, dirIno fstree.Ino, name string) error {
	u.mutations++
	dm, ok := u.dirs[dirIno]
	if !ok {
		return fmt.Errorf("missing dir %d", dirIno)
	}
	child, ok := dm[name]
	if !ok {
		return fmt.Errorf("missing entry %q in dir %d", name, dirIno)
	}
	if u.attrs[child].Kind == fstree.KindDir {
		return fmt.Errorf("cannot unlink dir %q", name)
	}
	delete(dm, name)
	if u.linkCount(child) == 0 {
		delete(u.attrs, child)
		delete(u.files, child)
		delete(u.symlinks, child)
		delete(u.xattrs, child)
	}
	return nil
}

func (u *fullMemUpper) Rmdir(_ context.Context, dirIno fstree.Ino, name string) error {
	u.mutations++
	dm, ok := u.dirs[dirIno]
	if !ok {
		return fmt.Errorf("missing dir %d", dirIno)
	}
	child, ok := dm[name]
	if !ok {
		return fmt.Errorf("missing dir entry %q in dir %d", name, dirIno)
	}
	if len(u.dirs[child]) != 0 {
		return fmt.Errorf("dir %q (%d) not empty: %v", name, child, u.dirs[child])
	}
	delete(dm, name)
	delete(u.dirs, child)
	delete(u.attrs, child)
	delete(u.xattrs, child)
	return nil
}

func (u *fullMemUpper) Rename(_ context.Context, oldDir fstree.Ino, oldName string, newDir fstree.Ino, newName string) error {
	u.mutations++
	odm, ok := u.dirs[oldDir]
	if !ok {
		return fmt.Errorf("missing old dir %d", oldDir)
	}
	ndm, ok := u.dirs[newDir]
	if !ok {
		return fmt.Errorf("missing new dir %d", newDir)
	}
	child, ok := odm[oldName]
	if !ok {
		return fmt.Errorf("missing entry %q in old dir %d", oldName, oldDir)
	}
	if _, exists := ndm[newName]; exists {
		return fmt.Errorf("target %q already exists in dir %d", newName, newDir)
	}
	delete(odm, oldName)
	ndm[newName] = child
	return nil
}

func (u *fullMemUpper) WriteFilesBatch(_ context.Context, writes []fstree.FileDataWrite) error {
	u.mutations++
	for _, w := range writes {
		switch {
		case w.PunchHole:
			cur := u.files[w.Ino]
			end := min(w.Offset+w.Size, int64(len(cur)))
			if w.Offset < end {
				clear(cur[w.Offset:end])
			}
		case w.Truncate:
			cur := u.files[w.Ino]
			if w.Offset <= int64(len(cur)) {
				u.files[w.Ino] = cur[:w.Offset]
			} else {
				next := make([]byte, w.Offset)
				copy(next, cur)
				u.files[w.Ino] = next
			}
		case w.Replace:
			if w.Size == 0 {
				u.files[w.Ino] = nil
			} else {
				data, err := io.ReadAll(w.Reader)
				if err != nil {
					return err
				}
				u.files[w.Ino] = data
			}
		default:
			var data []byte
			if w.Size > 0 {
				var err error
				data, err = io.ReadAll(w.Reader)
				if err != nil {
					return err
				}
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
		a := u.attrs[w.Ino]
		a.Size = int64(len(u.files[w.Ino]))
		u.attrs[w.Ino] = a
	}
	return nil
}

func (u *fullMemUpper) SetAttr(_ context.Context, ino fstree.Ino, in fstree.SetAttrInput) (fstree.Attr, error) {
	u.mutations++
	a, ok := u.attrs[ino]
	if !ok {
		return fstree.Attr{}, fstree.ErrNotFound
	}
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

func (u *fullMemUpper) SetXattr(_ context.Context, ino fstree.Ino, name string, value []byte) error {
	u.mutations++
	if _, ok := u.attrs[ino]; !ok {
		return fstree.ErrNotFound
	}
	if u.xattrs[ino] == nil {
		u.xattrs[ino] = make(map[string][]byte)
	}
	u.xattrs[ino][name] = slices.Clone(value)
	return nil
}

func (u *fullMemUpper) RemoveXattr(_ context.Context, ino fstree.Ino, name string) error {
	u.mutations++
	if _, ok := u.attrs[ino]; !ok {
		return fstree.ErrNotFound
	}
	if xm := u.xattrs[ino]; xm != nil {
		delete(xm, name)
		if len(xm) == 0 {
			delete(u.xattrs, ino)
		}
	}
	return nil
}

func (u *fullMemUpper) QuotaLimits() (int64, int64)  { return u.maxBytes, u.maxFiles }
func (u *fullMemUpper) CurrentUsage() (int64, int64) { return u.usedBytes, u.usedFiles }

func (u *fullMemUpper) linkCount(ino fstree.Ino) int {
	n := 0
	for _, dm := range u.dirs {
		for _, c := range dm {
			if c == ino {
				n++
			}
		}
	}
	return n
}

type pathSnapshot struct {
	Kind          fstree.Kind
	Mode          uint32
	UID           uint32
	GID           uint32
	Rdev          uint64
	Atime         time.Time
	Mtime         time.Time
	Ctime         time.Time
	Data          []byte
	SymlinkTarget string
	Xattrs        map[string][]byte
	HardlinkGroup string
}

func (u *fullMemUpper) snapshotByPath() map[string]pathSnapshot {
	pathsByIno := make(map[fstree.Ino][]string)
	var walk func(dir fstree.Ino, prefix string)
	walk = func(dir fstree.Ino, prefix string) {
		pathsByIno[dir] = append(pathsByIno[dir], prefix)
		dm := u.dirs[dir]
		names := make([]string, 0, len(dm))
		for name := range dm {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			child := dm[name]
			p := "/" + name
			if prefix != "/" {
				p = prefix + "/" + name
			}
			if u.attrs[child].Kind == fstree.KindDir {
				walk(child, p)
			} else {
				pathsByIno[child] = append(pathsByIno[child], p)
			}
		}
	}
	walk(fstree.RootIno, "/")

	out := make(map[string]pathSnapshot)
	for ino, paths := range pathsByIno {
		slices.Sort(paths)
		a := u.attrs[ino]
		snap := pathSnapshot{
			Kind:          a.Kind,
			Mode:          a.Mode,
			UID:           a.UID,
			GID:           a.GID,
			Rdev:          a.Rdev,
			Atime:         a.Atime,
			Mtime:         a.Mtime,
			Ctime:         a.Ctime,
			Data:          slices.Clone(u.files[ino]),
			SymlinkTarget: u.symlinks[ino],
			Xattrs:        u.xattrs[ino],
			HardlinkGroup: paths[0],
		}
		for _, p := range paths {
			out[p] = snap
		}
	}
	return out
}

type richTestDisk struct {
	dev      *ext4blk.CoWDevice
	manifest *ext4meta.BaseManifest
	upper    *fullMemUpper
	sb       ext4meta.Superblock
	itableLo uint32
	nextLBA  uint64
}

func newRichTestDisk(t *testing.T, inodes []fstree.ExportedInode, objs map[objectstore.ObjectKey][]byte) *richTestDisk {
	t.Helper()
	bundle, err := ext4meta.SynthesizeBundle(inodes, testDiskSizeBytes)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	ic, err := ext4blk.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img, err := ic.Acquire(t.Context(), nextTestTreeID("inc-diff"), func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, mapExtentReader{objs: objs})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })

	dev := newTestCoWDevice(t, img, t.TempDir(), "inc-diff-dev", false)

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

	initFiles := make(map[fstree.Ino][]byte)
	for _, ino := range inodes {
		if ino.Attr.Kind != fstree.KindRegular || ino.Attr.Size <= 0 {
			continue
		}
		buf := make([]byte, ino.Attr.Size)
		for _, ext := range ino.Extents {
			copy(buf[ext.FileOffset:ext.FileOffset+ext.Length], objs[ext.Key][ext.ObjectOffset:ext.ObjectOffset+ext.Length])
		}
		initFiles[ino.Attr.Ino] = buf
	}

	return &richTestDisk{
		dev:      dev,
		manifest: manifest,
		upper:    newFullMemUpperFromManifest(manifest, initFiles),
		sb:       sb,
		itableLo: gd.InodeTableLo,
		nextLBA:  22000,
	}
}

func (d *richTestDisk) allocLBAs(count uint64) uint64 {
	start := d.nextLBA
	d.nextLBA += count
	return start
}

func (d *richTestDisk) inodeOffset(ext4Ino uint32) int64 {
	local := (ext4Ino - 1) % d.sb.InodesPerGroup
	return int64(d.itableLo)*ext4meta.BlockSize + int64(local)*int64(d.sb.InodeSize)
}

func (d *richTestDisk) readInode(t *testing.T, ext4Ino uint32) ext4meta.RawInode {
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

func (d *richTestDisk) writeInode(t *testing.T, ext4Ino uint32, in ext4meta.RawInode) {
	t.Helper()
	raw := make([]byte, d.sb.InodeSize)
	if err := ext4meta.EncodeInode(raw, in); err != nil {
		t.Fatalf("EncodeInode %d: %v", ext4Ino, err)
	}
	if _, err := d.dev.WriteAt(raw, d.inodeOffset(ext4Ino)); err != nil {
		t.Fatalf("WriteAt inode %d: %v", ext4Ino, err)
	}
}

func (d *richTestDisk) zeroInode(t *testing.T, ext4Ino uint32) {
	t.Helper()
	if _, err := d.dev.WriteAt(make([]byte, d.sb.InodeSize), d.inodeOffset(ext4Ino)); err != nil {
		t.Fatalf("zeroInode %d: %v", ext4Ino, err)
	}
}

type dirEntrySpec struct {
	ino  uint32
	ft   uint8
	name string
}

func encodeDirBlock(selfIno, parentIno uint32, entries []dirEntrySpec) []byte {
	buf := make([]byte, ext4meta.BlockSize)
	all := make([]dirEntrySpec, 0, len(entries)+2)
	all = append(all,
		dirEntrySpec{ino: selfIno, ft: ext4meta.FTDir, name: "."},
		dirEntrySpec{ino: parentIno, ft: ext4meta.FTDir, name: ".."},
	)
	all = append(all, entries...)
	off := 0
	for i, e := range all {
		recLen := ((8 + len(e.name) + 3) / 4) * 4
		if i == len(all)-1 {
			recLen = len(buf) - off
		}
		binary.LittleEndian.PutUint32(buf[off:off+4], e.ino)
		binary.LittleEndian.PutUint16(buf[off+4:off+6], uint16(recLen))
		buf[off+6] = uint8(len(e.name))
		buf[off+7] = e.ft
		copy(buf[off+8:off+8+len(e.name)], e.name)
		off += recLen
	}
	return buf
}

func (d *richTestDisk) writeDirBlock(t *testing.T, dirLBA uint64, selfIno, parentIno uint32, entries []dirEntrySpec) {
	t.Helper()
	blk := encodeDirBlock(selfIno, parentIno, entries)
	if _, err := d.dev.WriteAt(blk, int64(dirLBA)*ext4meta.BlockSize); err != nil {
		t.Fatalf("writeDirBlock LBA %d: %v", dirLBA, err)
	}
}

func (d *richTestDisk) diffCommit(t *testing.T, expectFallback bool) *ext4blk.IncrementalFS {
	t.Helper()
	snap, err := d.dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	fullFS, err := ext4blk.ReadFS(snap)
	if err != nil {
		_ = d.dev.AbortSnapshot(snap)
		t.Fatalf("ReadFS: %v", err)
	}
	incFS, err := ext4blk.ReadFSIncremental(snap, d.manifest)
	if err != nil {
		_ = d.dev.AbortSnapshot(snap)
		t.Fatalf("ReadFSIncremental: %v", err)
	}
	if incFS.FullFallback != expectFallback {
		_ = d.dev.AbortSnapshot(snap)
		t.Fatalf("incFS.FullFallback = %v, want %v", incFS.FullFallback, expectFallback)
	}

	if !incFS.FullFallback && !incFS.NoChanges {
		assertIncMatchesFullFS(t, incFS, d.manifest, fullFS)
	}

	upperInc := d.upper.clone()
	nextInc, incRes, err := ext4blk.ReplayDiffToUpper(t.Context(), upperInc, d.manifest, snap)
	if err != nil {
		_ = d.dev.AbortSnapshot(snap)
		t.Fatalf("ReplayDiffToUpper(incremental): %v", err)
	}
	if incRes.Changed != (upperInc.mutations > 0) {
		_ = d.dev.AbortSnapshot(snap)
		t.Fatalf("incremental ReplayResult.Changed = %v, upperInc.mutations = %d", incRes.Changed, upperInc.mutations)
	}

	v1Prev := &ext4meta.BaseManifest{
		FormatVersion: ext4meta.ManifestFormatV1,
		Entries:       slices.Clone(d.manifest.Entries),
	}
	upperFull := d.upper.clone()
	nextFull, _, err := ext4blk.ReplayDiffToUpper(t.Context(), upperFull, v1Prev, snap)
	if err != nil {
		_ = d.dev.AbortSnapshot(snap)
		t.Fatalf("ReplayDiffToUpper(full): %v", err)
	}

	gotPaths := upperInc.snapshotByPath()
	wantPaths := upperFull.snapshotByPath()
	if !reflect.DeepEqual(gotPaths, wantPaths) {
		t.Fatalf("upper state diverged between incremental and full replay:\ngot  keys=%v\nwant keys=%v",
			sortedMapKeys(gotPaths), sortedMapKeys(wantPaths))
	}

	assertManifestsEquivalent(t, nextInc, nextFull)

	if err := d.dev.CommitSnapshot(snap); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
	d.manifest = nextInc
	d.upper = upperInc
	return incFS
}

func assertIncMatchesFullFS(t *testing.T, inc *ext4blk.IncrementalFS, prev *ext4meta.BaseManifest, full *ext4blk.ParsedFS) {
	t.Helper()
	prevByExt4 := prev.ByExt4Ino()
	prevLayerToExt4 := make(map[fstree.Ino]uint32, len(prev.Entries))
	for i := range prev.Entries {
		prevLayerToExt4[prev.Entries[i].TreeIno] = prev.Entries[i].Ext4Ino
	}

	gotInos := make(map[uint32]struct{}, len(prev.Entries)+len(inc.Updated))
	for i := range prev.Entries {
		e := &prev.Entries[i]
		if _, rem := inc.Removed[e.Ext4Ino]; rem {
			continue
		}
		gotInos[e.Ext4Ino] = struct{}{}
	}
	for ino := range inc.Updated {
		gotInos[ino] = struct{}{}
	}

	if len(gotInos) != len(full.ByExt4Ino) {
		t.Fatalf("reachable inode count = %d, full ReadFS = %d (updated=%d removed=%d)",
			len(gotInos), len(full.ByExt4Ino), len(inc.Updated), len(inc.Removed))
	}

	for ext4Ino, want := range full.ByExt4Ino {
		if _, ok := gotInos[ext4Ino]; !ok {
			t.Fatalf("inode %d missing from incremental result", ext4Ino)
		}
		if cur, ok := inc.Updated[ext4Ino]; ok {
			if cur.Kind != want.Kind || cur.Mode != want.Mode || cur.UID != want.UID || cur.GID != want.GID ||
				cur.Size != want.Size || cur.Rdev != want.Rdev || cur.SymlinkTarget != want.SymlinkTarget ||
				!cur.Atime.Equal(want.Atime) || !cur.Mtime.Equal(want.Mtime) || !cur.Ctime.Equal(want.Ctime) {
				t.Errorf("updated inode %d attr mismatch:\ngot  %+v\nwant %+v", ext4Ino, cur, want)
			}
			if !reflect.DeepEqual(cur.Xattrs, want.Xattrs) {
				t.Errorf("updated inode %d xattrs = %+v, want %+v", ext4Ino, cur.Xattrs, want.Xattrs)
			}
			if !reflect.DeepEqual(cur.Leaves, want.Leaves) {
				t.Errorf("updated inode %d leaves = %+v, want %+v", ext4Ino, cur.Leaves, want.Leaves)
			}
			if !reflect.DeepEqual(cur.MetaLBAs, want.MetaLBAs) {
				t.Errorf("updated inode %d metaLBAs = %+v, want %+v", ext4Ino, cur.MetaLBAs, want.MetaLBAs)
			}
			if !reflect.DeepEqual(cur.Entries, want.Entries) {
				t.Errorf("updated inode %d entries = %+v, want %+v", ext4Ino, cur.Entries, want.Entries)
			}
			continue
		}

		pe := prevByExt4[ext4Ino]
		if pe == nil {
			t.Fatalf("inode %d neither in Updated nor prev", ext4Ino)
		}
		if pe.Attr.Kind != want.Kind || pe.Attr.Mode != want.Mode || pe.Attr.UID != want.UID || pe.Attr.GID != want.GID ||
			pe.SymlinkTarget != want.SymlinkTarget || !pe.Attr.Mtime.Equal(want.Mtime) {
			t.Errorf("untouched inode %d diverged from ReadFS:\nprev %+v\nwant %+v", ext4Ino, pe.Attr, want)
		}
		if pe.Attr.Kind == fstree.KindRegular && pe.Attr.Size != want.Size {
			t.Errorf("untouched regular inode %d size = %d, want %d", ext4Ino, pe.Attr.Size, want.Size)
		}
		if !reflect.DeepEqual(pe.Xattrs, want.Xattrs) {
			t.Errorf("untouched inode %d xattrs = %+v, want %+v", ext4Ino, pe.Xattrs, want.Xattrs)
		}
		if !reflect.DeepEqual(pe.Ext4Leaves, want.Leaves) {
			t.Errorf("untouched inode %d leaves = %+v, want %+v", ext4Ino, pe.Ext4Leaves, want.Leaves)
		}
		if !reflect.DeepEqual(pe.MetaLBAs, want.MetaLBAs) {
			t.Errorf("untouched inode %d metaLBAs = %+v, want %+v", ext4Ino, pe.MetaLBAs, want.MetaLBAs)
		}
		if pe.Attr.Kind == fstree.KindDir {
			prevEntries := make([]ext4blk.ParsedDirEntry, 0, len(pe.Entries))
			for _, de := range pe.Entries {
				prevEntries = append(prevEntries, ext4blk.ParsedDirEntry{
					Name:    de.Name,
					Ext4Ino: prevLayerToExt4[de.Ino],
					Kind:    de.Kind,
				})
			}
			if !reflect.DeepEqual(prevEntries, want.Entries) {
				t.Errorf("untouched dir %d entries = %+v, want %+v", ext4Ino, prevEntries, want.Entries)
			}
		}
	}
}

func assertManifestsEquivalent(t *testing.T, got, want *ext4meta.BaseManifest) {
	t.Helper()
	if got.FormatVersion != ext4meta.ManifestFormatV2 || want.FormatVersion != ext4meta.ManifestFormatV2 {
		t.Fatalf("FormatVersion got=%d want=%d, expected both V2", got.FormatVersion, want.FormatVersion)
	}
	if len(got.Entries) != len(want.Entries) {
		t.Fatalf("len(Entries) got=%d want=%d", len(got.Entries), len(want.Entries))
	}

	gotLayerToExt4 := make(map[fstree.Ino]uint32, len(got.Entries))
	wantLayerToExt4 := make(map[fstree.Ino]uint32, len(want.Entries))
	for i := range got.Entries {
		gotLayerToExt4[got.Entries[i].TreeIno] = got.Entries[i].Ext4Ino
		wantLayerToExt4[want.Entries[i].TreeIno] = want.Entries[i].Ext4Ino
	}

	for i := range got.Entries {
		g := got.Entries[i]
		w := want.Entries[i]
		if g.Ext4Ino != w.Ext4Ino {
			t.Fatalf("Entries[%d].Ext4Ino got=%d want=%d", i, g.Ext4Ino, w.Ext4Ino)
		}
		if g.Attr.Kind != w.Attr.Kind || g.Attr.Mode != w.Attr.Mode || g.Attr.UID != w.Attr.UID || g.Attr.GID != w.Attr.GID ||
			g.Attr.Rdev != w.Attr.Rdev || !g.Attr.Atime.Equal(w.Attr.Atime) || !g.Attr.Mtime.Equal(w.Attr.Mtime) || !g.Attr.Ctime.Equal(w.Attr.Ctime) {
			t.Errorf("entry ext4=%d attr mismatch:\ngot  %+v\nwant %+v", g.Ext4Ino, g.Attr, w.Attr)
		}
		if g.Attr.Kind != fstree.KindDir && g.Attr.Size != w.Attr.Size {
			t.Errorf("entry ext4=%d size got=%d want=%d", g.Ext4Ino, g.Attr.Size, w.Attr.Size)
		}
		if g.SymlinkTarget != w.SymlinkTarget {
			t.Errorf("entry ext4=%d symlink got=%q want=%q", g.Ext4Ino, g.SymlinkTarget, w.SymlinkTarget)
		}
		if !reflect.DeepEqual(g.Xattrs, w.Xattrs) {
			t.Errorf("entry ext4=%d xattrs got=%+v want=%+v", g.Ext4Ino, g.Xattrs, w.Xattrs)
		}
		if !reflect.DeepEqual(g.Ext4Leaves, w.Ext4Leaves) {
			t.Errorf("entry ext4=%d Ext4Leaves got=%+v want=%+v", g.Ext4Ino, g.Ext4Leaves, w.Ext4Leaves)
		}
		if !reflect.DeepEqual(g.MetaLBAs, w.MetaLBAs) {
			t.Errorf("entry ext4=%d MetaLBAs got=%+v want=%+v", g.Ext4Ino, g.MetaLBAs, w.MetaLBAs)
		}
		if len(g.Entries) != len(w.Entries) {
			t.Errorf("entry ext4=%d dir entry count got=%d want=%d", g.Ext4Ino, len(g.Entries), len(w.Entries))
			continue
		}
		for j := range g.Entries {
			ge, we := g.Entries[j], w.Entries[j]
			if ge.Name != we.Name || ge.Kind != we.Kind || gotLayerToExt4[ge.Ino] != wantLayerToExt4[we.Ino] {
				t.Errorf("entry ext4=%d dirEntry[%d] got=%+v(ext4=%d) want=%+v(ext4=%d)",
					g.Ext4Ino, j, ge, gotLayerToExt4[ge.Ino], we, wantLayerToExt4[we.Ino])
			}
		}
	}
}

func sortedMapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func makeBaseRichTree(t *testing.T) ([]fstree.ExportedInode, map[objectstore.ObjectKey][]byte) {
	t.Helper()
	now := time.Unix(1700000000, 0).UTC()
	const bs = ext4meta.BlockSize
	objs := make(map[objectstore.ObjectKey][]byte)

	k1 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000101")
	objs[k1] = makePattern(4*bs, 1)

	k2 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000102")
	objs[k2] = makePattern(12*bs, 2)

	k3 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000103")
	objs[k3] = makePattern(2*bs, 3)

	var depth1Extents []fstree.FileExtent
	for i := range 8 {
		depth1Extents = append(depth1Extents, fstree.FileExtent{
			FileOffset:   int64(i*2) * bs,
			Length:       bs,
			Key:          k2,
			ObjectOffset: int64(i) * bs,
		})
	}

	slowTarget := strings.Repeat("slow-symlink-segment/", 5)

	inodes := []fstree.ExportedInode{
		{
			Attr: fstree.Attr{
				Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 5,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Entries: []fstree.DirEntry{
				{Name: "data.bin", Ino: 2, Kind: fstree.KindRegular},
				{Name: "depth1.bin", Ino: 3, Kind: fstree.KindRegular},
				{Name: "slow.lnk", Ino: 4, Kind: fstree.KindSymlink},
				{Name: "dirA", Ino: 5, Kind: fstree.KindDir},
				{Name: "dirB", Ino: 6, Kind: fstree.KindDir},
				{Name: "keep", Ino: 7, Kind: fstree.KindDir},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 2, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 4 * bs,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Extents:   []fstree.FileExtent{{FileOffset: 0, Length: 4 * bs, Key: k1, ObjectOffset: 0}},
		},
		{
			Attr: fstree.Attr{
				Ino: 3, Kind: fstree.KindRegular, Mode: 0o600, Nlink: 1, Size: 16 * bs,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Xattrs: map[string][]byte{
				"user.ext_big": bytes.Repeat([]byte("V"), 320),
				"user.ext_tag": []byte("ext_tag_val_1"),
			},
			Extents: depth1Extents,
		},
		{
			Attr: fstree.Attr{
				Ino: 4, Kind: fstree.KindSymlink, Mode: 0o777, Nlink: 1, Size: int64(len(slowTarget)),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno:     fstree.RootIno,
			SymlinkTarget: slowTarget,
		},
		{
			Attr: fstree.Attr{
				Ino: 5, Kind: fstree.KindDir, Mode: 0o755, Nlink: 3,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Entries: []fstree.DirEntry{
				{Name: "sub", Ino: 8, Kind: fstree.KindDir},
				{Name: "orphan.bin", Ino: 9, Kind: fstree.KindRegular},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 6, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
		},
		{
			Attr: fstree.Attr{
				Ino: 7, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Entries: []fstree.DirEntry{
				{Name: "shared.bin", Ino: 10, Kind: fstree.KindRegular},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 8, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: 5,
			Entries: []fstree.DirEntry{
				{Name: "deep.bin", Ino: 11, Kind: fstree.KindRegular},
				{Name: "shared_link.bin", Ino: 10, Kind: fstree.KindRegular},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 9, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 2 * bs,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: 5,
			Extents:   []fstree.FileExtent{{FileOffset: 0, Length: 2 * bs, Key: k3, ObjectOffset: 0}},
		},
		{
			Attr: fstree.Attr{
				Ino: 10, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 2, Size: 2 * bs,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: 7,
			Extents:   []fstree.FileExtent{{FileOffset: 0, Length: 2 * bs, Key: k3, ObjectOffset: 0}},
		},
		{
			Attr: fstree.Attr{
				Ino: 11, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 2 * bs,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: 8,
			Extents:   []fstree.FileExtent{{FileOffset: 0, Length: 2 * bs, Key: k3, ObjectOffset: 0}},
		},
	}
	return inodes, objs
}

func TestReadFSIncrementalDifferentialScenarios(t *testing.T) {
	const bs = ext4meta.BlockSize
	inodes, objs := makeBaseRichTree(t)
	d := newRichTestDisk(t, inodes, objs)

	t.Run("noop-fast-path", func(t *testing.T) {
		snap, err := d.dev.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		inc, err := ext4blk.ReadFSIncremental(snap, d.manifest)
		if err != nil {
			t.Fatalf("ReadFSIncremental: %v", err)
		}
		if !inc.NoChanges || inc.FullFallback {
			t.Fatalf("noop inc = (NoChanges=%v FullFallback=%v), want (true, false)", inc.NoChanges, inc.FullFallback)
		}
		upperCopy := d.upper.clone()
		next, res, err := ext4blk.ReplayDiffToUpper(t.Context(), upperCopy, d.manifest, snap)
		if err != nil {
			t.Fatalf("ReplayDiffToUpper(noop): %v", err)
		}
		if res.Changed || res.TouchedInodes != 0 {
			t.Errorf("noop ReplayResult = %+v, want {Changed:false TouchedInodes:0}", res)
		}
		if upperCopy.mutations != 0 {
			t.Errorf("noop ReplayDiffToUpper mutations = %d, want 0", upperCopy.mutations)
		}
		if !reflect.DeepEqual(next, d.manifest) {
			t.Errorf("noop ReplayDiffToUpper manifest diverged")
		}
		if err := d.dev.CommitSnapshot(snap); err != nil {
			t.Fatalf("CommitSnapshot: %v", err)
		}
	})

	t.Run("superblock-lba0-dirty-no-fallback", func(t *testing.T) {
		sbBuf := make([]byte, ext4meta.SuperblockSize)
		if _, err := d.dev.ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
			t.Fatalf("ReadAt sb: %v", err)
		}
		binary.LittleEndian.PutUint32(sbBuf[48:52], 1700009999)
		if _, err := d.dev.WriteAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
			t.Fatalf("WriteAt sb: %v", err)
		}
		snap, err := d.dev.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		inc, err := ext4blk.ReadFSIncremental(snap, d.manifest)
		if err != nil {
			_ = d.dev.AbortSnapshot(snap)
			t.Fatalf("ReadFSIncremental: %v", err)
		}
		if inc.FullFallback || len(inc.Updated) != 0 || len(inc.DirtyDirs) != 0 {
			_ = d.dev.AbortSnapshot(snap)
			t.Fatalf("superblock-only edit inc = (fallback=%v updated=%d dirtyDirs=%d), want (false, 0, 0)",
				inc.FullFallback, len(inc.Updated), len(inc.DirtyDirs))
		}
		upperCopy := d.upper.clone()
		next, res, err := ext4blk.ReplayDiffToUpper(t.Context(), upperCopy, d.manifest, snap)
		if err != nil {
			_ = d.dev.AbortSnapshot(snap)
			t.Fatalf("ReplayDiffToUpper(superblock-only): %v", err)
		}
		if res.Changed || res.TouchedInodes != 0 || upperCopy.mutations != 0 {
			_ = d.dev.AbortSnapshot(snap)
			t.Fatalf("superblock-only ReplayResult = %+v, mutations = %d, want Changed=false TouchedInodes=0 mutations=0",
				res, upperCopy.mutations)
		}
		if err := d.dev.CommitSnapshot(snap); err != nil {
			t.Fatalf("CommitSnapshot: %v", err)
		}
		d.manifest = next
	})

	t.Run("data-only-overwrite-C2", func(t *testing.T) {
		e := d.manifest.ByPath()["/data.bin"]
		phys := e.Ext4Leaves[0].PhysicalBlock + 1
		if _, err := d.dev.WriteAt(bytes.Repeat([]byte{0xC2}, bs), int64(phys)*bs); err != nil {
			t.Fatalf("WriteAt C2: %v", err)
		}
		snap, err := d.dev.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		inc, err := ext4blk.ReadFSIncremental(snap, d.manifest)
		if err != nil {
			_ = d.dev.AbortSnapshot(snap)
			t.Fatalf("ReadFSIncremental: %v", err)
		}
		if inc.FullFallback || len(inc.DirtyDirs) != 0 {
			_ = d.dev.AbortSnapshot(snap)
			t.Fatalf("C2 inc = (fallback=%v dirtyDirs=%d), want (false, 0)", inc.FullFallback, len(inc.DirtyDirs))
		}
		if _, ok := inc.DirtyDataInos[e.Ext4Ino]; !ok {
			_ = d.dev.AbortSnapshot(snap)
			t.Fatalf("C2 DirtyDataInos missing /data.bin (%d)", e.Ext4Ino)
		}
		next, res, err := ext4blk.ReplayDiffToUpper(t.Context(), d.upper, d.manifest, snap)
		if err != nil {
			_ = d.dev.AbortSnapshot(snap)
			t.Fatalf("ReplayDiffToUpper(C2): %v", err)
		}
		if !res.Changed {
			_ = d.dev.AbortSnapshot(snap)
			t.Fatalf("C2 in-place regular file overwrite ReplayResult.Changed = false, want true")
		}
		if err := d.dev.CommitSnapshot(snap); err != nil {
			t.Fatalf("CommitSnapshot: %v", err)
		}
		d.manifest = next
	})

	t.Run("dir-block-only-edit", func(t *testing.T) {
		dirB := d.manifest.ByPath()["/dirB"]
		if len(dirB.Ext4Leaves) == 0 {
			t.Fatalf("/dirB missing Ext4Leaves")
		}
		const newExt4 uint32 = 40
		now := time.Unix(1700002000, 0).UTC()
		blkLBA := d.allocLBAs(1)
		if _, err := d.dev.WriteAt(makePattern(bs, 40), int64(blkLBA)*bs); err != nil {
			t.Fatalf("WriteAt new file data: %v", err)
		}
		newIn := ext4meta.RawInode{
			Mode: ext4meta.ModeRegular | 0o644, Size: bs, LinksCount: 1,
			Atime: now, Mtime: now, Ctime: now,
		}
		setInlineExtents(t, &newIn, []ext4meta.ExtentLeaf{{LogicalBlock: 0, Length: 1, PhysicalBlock: blkLBA}})
		d.writeInode(t, newExt4, newIn)

		d.writeDirBlock(t, dirB.Ext4Leaves[0].PhysicalBlock, dirB.Ext4Ino, ext4meta.RootIno, []dirEntrySpec{
			{ino: newExt4, ft: ext4meta.FTRegFile, name: "dir_only.bin"},
		})

		inc := d.diffCommit(t, false)
		if _, ok := inc.DirtyDirs[dirB.Ext4Ino]; !ok {
			t.Errorf("dir-block-only edit: DirtyDirs missing /dirB (%d)", dirB.Ext4Ino)
		}
	})

	t.Run("fallocate-depth1-unwritten-conversion", func(t *testing.T) {
		e := d.manifest.ByPath()["/depth1.bin"]
		raw := d.readInode(t, e.Ext4Ino)
		hdr, err := ext4meta.DecodeExtentHeader(raw.Block[:12])
		if err != nil || hdr.Depth != 1 || hdr.Entries == 0 {
			t.Fatalf("expected depth=1 extent tree on /depth1.bin, got hdr=%+v err=%v", hdr, err)
		}
		idx, err := ext4meta.DecodeExtentIndex(raw.Block[12:24])
		if err != nil {
			t.Fatalf("DecodeExtentIndex: %v", err)
		}
		extBlk := make([]byte, bs)
		if _, err := d.dev.ReadAt(extBlk, int64(idx.LeafBlock)*bs); err != nil {
			t.Fatalf("ReadAt extent leaf block: %v", err)
		}
		lf2, err := ext4meta.DecodeExtentLeaf(extBlk[12+2*12 : 12+3*12])
		if err != nil {
			t.Fatalf("DecodeExtentLeaf: %v", err)
		}
		lf2.Unwritten = true
		if err := ext4meta.EncodeExtentLeaf(extBlk[12+2*12:12+3*12], lf2); err != nil {
			t.Fatalf("EncodeExtentLeaf: %v", err)
		}
		if _, err := d.dev.WriteAt(extBlk, int64(idx.LeafBlock)*bs); err != nil {
			t.Fatalf("WriteAt extent leaf block (unwritten=true): %v", err)
		}
		d.diffCommit(t, false)

		if _, err := d.dev.WriteAt(bytes.Repeat([]byte{0xFA}, bs), int64(lf2.PhysicalBlock)*bs); err != nil {
			t.Fatalf("WriteAt fallocate data: %v", err)
		}
		lf2.Unwritten = false
		if err := ext4meta.EncodeExtentLeaf(extBlk[12+2*12:12+3*12], lf2); err != nil {
			t.Fatalf("EncodeExtentLeaf: %v", err)
		}
		if _, err := d.dev.WriteAt(extBlk, int64(idx.LeafBlock)*bs); err != nil {
			t.Fatalf("WriteAt extent leaf block (unwritten=false): %v", err)
		}
		d.diffCommit(t, false)
	})

	t.Run("external-xattr-block-mutation-without-itable", func(t *testing.T) {
		e := d.manifest.ByPath()["/depth1.bin"]
		raw := d.readInode(t, e.Ext4Ino)
		if raw.FileACLLo == 0 {
			t.Fatalf("/depth1.bin expected external xattr block")
		}
		xBlk := make([]byte, bs)
		if _, err := d.dev.ReadAt(xBlk, int64(raw.FileACLLo)*bs); err != nil {
			t.Fatalf("ReadAt xattr block: %v", err)
		}
		needle := []byte("ext_tag_val_1")
		pos := bytes.LastIndex(xBlk, needle)
		if pos < 0 {
			t.Fatalf("xattr value %q not found in external xattr block", string(needle))
		}
		xBlk[pos+len(needle)-1] = '2'
		if _, err := d.dev.WriteAt(xBlk, int64(raw.FileACLLo)*bs); err != nil {
			t.Fatalf("WriteAt xattr block: %v", err)
		}
		d.diffCommit(t, false)
		gotVal := d.manifest.ByPath()["/depth1.bin"].Xattrs["user.ext_tag"]
		if string(gotVal) != "ext_tag_val_2" {
			t.Errorf("updated external xattr = %q, want %q", string(gotVal), "ext_tag_val_2")
		}
	})

	t.Run("slow-symlink-data-block-mutation", func(t *testing.T) {
		e := d.manifest.ByPath()["/slow.lnk"]
		if len(e.Ext4Leaves) == 0 {
			t.Fatalf("/slow.lnk missing Ext4Leaves")
		}
		symBlk := make([]byte, bs)
		if _, err := d.dev.ReadAt(symBlk, int64(e.Ext4Leaves[0].PhysicalBlock)*bs); err != nil {
			t.Fatalf("ReadAt slow symlink block: %v", err)
		}
		symBlk[0] = 'X'
		if _, err := d.dev.WriteAt(symBlk, int64(e.Ext4Leaves[0].PhysicalBlock)*bs); err != nil {
			t.Fatalf("WriteAt slow symlink block: %v", err)
		}
		d.diffCommit(t, true)
		if !strings.HasPrefix(d.manifest.ByPath()["/slow.lnk"].SymlinkTarget, "X") {
			t.Errorf("updated /slow.lnk target = %q, want X prefix", d.manifest.ByPath()["/slow.lnk"].SymlinkTarget)
		}
	})

	t.Run("orphan-unlinked-but-open-inode", func(t *testing.T) {
		dirA := d.manifest.ByPath()["/dirA"]
		sub := d.manifest.ByPath()["/dirA/sub"]
		orphan := d.manifest.ByPath()["/dirA/orphan.bin"]

		d.writeDirBlock(t, dirA.Ext4Leaves[0].PhysicalBlock, dirA.Ext4Ino, ext4meta.RootIno, []dirEntrySpec{
			{ino: sub.Ext4Ino, ft: ext4meta.FTDir, name: "sub"},
		})
		if _, err := d.dev.WriteAt(bytes.Repeat([]byte{0xEE}, bs), int64(orphan.Ext4Leaves[0].PhysicalBlock)*bs); err != nil {
			t.Fatalf("WriteAt orphan data: %v", err)
		}
		inO := d.readInode(t, orphan.Ext4Ino)
		inO.LinksCount = 0
		inO.Mtime = inO.Mtime.Add(time.Minute)
		d.writeInode(t, orphan.Ext4Ino, inO)

		inc := d.diffCommit(t, false)
		if _, removed := inc.Removed[orphan.Ext4Ino]; !removed {
			t.Errorf("orphan inode %d not in inc.Removed", orphan.Ext4Ino)
		}
		if d.manifest.ByPath()["/dirA/orphan.bin"] != nil {
			t.Errorf("/dirA/orphan.bin still present in manifest")
		}
	})

	t.Run("subtree-rename-mv-dirA-sub-to-dirB-sub", func(t *testing.T) {
		dirA := d.manifest.ByPath()["/dirA"]
		dirB := d.manifest.ByPath()["/dirB"]
		sub := d.manifest.ByPath()["/dirA/sub"]
		dirOnly := d.manifest.ByPath()["/dirB/dir_only.bin"]

		d.writeDirBlock(t, dirA.Ext4Leaves[0].PhysicalBlock, dirA.Ext4Ino, ext4meta.RootIno, nil)
		d.writeDirBlock(t, dirB.Ext4Leaves[0].PhysicalBlock, dirB.Ext4Ino, ext4meta.RootIno, []dirEntrySpec{
			{ino: dirOnly.Ext4Ino, ft: ext4meta.FTRegFile, name: "dir_only.bin"},
			{ino: sub.Ext4Ino, ft: ext4meta.FTDir, name: "sub"},
		})
		deep := d.manifest.ByPath()["/dirA/sub/deep.bin"]
		shared := d.manifest.ByPath()["/dirA/sub/shared_link.bin"]
		d.writeDirBlock(t, sub.Ext4Leaves[0].PhysicalBlock, sub.Ext4Ino, dirB.Ext4Ino, []dirEntrySpec{
			{ino: deep.Ext4Ino, ft: ext4meta.FTRegFile, name: "deep.bin"},
			{ino: shared.Ext4Ino, ft: ext4meta.FTRegFile, name: "shared_link.bin"},
		})

		d.diffCommit(t, false)
		if d.manifest.ByPath()["/dirB/sub/deep.bin"] == nil || d.manifest.ByPath()["/dirA/sub"] != nil {
			t.Errorf("subtree rename manifest invalid")
		}
	})

	t.Run("hardlink-add-and-remove-across-unaffected-dir", func(t *testing.T) {
		dirA := d.manifest.ByPath()["/dirA"]
		shared := d.manifest.ByPath()["/keep/shared.bin"]

		d.writeDirBlock(t, dirA.Ext4Leaves[0].PhysicalBlock, dirA.Ext4Ino, ext4meta.RootIno, []dirEntrySpec{
			{ino: shared.Ext4Ino, ft: ext4meta.FTRegFile, name: "hlink"},
		})
		inS := d.readInode(t, shared.Ext4Ino)
		inS.LinksCount++
		inS.Ctime = inS.Ctime.Add(time.Second)
		d.writeInode(t, shared.Ext4Ino, inS)
		d.diffCommit(t, false)

		d.writeDirBlock(t, dirA.Ext4Leaves[0].PhysicalBlock, dirA.Ext4Ino, ext4meta.RootIno, nil)
		inS = d.readInode(t, shared.Ext4Ino)
		inS.LinksCount--
		inS.Ctime = inS.Ctime.Add(time.Second)
		d.writeInode(t, shared.Ext4Ino, inS)
		d.diffCommit(t, false)
	})

	t.Run("subtree-delete-preserving-external-hardlink", func(t *testing.T) {
		dirB := d.manifest.ByPath()["/dirB"]
		sub := d.manifest.ByPath()["/dirB/sub"]
		deep := d.manifest.ByPath()["/dirB/sub/deep.bin"]
		shared := d.manifest.ByPath()["/keep/shared.bin"]
		dirOnly := d.manifest.ByPath()["/dirB/dir_only.bin"]

		d.writeDirBlock(t, dirB.Ext4Leaves[0].PhysicalBlock, dirB.Ext4Ino, ext4meta.RootIno, []dirEntrySpec{
			{ino: dirOnly.Ext4Ino, ft: ext4meta.FTRegFile, name: "dir_only.bin"},
		})
		d.zeroInode(t, sub.Ext4Ino)
		inS := d.readInode(t, shared.Ext4Ino)
		inS.LinksCount = 1
		d.writeInode(t, shared.Ext4Ino, inS)

		inc := d.diffCommit(t, false)
		if _, ok := inc.Removed[sub.Ext4Ino]; !ok {
			t.Errorf("sub (%d) missing from Removed", sub.Ext4Ino)
		}
		if _, ok := inc.Removed[deep.Ext4Ino]; !ok {
			t.Errorf("deep (%d) missing from Removed", deep.Ext4Ino)
		}
		if _, ok := inc.Removed[shared.Ext4Ino]; ok {
			t.Errorf("shared (%d) unexpectedly in Removed despite /keep/shared.bin", shared.Ext4Ino)
		}
	})

	t.Run("inode-reuse-regular-to-dir-and-dir-to-regular", func(t *testing.T) {
		dirB := d.manifest.ByPath()["/dirB"]
		reusedIno := d.manifest.ByPath()["/dirB/dir_only.bin"].Ext4Ino
		now := time.Unix(1700005000, 0).UTC()

		const childIno uint32 = 45
		childDataLBA := d.allocLBAs(1)
		if _, err := d.dev.WriteAt(makePattern(bs, 45), int64(childDataLBA)*bs); err != nil {
			t.Fatalf("WriteAt child data: %v", err)
		}
		childRaw := ext4meta.RawInode{
			Mode: ext4meta.ModeRegular | 0o644, Size: bs, LinksCount: 1,
			Atime: now, Mtime: now, Ctime: now,
		}
		setInlineExtents(t, &childRaw, []ext4meta.ExtentLeaf{{LogicalBlock: 0, Length: 1, PhysicalBlock: childDataLBA}})
		d.writeInode(t, childIno, childRaw)

		reusedDirLBA := d.allocLBAs(1)
		d.writeDirBlock(t, reusedDirLBA, reusedIno, dirB.Ext4Ino, []dirEntrySpec{
			{ino: childIno, ft: ext4meta.FTRegFile, name: "inside.txt"},
		})
		reusedDirRaw := ext4meta.RawInode{
			Mode: ext4meta.ModeDir | 0o755, Size: bs, LinksCount: 2,
			Atime: now, Mtime: now, Ctime: now,
		}
		setInlineExtents(t, &reusedDirRaw, []ext4meta.ExtentLeaf{{LogicalBlock: 0, Length: 1, PhysicalBlock: reusedDirLBA}})
		d.writeInode(t, reusedIno, reusedDirRaw)

		d.writeDirBlock(t, dirB.Ext4Leaves[0].PhysicalBlock, dirB.Ext4Ino, ext4meta.RootIno, []dirEntrySpec{
			{ino: reusedIno, ft: ext4meta.FTDir, name: "reused_dir"},
		})
		d.diffCommit(t, false)
		if d.manifest.ByPath()["/dirB/reused_dir/inside.txt"] == nil {
			t.Fatalf("missing /dirB/reused_dir/inside.txt after regular->dir reuse")
		}

		fileDataLBA := d.allocLBAs(1)
		if _, err := d.dev.WriteAt(makePattern(bs, 77), int64(fileDataLBA)*bs); err != nil {
			t.Fatalf("WriteAt reused_file data: %v", err)
		}
		reusedFileRaw := ext4meta.RawInode{
			Mode: ext4meta.ModeRegular | 0o644, Size: bs, LinksCount: 1,
			Atime: now.Add(time.Second), Mtime: now.Add(time.Second), Ctime: now.Add(time.Second),
		}
		setInlineExtents(t, &reusedFileRaw, []ext4meta.ExtentLeaf{{LogicalBlock: 0, Length: 1, PhysicalBlock: fileDataLBA}})
		d.writeInode(t, reusedIno, reusedFileRaw)
		d.writeDirBlock(t, dirB.Ext4Leaves[0].PhysicalBlock, dirB.Ext4Ino, ext4meta.RootIno, []dirEntrySpec{
			{ino: reusedIno, ft: ext4meta.FTRegFile, name: "reused_file"},
		})
		d.diffCommit(t, false)
		const ftSymlink uint8 = 7
		sym1 := ext4meta.RawInode{
			Mode: ext4meta.ModeSymlink | 0o777, Size: uint64(len("target-one")), LinksCount: 1,
			Atime: now.Add(2 * time.Second), Mtime: now.Add(2 * time.Second), Ctime: now.Add(2 * time.Second),
		}
		copy(sym1.Block[:], "target-one")
		d.writeInode(t, reusedIno, sym1)
		d.writeDirBlock(t, dirB.Ext4Leaves[0].PhysicalBlock, dirB.Ext4Ino, ext4meta.RootIno, []dirEntrySpec{
			{ino: reusedIno, ft: ftSymlink, name: "reused_link"},
		})
		d.diffCommit(t, false)
		if got := d.manifest.ByPath()["/dirB/reused_link"]; got == nil || got.SymlinkTarget != "target-one" {
			t.Fatalf("/dirB/reused_link = %+v, want symlink target-one", got)
		}

		sym2 := ext4meta.RawInode{
			Mode: ext4meta.ModeSymlink | 0o777, Size: uint64(len("target-two-new")), LinksCount: 1,
			Atime: now.Add(3 * time.Second), Mtime: now.Add(3 * time.Second), Ctime: now.Add(3 * time.Second),
		}
		copy(sym2.Block[:], "target-two-new")
		d.writeInode(t, reusedIno, sym2)
		d.writeDirBlock(t, dirB.Ext4Leaves[0].PhysicalBlock, dirB.Ext4Ino, ext4meta.RootIno, []dirEntrySpec{
			{ino: reusedIno, ft: ftSymlink, name: "reused_link"},
		})
		d.diffCommit(t, false)
		if got := d.manifest.ByPath()["/dirB/reused_link"]; got == nil || got.SymlinkTarget != "target-two-new" {
			t.Fatalf("/dirB/reused_link = %+v, want symlink target-two-new", got)
		}
	})

	t.Run("v1-manifest-fallback", func(t *testing.T) {
		e := d.manifest.ByPath()["/data.bin"]
		if _, err := d.dev.WriteAt(bytes.Repeat([]byte{0x5A}, bs), int64(e.Ext4Leaves[0].PhysicalBlock)*bs); err != nil {
			t.Fatalf("WriteAt data.bin: %v", err)
		}
		snap, err := d.dev.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		v1Prev := &ext4meta.BaseManifest{
			FormatVersion: ext4meta.ManifestFormatV1,
			Entries:       slices.Clone(d.manifest.Entries),
		}
		inc, err := ext4blk.ReadFSIncremental(snap, v1Prev)
		if err != nil {
			_ = d.dev.AbortSnapshot(snap)
			t.Fatalf("ReadFSIncremental(v1): %v", err)
		}
		if !inc.FullFallback {
			t.Errorf("v1 manifest FullFallback = false, want true")
		}
		if err := d.dev.AbortSnapshot(snap); err != nil {
			t.Fatalf("AbortSnapshot: %v", err)
		}
	})
}

func TestReadFSIncrementalDirtyRatioFallbackAndQuota(t *testing.T) {
	const bs = ext4meta.BlockSize
	const numFiles = 160
	now := time.Unix(1700000000, 0).UTC()

	rootEntries := make([]fstree.DirEntry, 0, numFiles)
	inodes := make([]fstree.ExportedInode, 0, numFiles+1)
	for i := range numFiles {
		ino := fstree.Ino(i + 2)
		rootEntries = append(rootEntries, fstree.DirEntry{
			Name: fmt.Sprintf("f_%03d.bin", i),
			Ino:  ino,
			Kind: fstree.KindRegular,
		})
		inodes = append(inodes, fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: ino, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 0,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
		})
	}
	slices.SortFunc(rootEntries, func(a, b fstree.DirEntry) int {
		return cmp.Compare(a.Name, b.Name)
	})
	allInodes := append([]fstree.ExportedInode{{
		Attr: fstree.Attr{
			Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
			Atime: now, Mtime: now, Ctime: now,
		},
		ParentIno: fstree.RootIno,
		Entries:   rootEntries,
	}}, inodes...)

	d := newRichTestDisk(t, allInodes, nil)

	f0 := d.manifest.ByPath()["/f_000.bin"]
	lba0 := d.allocLBAs(1)
	if _, err := d.dev.WriteAt(makePattern(bs, 1), int64(lba0)*bs); err != nil {
		t.Fatalf("WriteAt f0: %v", err)
	}
	in0 := d.readInode(t, f0.Ext4Ino)
	in0.Size = bs
	setInlineExtents(t, &in0, []ext4meta.ExtentLeaf{{LogicalBlock: 0, Length: 1, PhysicalBlock: lba0}})
	d.writeInode(t, f0.Ext4Ino, in0)

	snapQuota, err := d.dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot quota: %v", err)
	}
	tightUpper := d.upper.clone()
	tightUpper.maxBytes = 2048
	if _, _, err := ext4blk.ReplayDiffToUpper(t.Context(), tightUpper, d.manifest, snapQuota); !errors.Is(err, ext4blk.ErrQuotaExceeded) {
		t.Errorf("incremental quota error = %v, want ErrQuotaExceeded", err)
	}
	if tightUpper.mutations != 0 {
		t.Errorf("incremental quota mutations = %d, want 0", tightUpper.mutations)
	}
	if err := d.dev.AbortSnapshot(snapQuota); err != nil {
		t.Fatalf("AbortSnapshot quota: %v", err)
	}
	d.diffCommit(t, false)

	for i := 0; i < numFiles; i += 16 {
		if i > 112 {
			break
		}
		e := d.manifest.ByPath()[fmt.Sprintf("/f_%03d.bin", i)]
		in := d.readInode(t, e.Ext4Ino)
		in.Mtime = in.Mtime.Add(time.Minute)
		d.writeInode(t, e.Ext4Ino, in)
	}
	d.diffCommit(t, true)
}

type batchFullMemUpper struct {
	*fullMemUpper
	batchCalls int
}

func (b *batchFullMemUpper) ApplyTreeOpsBatch(ctx context.Context, ops []fstree.TreeOp) (fstree.TreeBatchResult, error) {
	b.batchCalls++
	tempToIno := make(map[uint32]fstree.Ino)
	resolve := func(ref fstree.BatchIno) (fstree.Ino, error) {
		if ref.TempID > 0 {
			ino, ok := tempToIno[ref.TempID]
			if !ok {
				return 0, fmt.Errorf("unknown temp id %d", ref.TempID)
			}
			return ino, nil
		}
		return ref.Ino, nil
	}
	for _, op := range ops {
		switch op.Kind {
		case fstree.TreeOpCreateFile:
			dir, err := resolve(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			a, err := b.CreateFile(ctx, dir, op.Name, op.CreateMeta)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if op.AssignTempID > 0 {
				tempToIno[op.AssignTempID] = a.Ino
			}
		case fstree.TreeOpMkdir:
			dir, err := resolve(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			a, err := b.Mkdir(ctx, dir, op.Name, op.CreateMeta)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if op.AssignTempID > 0 {
				tempToIno[op.AssignTempID] = a.Ino
			}
		case fstree.TreeOpSymlink:
			dir, err := resolve(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			a, err := b.Symlink(ctx, dir, op.Name, op.SymlinkTarget, op.CreateMeta)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if op.AssignTempID > 0 {
				tempToIno[op.AssignTempID] = a.Ino
			}
		case fstree.TreeOpMknod:
			dir, err := resolve(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			a, err := b.Mknod(ctx, dir, op.Name, op.EntryKind, op.CreateMeta)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if op.AssignTempID > 0 {
				tempToIno[op.AssignTempID] = a.Ino
			}
		case fstree.TreeOpLink:
			dir, err := resolve(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			target, err := resolve(op.Target)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if _, err := b.Link(ctx, dir, op.Name, target); err != nil {
				return fstree.TreeBatchResult{}, err
			}
		case fstree.TreeOpUnlink:
			dir, err := resolve(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if err := b.Unlink(ctx, dir, op.Name); err != nil {
				return fstree.TreeBatchResult{}, err
			}
		case fstree.TreeOpRmdir:
			dir, err := resolve(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if err := b.Rmdir(ctx, dir, op.Name); err != nil {
				return fstree.TreeBatchResult{}, err
			}
		case fstree.TreeOpRename:
			oldDir, err := resolve(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			newDir, err := resolve(op.NewDir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if err := b.Rename(ctx, oldDir, op.Name, newDir, op.NewName); err != nil {
				return fstree.TreeBatchResult{}, err
			}
		case fstree.TreeOpSetAttr:
			target, err := resolve(op.Target)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if _, err := b.SetAttr(ctx, target, op.SetAttr); err != nil {
				return fstree.TreeBatchResult{}, err
			}
		case fstree.TreeOpSetXattr:
			target, err := resolve(op.Target)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if err := b.SetXattr(ctx, target, op.XattrName, op.XattrValue); err != nil {
				return fstree.TreeBatchResult{}, err
			}
		case fstree.TreeOpRemoveXattr:
			target, err := resolve(op.Target)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			if err := b.RemoveXattr(ctx, target, op.XattrName); err != nil {
				return fstree.TreeBatchResult{}, err
			}
		default:
			return fstree.TreeBatchResult{}, fmt.Errorf("unexpected op kind %v", op.Kind)
		}
	}
	return fstree.TreeBatchResult{TempToIno: tempToIno}, nil
}

func TestReplayDiffToUpperIncrementalDeleteNonEmptyDirWithBatchWriter(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	inodes := []fstree.ExportedInode{
		{
			Attr:      fstree.Attr{Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 3, Atime: now, Mtime: now, Ctime: now},
			ParentIno: fstree.RootIno,
			Entries: []fstree.DirEntry{
				{Name: "keep.txt", Ino: 2, Kind: fstree.KindRegular},
				{Name: "tmp.ci", Ino: 3, Kind: fstree.KindDir},
			},
		},
		{
			Attr:      fstree.Attr{Ino: 2, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 0, Atime: now, Mtime: now, Ctime: now},
			ParentIno: fstree.RootIno,
		},
		{
			Attr:      fstree.Attr{Ino: 3, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2, Atime: now, Mtime: now, Ctime: now},
			ParentIno: fstree.RootIno,
			Entries: []fstree.DirEntry{
				{Name: "control", Ino: 4, Kind: fstree.KindRegular},
			},
		},
		{
			Attr:      fstree.Attr{Ino: 4, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 0, Atime: now, Mtime: now, Ctime: now},
			ParentIno: 3,
		},
	}

	d := newRichTestDisk(t, inodes, nil)
	byPath := d.manifest.ByPath()
	rootEntry := byPath["/"]
	keepEntry := byPath["/keep.txt"]
	tmpDir := byPath["/tmp.ci"]
	ctrlFile := byPath["/tmp.ci/control"]

	d.writeDirBlock(t, rootEntry.Ext4Leaves[0].PhysicalBlock, ext4meta.RootIno, ext4meta.RootIno, []dirEntrySpec{
		{ino: keepEntry.Ext4Ino, ft: ext4meta.FTRegFile, name: "keep.txt"},
	})
	rootIno := d.readInode(t, ext4meta.RootIno)
	rootIno.LinksCount = 2
	rootIno.Mtime = now.Add(time.Minute)
	rootIno.Ctime = now.Add(time.Minute)
	d.writeInode(t, ext4meta.RootIno, rootIno)

	d.writeDirBlock(t, tmpDir.Ext4Leaves[0].PhysicalBlock, tmpDir.Ext4Ino, ext4meta.RootIno, nil)
	tmpIno := d.readInode(t, tmpDir.Ext4Ino)
	tmpIno.LinksCount = 0
	d.writeInode(t, tmpDir.Ext4Ino, tmpIno)

	ctrlIno := d.readInode(t, ctrlFile.Ext4Ino)
	ctrlIno.LinksCount = 0
	d.writeInode(t, ctrlFile.Ext4Ino, ctrlIno)

	snap, err := d.dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	inc, err := ext4blk.ReadFSIncremental(snap, d.manifest)
	if err != nil {
		_ = d.dev.AbortSnapshot(snap)
		t.Fatalf("ReadFSIncremental: %v", err)
	}
	if inc.FullFallback {
		_ = d.dev.AbortSnapshot(snap)
		t.Fatalf("expected incremental replay, got FullFallback=true")
	}

	bw := &batchFullMemUpper{fullMemUpper: d.upper.clone()}
	nextManifest, res, err := ext4blk.ReplayDiffToUpper(t.Context(), bw, d.manifest, snap)
	if err != nil {
		_ = d.dev.AbortSnapshot(snap)
		t.Fatalf("ReplayDiffToUpper(incremental delete non-empty dir): %v", err)
	}
	if !res.Changed {
		t.Errorf("ReplayResult.Changed = false, want true")
	}
	if bw.batchCalls < 2 {
		t.Errorf("ApplyTreeOpsBatch calls = %d, want >= 2 (namespace + metadata)", bw.batchCalls)
	}
	if nextManifest.ByPath()["/tmp.ci"] != nil || nextManifest.ByPath()["/tmp.ci/control"] != nil {
		t.Errorf("deleted /tmp.ci still present in manifest: %v", sortedMapKeys(nextManifest.ByPath()))
	}
	if _, exists := bw.attrs[tmpDir.TreeIno]; exists {
		t.Errorf("deleted directory layer inode %d still present in upper", tmpDir.TreeIno)
	}
	if err := d.dev.CommitSnapshot(snap); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
}
