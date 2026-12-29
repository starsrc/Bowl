package volume

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

func (s *Store) applyMergePlan(ctx context.Context, srcLayer fstree.TreeID, u *tempUpper, plan mergePlan) error {
	for _, p := range plan.deletes {
		if err := deletePathInUpper(ctx, u, p); err != nil {
			return err
		}
	}
	for _, p := range plan.upserts {
		if err := s.copyEntryToUpper(ctx, srcLayer, u, p); err != nil {
			return err
		}
	}
	return nil
}

func deletePathInUpper(ctx context.Context, u *tempUpper, cleanPath string) error {
	if cleanPath == "/" {
		return nil
	}
	dirs, name := splitCleanPath(cleanPath)
	parentIno := fstree.RootIno
	for _, dirName := range dirs {
		attr, err := u.lookup(ctx, parentIno, dirName)
		if isMissingPathErr(err) {
			return nil
		}
		if err != nil {
			return mapTreeErr(err)
		}
		if attr.Kind != fstree.KindDir {
			return nil
		}
		parentIno = attr.Ino
	}
	attr, err := u.lookup(ctx, parentIno, name)
	if errors.Is(err, fstree.ErrNotFound) {
		return nil
	}
	if err != nil {
		return mapTreeErr(err)
	}
	if attr.Kind == fstree.KindDir {
		err := u.Rmdir(ctx, parentIno, name)
		if errors.Is(err, fstree.ErrNotEmpty) || errors.Is(err, fstree.ErrNotFound) {
			return nil
		}
		return mapTreeErr(err)
	}
	if err := u.Unlink(ctx, parentIno, name); err != nil && !errors.Is(err, fstree.ErrNotFound) {
		return mapTreeErr(err)
	}
	return nil
}

func (s *Store) copyEntryToUpper(ctx context.Context, srcLayer fstree.TreeID, u *tempUpper, cleanPath string) error {
	if cleanPath == "/" {
		return nil
	}
	srcAttr, err := s.trees.ResolvePath(ctx, srcLayer, cleanPath, false)
	if err != nil {
		return mapTreeErr(err)
	}
	srcXattrs, err := readAllXattrs(ctx, s.trees, srcLayer, srcAttr.Ino)
	if err != nil {
		return err
	}
	parentIno, name, err := u.ensureParentDirs(ctx, cleanPath)
	if err != nil {
		return err
	}

	dstAttr, err := u.lookup(ctx, parentIno, name)
	dstExists := err == nil
	if err != nil && !errors.Is(err, fstree.ErrNotFound) {
		return mapTreeErr(err)
	}
	if dstExists && dstAttr.Kind != srcAttr.Kind {
		if err := u.removeEntryRecursive(ctx, parentIno, name, dstAttr); err != nil {
			return err
		}
		dstExists = false
	}

	dstAttr, err = s.materializeEntry(ctx, srcLayer, srcAttr, u, parentIno, name, dstAttr, dstExists)
	if err != nil {
		return err
	}
	return syncUpperXattrs(ctx, u, dstAttr.Ino, srcXattrs)
}

func (s *Store) materializeEntry(
	ctx context.Context,
	srcLayer fstree.TreeID,
	srcAttr fstree.Attr,
	u *tempUpper,
	parentIno fstree.Ino,
	name string,
	dstAttr fstree.Attr,
	dstExists bool,
) (fstree.Attr, error) {
	createMeta := createMetaFromAttr(srcAttr)
	switch srcAttr.Kind {
	case fstree.KindDir:
		if dstExists {
			return mapAttrErr(u.SetAttr(ctx, dstAttr.Ino, setAttrFromAttr(srcAttr)))
		}
		return mapAttrErr(u.Mkdir(ctx, parentIno, name, createMeta))
	case fstree.KindRegular:
		if !dstExists {
			created, err := u.CreateFile(ctx, parentIno, name, createMeta)
			if err != nil {
				return fstree.Attr{}, mapTreeErr(err)
			}
			dstAttr = created
		}
		reader := &treeFileReader{ctx: ctx, trees: s.trees, treeID: srcLayer, ino: srcAttr.Ino, size: srcAttr.Size}
		if _, err := u.writeFile(ctx, dstAttr.Ino, reader); err != nil {
			return fstree.Attr{}, mapTreeErr(err)
		}
		return mapAttrErr(u.SetAttr(ctx, dstAttr.Ino, setAttrFromAttr(srcAttr)))
	case fstree.KindSymlink:
		target, err := s.trees.ReadLink(ctx, srcLayer, srcAttr.Ino)
		if err != nil {
			return fstree.Attr{}, mapTreeErr(err)
		}
		if err := unlinkIfExists(ctx, u, parentIno, name, dstExists); err != nil {
			return fstree.Attr{}, err
		}
		return mapAttrErr(u.Symlink(ctx, parentIno, name, target, createMeta))
	default:
		if err := unlinkIfExists(ctx, u, parentIno, name, dstExists); err != nil {
			return fstree.Attr{}, err
		}
		return mapAttrErr(u.Mknod(ctx, parentIno, name, srcAttr.Kind, createMeta))
	}
}

func unlinkIfExists(ctx context.Context, u *tempUpper, parentIno fstree.Ino, name string, exists bool) error {
	if !exists {
		return nil
	}
	return mapTreeErr(u.Unlink(ctx, parentIno, name))
}

func mapAttrErr(attr fstree.Attr, err error) (fstree.Attr, error) {
	if err != nil {
		return fstree.Attr{}, mapTreeErr(err)
	}
	return attr, nil
}

func entriesIdenticalAtPath(ctx context.Context, layers treeStore, oursLayer, theirsLayer fstree.TreeID, p string, kind fstree.Kind) (bool, error) {
	if kind != fstree.KindDir {
		entries, err := layers.Diff(ctx, oursLayer, theirsLayer, p)
		if err != nil {
			return false, mapTreeErr(err)
		}
		return !slices.ContainsFunc(entries, func(e fstree.DiffEntry) bool { return e.Path == p }), nil
	}
	a, err := layers.ResolvePath(ctx, oursLayer, p, false)
	if err != nil {
		return false, mapTreeErr(err)
	}
	b, err := layers.ResolvePath(ctx, theirsLayer, p, false)
	if err != nil {
		return false, mapTreeErr(err)
	}
	if a.Mode != b.Mode || a.UID != b.UID || a.GID != b.GID {
		return false, nil
	}
	return xattrsEqual(ctx, layers, oursLayer, a.Ino, theirsLayer, b.Ino)
}

func xattrsEqual(ctx context.Context, layers treeStore, layerA fstree.TreeID, inoA fstree.Ino, layerB fstree.TreeID, inoB fstree.Ino) (bool, error) {
	namesA, err := layers.ListXattr(ctx, layerA, inoA)
	if err != nil {
		return false, mapTreeErr(err)
	}
	namesB, err := layers.ListXattr(ctx, layerB, inoB)
	if err != nil {
		return false, mapTreeErr(err)
	}
	slices.Sort(namesA)
	slices.Sort(namesB)
	if !slices.Equal(namesA, namesB) {
		return false, nil
	}
	for _, name := range namesA {
		valA, err := layers.GetXattr(ctx, layerA, inoA, name)
		if err != nil {
			return false, mapTreeErr(err)
		}
		valB, err := layers.GetXattr(ctx, layerB, inoB, name)
		if err != nil {
			return false, mapTreeErr(err)
		}
		if !bytes.Equal(valA, valB) {
			return false, nil
		}
	}
	return true, nil
}

func readAllXattrs(ctx context.Context, layers treeStore, treeID fstree.TreeID, ino fstree.Ino) (map[string][]byte, error) {
	names, err := layers.ListXattr(ctx, treeID, ino)
	if err != nil {
		return nil, mapTreeErr(err)
	}
	if len(names) == 0 {
		return nil, nil
	}
	out := make(map[string][]byte, len(names))
	for _, name := range names {
		val, err := layers.GetXattr(ctx, treeID, ino, name)
		if err != nil {
			return nil, mapTreeErr(err)
		}
		out[name] = val
	}
	return out, nil
}

func syncUpperXattrs(ctx context.Context, u *tempUpper, ino fstree.Ino, want map[string][]byte) error {
	existing, err := u.listXattr(ctx, ino)
	if err != nil {
		return mapTreeErr(err)
	}
	for _, name := range existing {
		if _, ok := want[name]; ok {
			continue
		}
		if err := u.RemoveXattr(ctx, ino, name); err != nil {
			return mapTreeErr(err)
		}
	}
	for name, val := range want {
		if err := u.SetXattr(ctx, ino, name, val); err != nil {
			return mapTreeErr(err)
		}
	}
	return nil
}

func createMetaFromAttr(a fstree.Attr) fstree.CreateMeta {
	atime, mtime, ctime := a.Atime, a.Mtime, a.Ctime
	return fstree.CreateMeta{
		Mode:  a.Mode,
		UID:   a.UID,
		GID:   a.GID,
		Rdev:  a.Rdev,
		Atime: &atime,
		Mtime: &mtime,
		Ctime: &ctime,
	}
}

func setAttrFromAttr(a fstree.Attr) fstree.SetAttrInput {
	mode, uid, gid, rdev := a.Mode, a.UID, a.GID, a.Rdev
	atime, mtime := a.Atime, a.Mtime
	return fstree.SetAttrInput{
		Mode:  &mode,
		UID:   &uid,
		GID:   &gid,
		Rdev:  &rdev,
		Atime: &atime,
		Mtime: &mtime,
	}
}

type treeFileReader struct {
	ctx    context.Context
	trees  treeStore
	treeID fstree.TreeID
	ino     fstree.Ino
	size    int64
	off     int64
}

func (r *treeFileReader) Read(p []byte) (int, error) {
	if r.off >= r.size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	if rem := r.size - r.off; int64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := r.trees.ReadAt(r.ctx, r.treeID, r.ino, p, r.off)
	r.off += int64(n)
	if err != nil {
		return n, err
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}
