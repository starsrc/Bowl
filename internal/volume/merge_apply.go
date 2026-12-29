package volume

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

type mergeUpsertItem struct {
	path          string
	parentPath    string
	name          string
	depth         int
	srcAttr       fstree.Attr
	srcXattrs     map[string][]byte
	symlinkTarget string
}

type mergePendingFile struct {
	dstIno  fstree.Ino
	srcAttr fstree.Attr
}

type mergeXattrTarget struct {
	dstIno  fstree.Ino
	want    map[string][]byte
	existed bool
}

type mergeCreateBinding struct {
	opIdx int
	item  mergeUpsertItem
}

func (s *Store) applyMergePlan(ctx context.Context, srcLayer fstree.TreeID, u *tempUpper, plan mergePlan) error {
	if err := applyMergeDeletes(ctx, u, plan.deletes); err != nil {
		return err
	}
	return s.applyMergeUpserts(ctx, srcLayer, u, plan.upserts)
}

func applyMergeDeletes(ctx context.Context, u *tempUpper, deletes []string) error {
	if len(deletes) == 0 {
		return nil
	}
	var ops []fstree.TreeOp
	removedCount := make(map[fstree.Ino]int)
	scheduled := make(map[fstree.Ino]map[string]struct{})

	for _, cleanPath := range deletes {
		if cleanPath == "/" {
			continue
		}
		dirs, name := splitCleanPath(cleanPath)
		parentIno := fstree.RootIno
		missing := false
		for _, dirName := range dirs {
			attr, err := u.lookup(ctx, parentIno, dirName)
			if isMissingPathErr(err) {
				missing = true
				break
			}
			if err != nil {
				return mapTreeErr(err)
			}
			if attr.Kind != fstree.KindDir {
				missing = true
				break
			}
			parentIno = attr.Ino
		}
		if missing {
			continue
		}
		if scheduled[parentIno] != nil {
			if _, dup := scheduled[parentIno][name]; dup {
				continue
			}
		}
		attr, err := u.lookup(ctx, parentIno, name)
		if errors.Is(err, fstree.ErrNotFound) {
			continue
		}
		if err != nil {
			return mapTreeErr(err)
		}
		if attr.Kind == fstree.KindDir {
			entries, err := u.readDir(ctx, attr.Ino)
			if err != nil {
				return mapTreeErr(err)
			}
			if len(entries) > removedCount[attr.Ino] {
				continue
			}
			ops = append(ops, fstree.TreeOp{
				Kind: fstree.TreeOpRmdir,
				Dir:  parentIno,
				Name: name,
			})
		} else {
			ops = append(ops, fstree.TreeOp{
				Kind: fstree.TreeOpUnlink,
				Dir:  parentIno,
				Name: name,
			})
		}
		if scheduled[parentIno] == nil {
			scheduled[parentIno] = make(map[string]struct{})
		}
		scheduled[parentIno][name] = struct{}{}
		removedCount[parentIno]++
	}

	if len(ops) == 0 {
		return nil
	}
	_, err := u.ApplyTreeOpsBatch(ctx, ops)
	return mapTreeErr(err)
}

func (s *Store) applyMergeUpserts(ctx context.Context, srcLayer fstree.TreeID, u *tempUpper, upserts []string) error {
	if len(upserts) == 0 {
		return nil
	}

	items := make([]mergeUpsertItem, 0, len(upserts))
	for _, cleanPath := range upserts {
		if cleanPath == "/" {
			continue
		}
		srcAttr, err := s.trees.ResolvePath(ctx, srcLayer, cleanPath, false)
		if err != nil {
			return mapTreeErr(err)
		}
		srcXattrs, err := readAllXattrs(ctx, s.trees, srcLayer, srcAttr.Ino)
		if err != nil {
			return err
		}
		var symlinkTarget string
		if srcAttr.Kind == fstree.KindSymlink {
			symlinkTarget, err = s.trees.ReadLink(ctx, srcLayer, srcAttr.Ino)
			if err != nil {
				return mapTreeErr(err)
			}
		}
		items = append(items, mergeUpsertItem{
			path:          cleanPath,
			parentPath:    path.Dir(cleanPath),
			name:          path.Base(cleanPath),
			depth:         pathDepth(cleanPath),
			srcAttr:       srcAttr,
			srcXattrs:     srcXattrs,
			symlinkTarget: symlinkTarget,
		})
	}
	if len(items) == 0 {
		return nil
	}

	dirCache := map[string]fstree.Ino{"/": fstree.RootIno}
	var (
		pendingFiles []mergePendingFile
		xattrTargets []mergeXattrTarget
	)

	for i := 0; i < len(items); {
		depth := items[i].depth
		j := i + 1
		for j < len(items) && items[j].depth == depth {
			j++
		}
		levelItems := items[i:j]
		i = j

		type resolvedTarget struct {
			item      mergeUpsertItem
			parentIno fstree.Ino
			dstAttr   fstree.Attr
			dstExists bool
		}
		targets := make([]resolvedTarget, len(levelItems))
		var replaceDelOps []fstree.TreeOp

		for idx, item := range levelItems {
			parentIno, err := ensureDirCached(ctx, u, dirCache, item.parentPath)
			if err != nil {
				return err
			}
			dstAttr, err := u.lookup(ctx, parentIno, item.name)
			dstExists := err == nil
			if err != nil && !errors.Is(err, fstree.ErrNotFound) {
				return mapTreeErr(err)
			}
			if dstExists && dstAttr.Kind != item.srcAttr.Kind {
				if err := collectRemoveEntryOps(ctx, u, parentIno, item.name, dstAttr, &replaceDelOps); err != nil {
					return err
				}
				dstExists = false
			}
			targets[idx] = resolvedTarget{
				item:      item,
				parentIno: parentIno,
				dstAttr:   dstAttr,
				dstExists: dstExists,
			}
		}

		if len(replaceDelOps) > 0 {
			if _, err := u.ApplyTreeOpsBatch(ctx, replaceDelOps); err != nil {
				return mapTreeErr(err)
			}
		}

		var (
			levelOps []fstree.TreeOp
			bindings []mergeCreateBinding
		)
		for _, t := range targets {
			createMeta := createMetaFromAttr(t.item.srcAttr)
			switch t.item.srcAttr.Kind {
			case fstree.KindDir:
				if t.dstExists {
					levelOps = append(levelOps, fstree.TreeOp{
						Kind:    fstree.TreeOpSetAttr,
						Target:  t.dstAttr.Ino,
						SetAttr: setAttrFromAttr(t.item.srcAttr),
					})
					dirCache[t.item.path] = t.dstAttr.Ino
					xattrTargets = append(xattrTargets, mergeXattrTarget{
						dstIno:  t.dstAttr.Ino,
						want:    t.item.srcXattrs,
						existed: true,
					})
				} else {
					opIdx := len(levelOps)
					levelOps = append(levelOps, fstree.TreeOp{
						Kind:       fstree.TreeOpMkdir,
						Dir:        t.parentIno,
						Name:       t.item.name,
						CreateMeta: createMeta,
					})
					bindings = append(bindings, mergeCreateBinding{opIdx: opIdx, item: t.item})
				}
			case fstree.KindRegular:
				if t.dstExists && t.dstAttr.Nlink <= 1 {
					pendingFiles = append(pendingFiles, mergePendingFile{
						dstIno:  t.dstAttr.Ino,
						srcAttr: t.item.srcAttr,
					})
					xattrTargets = append(xattrTargets, mergeXattrTarget{
						dstIno:  t.dstAttr.Ino,
						want:    t.item.srcXattrs,
						existed: true,
					})
				} else {
					if t.dstExists {
						levelOps = append(levelOps, fstree.TreeOp{
							Kind: fstree.TreeOpUnlink,
							Dir:  t.parentIno,
							Name: t.item.name,
						})
					}
					opIdx := len(levelOps)
					levelOps = append(levelOps, fstree.TreeOp{
						Kind:       fstree.TreeOpCreateFile,
						Dir:        t.parentIno,
						Name:       t.item.name,
						CreateMeta: createMeta,
					})
					bindings = append(bindings, mergeCreateBinding{opIdx: opIdx, item: t.item})
				}
			case fstree.KindSymlink:
				if t.dstExists {
					levelOps = append(levelOps, fstree.TreeOp{
						Kind: fstree.TreeOpUnlink,
						Dir:  t.parentIno,
						Name: t.item.name,
					})
				}
				opIdx := len(levelOps)
				levelOps = append(levelOps, fstree.TreeOp{
					Kind:          fstree.TreeOpSymlink,
					Dir:           t.parentIno,
					Name:          t.item.name,
					SymlinkTarget: t.item.symlinkTarget,
					CreateMeta:    createMeta,
				})
				bindings = append(bindings, mergeCreateBinding{opIdx: opIdx, item: t.item})
			default:
				if t.dstExists {
					levelOps = append(levelOps, fstree.TreeOp{
						Kind: fstree.TreeOpUnlink,
						Dir:  t.parentIno,
						Name: t.item.name,
					})
				}
				opIdx := len(levelOps)
				levelOps = append(levelOps, fstree.TreeOp{
					Kind:       fstree.TreeOpMknod,
					Dir:        t.parentIno,
					Name:       t.item.name,
					EntryKind:  t.item.srcAttr.Kind,
					CreateMeta: createMeta,
				})
				bindings = append(bindings, mergeCreateBinding{opIdx: opIdx, item: t.item})
			}
		}

		if len(levelOps) > 0 {
			res, err := u.ApplyTreeOpsBatch(ctx, levelOps)
			if err != nil {
				return mapTreeErr(err)
			}
			for _, b := range bindings {
				ino := res.CreatedInos[b.opIdx]
				switch b.item.srcAttr.Kind {
				case fstree.KindDir:
					dirCache[b.item.path] = ino
				case fstree.KindRegular:
					pendingFiles = append(pendingFiles, mergePendingFile{
						dstIno:  ino,
						srcAttr: b.item.srcAttr,
					})
				}
				if len(b.item.srcXattrs) > 0 {
					xattrTargets = append(xattrTargets, mergeXattrTarget{
						dstIno:  ino,
						want:    b.item.srcXattrs,
						existed: false,
					})
				}
			}
		}
	}

	if len(pendingFiles) > 0 {
		writes := make([]fstree.FileDataWrite, len(pendingFiles))
		for i, pf := range pendingFiles {
			var reader io.Reader
			if pf.srcAttr.Size > 0 {
				reader = &treeFileReader{
					ctx:    ctx,
					trees:  s.trees,
					treeID: srcLayer,
					ino:    pf.srcAttr.Ino,
					size:   pf.srcAttr.Size,
				}
			}
			writes[i] = fstree.FileDataWrite{
				Ino:    pf.dstIno,
				Size:   pf.srcAttr.Size,
				Reader: reader,
			}
		}
		if err := u.WriteFilesBatch(ctx, writes); err != nil {
			return mapTreeErr(err)
		}
	}

	var postOps []fstree.TreeOp
	for _, pf := range pendingFiles {
		postOps = append(postOps, fstree.TreeOp{
			Kind:    fstree.TreeOpSetAttr,
			Target:  pf.dstIno,
			SetAttr: setAttrFromAttr(pf.srcAttr),
		})
	}
	for _, xt := range xattrTargets {
		if xt.existed {
			existing, err := u.listXattr(ctx, xt.dstIno)
			if err != nil {
				return mapTreeErr(err)
			}
			for _, name := range existing {
				if _, ok := xt.want[name]; ok {
					continue
				}
				postOps = append(postOps, fstree.TreeOp{
					Kind:      fstree.TreeOpRemoveXattr,
					Target:    xt.dstIno,
					XattrName: name,
				})
			}
		}
		if len(xt.want) > 0 {
			for _, name := range sortedKeys(xt.want) {
				postOps = append(postOps, fstree.TreeOp{
					Kind:       fstree.TreeOpSetXattr,
					Target:     xt.dstIno,
					XattrName:  name,
					XattrValue: xt.want[name],
				})
			}
		}
	}
	if len(postOps) > 0 {
		if _, err := u.ApplyTreeOpsBatch(ctx, postOps); err != nil {
			return mapTreeErr(err)
		}
	}

	return nil
}

func ensureDirCached(ctx context.Context, u *tempUpper, cache map[string]fstree.Ino, cleanDir string) (fstree.Ino, error) {
	if ino, ok := cache[cleanDir]; ok {
		return ino, nil
	}
	parentIno, err := ensureDirCached(ctx, u, cache, path.Dir(cleanDir))
	if err != nil {
		return 0, err
	}
	name := path.Base(cleanDir)
	attr, err := u.lookup(ctx, parentIno, name)
	switch {
	case err == nil:
		if attr.Kind != fstree.KindDir {
			return 0, fmt.Errorf("%w: %w", ErrInvalidInput, fstree.ErrNotDir)
		}
	case errors.Is(err, fstree.ErrNotFound):
		attr, err = u.Mkdir(ctx, parentIno, name, fstree.CreateMeta{Mode: defaultDirMode})
		if err != nil {
			return 0, mapTreeErr(err)
		}
	default:
		return 0, mapTreeErr(err)
	}
	cache[cleanDir] = attr.Ino
	return attr.Ino, nil
}

func collectRemoveEntryOps(ctx context.Context, u *tempUpper, parentIno fstree.Ino, name string, attr fstree.Attr, ops *[]fstree.TreeOp) error {
	if attr.Kind != fstree.KindDir {
		*ops = append(*ops, fstree.TreeOp{
			Kind: fstree.TreeOpUnlink,
			Dir:  parentIno,
			Name: name,
		})
		return nil
	}
	entries, err := u.readDir(ctx, attr.Ino)
	if err != nil {
		return mapTreeErr(err)
	}
	for _, entry := range entries {
		child := fstree.Attr{Ino: entry.Ino, Kind: entry.Kind}
		if err := collectRemoveEntryOps(ctx, u, attr.Ino, entry.Name, child, ops); err != nil {
			return err
		}
	}
	*ops = append(*ops, fstree.TreeOp{
		Kind: fstree.TreeOpRmdir,
		Dir:  parentIno,
		Name: name,
	})
	return nil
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
	ino    fstree.Ino
	size   int64
	off    int64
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
