package fstree

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/volume/fstree/metadata/sqlcgen"
)

const diffChunkSize = 64 << 10

type contentCompareTask struct {
	path string
	size int64
	extA []FileExtent
	extB []FileExtent
}

type diffIndex struct {
	dirtyDirs          map[Ino]bool
	dirtyChildDirs     map[Ino]map[Ino]struct{}
	tracedBaseDirs     map[Ino]bool
	tracedTargetDirs   map[Ino]bool
	modifiedNonDirInos map[Ino]struct{}
	remainingBaseLinks map[Ino]int32
	remainingBaseTotal int64
}

func (idx *diffIndex) hasAnyChange() bool {
	if idx == nil {
		return false
	}
	return len(idx.dirtyDirs) > 0 || len(idx.modifiedNonDirInos) > 0
}

func (idx *diffIndex) isDirtyDir(ino Ino) bool {
	return idx != nil && idx.dirtyDirs[ino]
}

func (idx *diffIndex) isModifiedNonDir(ino Ino) bool {
	if idx == nil {
		return false
	}
	_, ok := idx.modifiedNonDirInos[ino]
	return ok
}

func (idx *diffIndex) hasRemainingBaseLinks() bool {
	return idx != nil && idx.remainingBaseTotal > 0
}

func (idx *diffIndex) needsScanUnchangedDir(dirInoA, dirInoB Ino) bool {
	if idx == nil {
		return false
	}
	if idx.remainingBaseTotal > 0 {
		return true
	}
	if len(idx.dirtyChildDirs[dirInoA]) > 0 {
		return true
	}
	if dirInoB != dirInoA && len(idx.dirtyChildDirs[dirInoB]) > 0 {
		return true
	}
	return false
}

func (idx *diffIndex) markBaseSeen(ino Ino) {
	if idx == nil || idx.remainingBaseTotal == 0 {
		return
	}
	if rem := idx.remainingBaseLinks[ino]; rem > 0 {
		idx.remainingBaseLinks[ino] = rem - 1
		idx.remainingBaseTotal--
	}
}

func (idx *diffIndex) markDirAndAncestors(
	ctx context.Context,
	q *sqlcgen.Queries,
	treeRoot int64,
	traced map[Ino]bool,
	dirRow sqlcgen.FstreeInode,
) error {
	cur := dirRow
	for {
		curIno := Ino(cur.Ino)
		idx.dirtyDirs[curIno] = true
		if traced[curIno] {
			return nil
		}
		traced[curIno] = true

		if curIno == RootIno || cur.ParentIno <= 0 || Ino(cur.ParentIno) == curIno {
			return nil
		}
		parentIno := Ino(cur.ParentIno)
		children := idx.dirtyChildDirs[parentIno]
		if children == nil {
			children = make(map[Ino]struct{})
			idx.dirtyChildDirs[parentIno] = children
		}
		children[curIno] = struct{}{}

		parentRow, err := lookupInodeRead(ctx, q, treeRoot, parentIno)
		if err != nil {
			return err
		}
		cur = parentRow
	}
}

type diffRunner struct {
	baseTreeRoot   int64
	targetTreeRoot int64
	idx            *diffIndex
	entries        []DiffEntry
	contentChecks  []contentCompareTask
}

func (s *Store) Diff(ctx context.Context, baseID, targetID TreeID, subpath string) ([]DiffEntry, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateTreeID(baseID); err != nil {
		return nil, err
	}
	if err := ValidateTreeID(targetID); err != nil {
		return nil, err
	}
	cleanSubpath, err := cleanDiffSubpath(subpath)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	runner := &diffRunner{
		entries: []DiffEntry{},
	}

	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		baseTree, err := q.GetTree(ctx, string(baseID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if baseID == targetID {
			return nil
		}
		targetTree, err := q.GetTree(ctx, string(targetID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if baseTree.InodeTreeRoot == targetTree.InodeTreeRoot {
			return nil
		}

		runner.baseTreeRoot = baseTree.InodeTreeRoot
		runner.targetTreeRoot = targetTree.InodeTreeRoot

		if cleanSubpath == "/" {
			idx, err := buildDiffIndex(ctx, q, baseTree.InodeTreeRoot, targetTree.InodeTreeRoot)
			if err != nil {
				return err
			}
			if !idx.hasAnyChange() {
				return nil
			}
			runner.idx = idx

			rootA, err := lookupInodeRead(ctx, q, baseTree.InodeTreeRoot, RootIno)
			if err != nil {
				return err
			}
			rootB, err := lookupInodeRead(ctx, q, targetTree.InodeTreeRoot, RootIno)
			if err != nil {
				return err
			}
			return runner.compareInodes(ctx, q, "/", rootA, rootB)
		}

		inodeA, foundA, err := lookupPathForDiff(ctx, q, baseTree.InodeTreeRoot, cleanSubpath)
		if err != nil {
			return err
		}
		inodeB, foundB, err := lookupPathForDiff(ctx, q, targetTree.InodeTreeRoot, cleanSubpath)
		if err != nil {
			return err
		}
		if !foundA && !foundB {
			return nil
		}
		if !foundA {
			return runner.emitSubtreeRow(ctx, q, targetTree.InodeTreeRoot, cleanSubpath, inodeB, DiffAdded)
		}
		if !foundB {
			return runner.emitSubtreeRow(ctx, q, baseTree.InodeTreeRoot, cleanSubpath, inodeA, DiffDeleted)
		}

		if Kind(inodeA.Kind) == KindDir && Kind(inodeB.Kind) == KindDir {
			idx, err := buildDiffIndex(ctx, q, baseTree.InodeTreeRoot, targetTree.InodeTreeRoot)
			if err != nil {
				return err
			}
			if !idx.hasAnyChange() {
				return nil
			}
			runner.idx = idx
		}

		return runner.compareInodes(ctx, q, cleanSubpath, inodeA, inodeB)
	}); err != nil {
		return nil, err
	}

	if len(runner.contentChecks) > 0 {
		bufA := make([]byte, diffChunkSize)
		bufB := make([]byte, diffChunkSize)
		for _, chk := range runner.contentChecks {
			equal, err := s.compareFileExtentsContent(ctx, chk, bufA, bufB)
			if err != nil {
				return nil, err
			}
			if !equal {
				runner.entries = append(runner.entries, DiffEntry{
					Path:    chk.path,
					Kind:    DiffModified,
					OldKind: KindRegular,
					NewKind: KindRegular,
				})
			}
		}
	}

	slices.SortFunc(runner.entries, func(a, b DiffEntry) int {
		return cmp.Compare(a.Path, b.Path)
	})
	return runner.entries, nil
}

func cleanDiffSubpath(subpath string) (string, error) {
	if !utf8.ValidString(subpath) {
		return "", fmt.Errorf("%w: subpath is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(subpath, 0) >= 0 {
		return "", fmt.Errorf("%w: subpath must not contain NUL byte", ErrInvalidInput)
	}
	if subpath == "" || subpath == "/" {
		return "/", nil
	}
	cleaned := path.Clean("/" + subpath)
	if cleaned == "/" {
		return "/", nil
	}
	for comp := range strings.SplitSeq(cleaned[1:], "/") {
		if len(comp) > MaxEntryNameLength {
			return "", fmt.Errorf("%w: path component length %d exceeds max %d", ErrInvalidInput, len(comp), MaxEntryNameLength)
		}
	}
	return cleaned, nil
}

func joinDiffPath(parent, name string) string {
	if parent == "/" {
		return "/" + name
	}
	return parent + "/" + name
}

func lookupPathForDiff(ctx context.Context, q *sqlcgen.Queries, treeRoot int64, cleanPath string) (sqlcgen.FstreeInode, bool, error) {
	cur, err := lookupInodeRead(ctx, q, treeRoot, RootIno)
	if err != nil {
		return sqlcgen.FstreeInode{}, false, err
	}
	if cleanPath == "/" {
		return cur, true, nil
	}
	for comp := range strings.SplitSeq(cleanPath[1:], "/") {
		if Kind(cur.Kind) != KindDir {
			return sqlcgen.FstreeInode{}, false, nil
		}
		childIno, ok, err := dirLookup(ctx, q, nullableInt64(cur.DirRootID), comp)
		if err != nil {
			return sqlcgen.FstreeInode{}, false, err
		}
		if !ok {
			return sqlcgen.FstreeInode{}, false, nil
		}
		cur, err = lookupInodeRead(ctx, q, treeRoot, childIno)
		if err != nil {
			return sqlcgen.FstreeInode{}, false, err
		}
	}
	return cur, true, nil
}

func buildDiffIndex(ctx context.Context, q *sqlcgen.Queries, baseTreeRoot, targetTreeRoot int64) (*diffIndex, error) {
	changes, err := collectInodeChanges(ctx, q, baseTreeRoot, targetTreeRoot)
	if err != nil {
		return nil, err
	}

	idx := &diffIndex{
		dirtyDirs:          make(map[Ino]bool),
		dirtyChildDirs:     make(map[Ino]map[Ino]struct{}),
		tracedBaseDirs:     make(map[Ino]bool),
		tracedTargetDirs:   make(map[Ino]bool),
		modifiedNonDirInos: make(map[Ino]struct{}),
		remainingBaseLinks: make(map[Ino]int32),
	}

	for ino, ch := range changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch {
		case ch.OldID > 0 && ch.NewID == 0:
			oldRow, err := q.GetInode(ctx, ch.OldID)
			if err != nil {
				return nil, err
			}
			if Kind(oldRow.Kind) == KindDir {
				if err := idx.markDirAndAncestors(ctx, q, baseTreeRoot, idx.tracedBaseDirs, oldRow); err != nil {
					return nil, err
				}
			}

		case ch.OldID == 0 && ch.NewID > 0:
			newRow, err := q.GetInode(ctx, ch.NewID)
			if err != nil {
				return nil, err
			}
			if Kind(newRow.Kind) == KindDir {
				if err := idx.markDirAndAncestors(ctx, q, targetTreeRoot, idx.tracedTargetDirs, newRow); err != nil {
					return nil, err
				}
			}

		default:
			oldRow, err := q.GetInode(ctx, ch.OldID)
			if err != nil {
				return nil, err
			}
			newRow, err := q.GetInode(ctx, ch.NewID)
			if err != nil {
				return nil, err
			}
			oldIsDir := Kind(oldRow.Kind) == KindDir
			newIsDir := Kind(newRow.Kind) == KindDir
			if oldIsDir || newIsDir {
				dirChanged := oldIsDir != newIsDir ||
					nullableInt64(oldRow.DirRootID) != nullableInt64(newRow.DirRootID) ||
					oldRow.ParentIno != newRow.ParentIno
				if !dirChanged {
					sameAttrs, err := dirSemanticAttrsEqual(oldRow, newRow)
					if err != nil {
						return nil, err
					}
					dirChanged = !sameAttrs
				}
				if dirChanged {
					if oldIsDir {
						if err := idx.markDirAndAncestors(ctx, q, baseTreeRoot, idx.tracedBaseDirs, oldRow); err != nil {
							return nil, err
						}
					}
					if newIsDir {
						if err := idx.markDirAndAncestors(ctx, q, targetTreeRoot, idx.tracedTargetDirs, newRow); err != nil {
							return nil, err
						}
					}
				}
				continue
			}

			same, err := nonDirDefinitelyEqual(oldRow, newRow)
			if err != nil {
				return nil, err
			}
			if !same {
				idx.modifiedNonDirInos[ino] = struct{}{}
				if oldRow.Nlink > 0 {
					idx.remainingBaseLinks[ino] = oldRow.Nlink
					idx.remainingBaseTotal += int64(oldRow.Nlink)
				}
			}
		}
	}

	return idx, nil
}

func (d *diffRunner) compareInodes(ctx context.Context, q *sqlcgen.Queries, p string, a, b sqlcgen.FstreeInode) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	kindA := Kind(a.Kind)
	kindB := Kind(b.Kind)

	if kindA == KindDir && kindB == KindDir {
		return d.compareDirs(ctx, q, p, a, b)
	}

	if kindA != kindB {
		if p != "/" {
			d.entries = append(d.entries, DiffEntry{
				Path:    p,
				Kind:    DiffModified,
				OldKind: kindA,
				NewKind: kindB,
			})
		}
		if kindA == KindDir {
			return d.emitDirChildren(ctx, q, d.baseTreeRoot, p, a, DiffDeleted)
		}
		if kindB == KindDir {
			return d.emitDirChildren(ctx, q, d.targetTreeRoot, p, b, DiffAdded)
		}
		return nil
	}

	if a.ID == b.ID {
		return nil
	}

	metaEqual, err := nonDirMetaEqual(a, b)
	if err != nil {
		return err
	}
	if !metaEqual {
		d.entries = append(d.entries, DiffEntry{
			Path:    p,
			Kind:    DiffModified,
			OldKind: kindA,
			NewKind: kindB,
		})
		return nil
	}

	if kindA == KindRegular && a.Size > 0 {
		if bytes.Equal(a.Extents, b.Extents) {
			return nil
		}
		extA, err := unmarshalExtents(a.Extents)
		if err != nil {
			return err
		}
		extB, err := unmarshalExtents(b.Extents)
		if err != nil {
			return err
		}
		if slices.Equal(extA, extB) {
			return nil
		}
		d.contentChecks = append(d.contentChecks, contentCompareTask{
			path: p,
			size: a.Size,
			extA: extA,
			extB: extB,
		})
	}
	return nil
}

func (d *diffRunner) compareDirs(ctx context.Context, q *sqlcgen.Queries, p string, dirA, dirB sqlcgen.FstreeInode) error {
	if dirA.ID != dirB.ID && p != "/" {
		sameAttrs, err := dirSemanticAttrsEqual(dirA, dirB)
		if err != nil {
			return err
		}
		if !sameAttrs {
			d.entries = append(d.entries, DiffEntry{
				Path:    p,
				Kind:    DiffModified,
				OldKind: KindDir,
				NewKind: KindDir,
			})
		}
	}

	rootA := nullableInt64(dirA.DirRootID)
	rootB := nullableInt64(dirB.DirRootID)
	if rootA == rootB {
		if rootA <= 0 {
			return nil
		}
		if !d.idx.needsScanUnchangedDir(Ino(dirA.Ino), Ino(dirB.Ino)) {
			return nil
		}
		return d.scanUnchangedDirNode(ctx, q, p, rootA)
	}

	return d.diffDirNodes(ctx, q, p, Ino(dirA.Ino), Ino(dirB.Ino), rootA, rootB)
}

func (d *diffRunner) diffDirNodes(
	ctx context.Context,
	q *sqlcgen.Queries,
	dirPath string,
	dirInoA, dirInoB Ino,
	nodeIDA, nodeIDB int64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if nodeIDA == nodeIDB {
		if nodeIDA <= 0 {
			return nil
		}
		if !d.idx.needsScanUnchangedDir(dirInoA, dirInoB) {
			return nil
		}
		return d.scanUnchangedDirNode(ctx, q, dirPath, nodeIDA)
	}
	if nodeIDA <= 0 {
		return d.emitDirNodeSubtree(ctx, q, d.targetTreeRoot, dirPath, nodeIDB, DiffAdded)
	}
	if nodeIDB <= 0 {
		return d.emitDirNodeSubtree(ctx, q, d.baseTreeRoot, dirPath, nodeIDA, DiffDeleted)
	}

	nodeA, err := q.GetDirNode(ctx, nodeIDA)
	if err != nil {
		return err
	}
	nodeB, err := q.GetDirNode(ctx, nodeIDB)
	if err != nil {
		return err
	}

	if nodeA.Level > 0 && nodeB.Level > 0 && nodeA.Level == nodeB.Level {
		if len(nodeA.Children) != dirTreeFanout {
			return fmt.Errorf("%w: dir_node %d has %d children", ErrIntegrityMismatch, nodeA.ID, len(nodeA.Children))
		}
		if len(nodeB.Children) != dirTreeFanout {
			return fmt.Errorf("%w: dir_node %d has %d children", ErrIntegrityMismatch, nodeB.ID, len(nodeB.Children))
		}

		var unchanged []int64
		for slot := range dirTreeFanout {
			cA := nodeA.Children[slot]
			cB := nodeB.Children[slot]
			if cA == cB {
				if cA > 0 {
					unchanged = append(unchanged, cA)
				}
				continue
			}
			if err := d.diffDirNodes(ctx, q, dirPath, dirInoA, dirInoB, cA, cB); err != nil {
				return err
			}
		}
		if len(unchanged) > 0 && d.idx.needsScanUnchangedDir(dirInoA, dirInoB) {
			for _, cid := range unchanged {
				if !d.idx.needsScanUnchangedDir(dirInoA, dirInoB) {
					break
				}
				if err := d.scanUnchangedDirNode(ctx, q, dirPath, cid); err != nil {
					return err
				}
			}
		}
		return nil
	}

	var entriesA map[string]uint64
	if nodeA.Level == 0 {
		entriesA, err = unmarshalDirEntries(nodeA.Entries)
	} else {
		entriesA, err = collectDirNodeEntries(ctx, q, nodeA.ID)
	}
	if err != nil {
		return err
	}

	var entriesB map[string]uint64
	if nodeB.Level == 0 {
		entriesB, err = unmarshalDirEntries(nodeB.Entries)
	} else {
		entriesB, err = collectDirNodeEntries(ctx, q, nodeB.ID)
	}
	if err != nil {
		return err
	}

	return d.diffEntryMaps(ctx, q, dirPath, entriesA, entriesB)
}

func (d *diffRunner) scanUnchangedDirNode(ctx context.Context, q *sqlcgen.Queries, dirPath string, nodeID int64) error {
	entries, err := collectDirNodeEntries(ctx, q, nodeID)
	if err != nil {
		return err
	}
	for name, rawIno := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		childIno := Ino(rawIno)
		d.idx.markBaseSeen(childIno)
		childPath := joinDiffPath(dirPath, name)

		if d.idx.isDirtyDir(childIno) || d.idx.isModifiedNonDir(childIno) {
			rowA, err := lookupInodeRead(ctx, q, d.baseTreeRoot, childIno)
			if err != nil {
				return err
			}
			rowB, err := lookupInodeRead(ctx, q, d.targetTreeRoot, childIno)
			if err != nil {
				return err
			}
			if err := d.compareInodes(ctx, q, childPath, rowA, rowB); err != nil {
				return err
			}
			continue
		}

		if d.idx.hasRemainingBaseLinks() {
			rowA, err := lookupInodeRead(ctx, q, d.baseTreeRoot, childIno)
			if err != nil {
				return err
			}
			if Kind(rowA.Kind) == KindDir {
				childDirRoot := nullableInt64(rowA.DirRootID)
				if childDirRoot > 0 {
					if err := d.scanUnchangedDirNode(ctx, q, childPath, childDirRoot); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func (d *diffRunner) diffEntryMaps(ctx context.Context, q *sqlcgen.Queries, dirPath string, entriesA, entriesB map[string]uint64) error {
	for name, rawInoA := range entriesA {
		if err := ctx.Err(); err != nil {
			return err
		}
		inoA := Ino(rawInoA)
		childPath := joinDiffPath(dirPath, name)
		rawInoB, inB := entriesB[name]
		if !inB {
			if err := d.emitSubtree(ctx, q, d.baseTreeRoot, childPath, inoA, DiffDeleted); err != nil {
				return err
			}
			continue
		}

		d.idx.markBaseSeen(inoA)
		inoB := Ino(rawInoB)
		if inoA == inoB && !d.idx.isDirtyDir(inoA) && !d.idx.isModifiedNonDir(inoA) && !d.idx.hasRemainingBaseLinks() {
			continue
		}

		idA, err := lookupInodeIDRead(ctx, q, d.baseTreeRoot, inoA)
		if err != nil {
			return err
		}
		idB, err := lookupInodeIDRead(ctx, q, d.targetTreeRoot, inoB)
		if err != nil {
			return err
		}
		if idA == idB {
			if !d.idx.isDirtyDir(inoA) && !d.idx.hasRemainingBaseLinks() {
				continue
			}
			row, err := q.GetInode(ctx, idA)
			if err != nil {
				return err
			}
			if Kind(row.Kind) == KindDir {
				if err := d.compareDirs(ctx, q, childPath, row, row); err != nil {
					return err
				}
			}
			continue
		}

		rowA, err := q.GetInode(ctx, idA)
		if err != nil {
			return err
		}
		rowB, err := q.GetInode(ctx, idB)
		if err != nil {
			return err
		}
		if err := d.compareInodes(ctx, q, childPath, rowA, rowB); err != nil {
			return err
		}
	}

	for name, rawInoB := range entriesB {
		if _, inA := entriesA[name]; inA {
			continue
		}
		if err := d.emitSubtree(ctx, q, d.targetTreeRoot, joinDiffPath(dirPath, name), Ino(rawInoB), DiffAdded); err != nil {
			return err
		}
	}
	return nil
}

func (d *diffRunner) emitSubtree(ctx context.Context, q *sqlcgen.Queries, treeRoot int64, p string, ino Ino, kind DiffKind) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if kind == DiffDeleted {
		d.idx.markBaseSeen(ino)
	}
	row, err := lookupInodeRead(ctx, q, treeRoot, ino)
	if err != nil {
		return err
	}
	return d.emitSubtreeRow(ctx, q, treeRoot, p, row, kind)
}

func (d *diffRunner) emitSubtreeRow(ctx context.Context, q *sqlcgen.Queries, treeRoot int64, p string, row sqlcgen.FstreeInode, kind DiffKind) error {
	if p != "/" {
		entry := DiffEntry{Path: p, Kind: kind}
		if kind == DiffAdded {
			entry.NewKind = Kind(row.Kind)
		} else {
			entry.OldKind = Kind(row.Kind)
		}
		d.entries = append(d.entries, entry)
	}
	if Kind(row.Kind) == KindDir {
		return d.emitDirChildren(ctx, q, treeRoot, p, row, kind)
	}
	return nil
}

func (d *diffRunner) emitDirChildren(ctx context.Context, q *sqlcgen.Queries, treeRoot int64, dirPath string, dirRow sqlcgen.FstreeInode, kind DiffKind) error {
	dirRoot := nullableInt64(dirRow.DirRootID)
	if dirRoot <= 0 {
		return nil
	}
	return d.emitDirNodeSubtree(ctx, q, treeRoot, dirPath, dirRoot, kind)
}

func (d *diffRunner) emitDirNodeSubtree(ctx context.Context, q *sqlcgen.Queries, treeRoot int64, dirPath string, nodeID int64, kind DiffKind) error {
	entries, err := collectDirNodeEntries(ctx, q, nodeID)
	if err != nil {
		return err
	}
	for name, rawIno := range entries {
		if err := d.emitSubtree(ctx, q, treeRoot, joinDiffPath(dirPath, name), Ino(rawIno), kind); err != nil {
			return err
		}
	}
	return nil
}

func collectDirNodeEntries(ctx context.Context, q *sqlcgen.Queries, nodeID int64) (map[string]uint64, error) {
	rawLeaves, err := q.CollectDirLeafEntries(ctx, nodeID)
	if err != nil {
		return nil, err
	}
	merged := make(map[string]uint64)
	for _, raw := range rawLeaves {
		m, err := unmarshalDirEntries(raw)
		if err != nil {
			return nil, err
		}
		maps.Copy(merged, m)
	}
	return merged, nil
}

func dirSemanticAttrsEqual(a, b sqlcgen.FstreeInode) (bool, error) {
	if a.Mode != b.Mode || a.Uid != b.Uid || a.Gid != b.Gid {
		return false, nil
	}
	return xattrsEqual(a.Xattrs, b.Xattrs)
}

func nonDirMetaEqual(a, b sqlcgen.FstreeInode) (bool, error) {
	if a.Kind != b.Kind ||
		a.Mode != b.Mode ||
		a.Uid != b.Uid ||
		a.Gid != b.Gid ||
		a.Rdev != b.Rdev ||
		a.SymlinkTarget != b.SymlinkTarget ||
		a.Size != b.Size {
		return false, nil
	}
	return xattrsEqual(a.Xattrs, b.Xattrs)
}

func nonDirDefinitelyEqual(a, b sqlcgen.FstreeInode) (bool, error) {
	metaEqual, err := nonDirMetaEqual(a, b)
	if err != nil || !metaEqual {
		return false, err
	}
	if Kind(a.Kind) == KindRegular && a.Size > 0 {
		if bytes.Equal(a.Extents, b.Extents) {
			return true, nil
		}
		extA, err := unmarshalExtents(a.Extents)
		if err != nil {
			return false, err
		}
		extB, err := unmarshalExtents(b.Extents)
		if err != nil {
			return false, err
		}
		return slices.Equal(extA, extB), nil
	}
	return true, nil
}

func xattrsEqual(rawA, rawB []byte) (bool, error) {
	if bytes.Equal(rawA, rawB) {
		return true, nil
	}
	mapA, err := unmarshalXattrs(rawA)
	if err != nil {
		return false, err
	}
	mapB, err := unmarshalXattrs(rawB)
	if err != nil {
		return false, err
	}
	return maps.Equal(mapA, mapB), nil
}

func (s *Store) compareFileExtentsContent(ctx context.Context, task contentCompareTask, bufA, bufB []byte) (bool, error) {
	for off := int64(0); off < task.size; {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		chunk := int(min(int64(len(bufA)), task.size-off))
		nA, err := readAtExtents(ctx, s.objects, task.extA, task.size, bufA[:chunk], off)
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		if nA != chunk {
			return false, fmt.Errorf("%w: short read on base file %q at offset %d (want %d, got %d)", ErrIntegrityMismatch, task.path, off, chunk, nA)
		}
		nB, err := readAtExtents(ctx, s.objects, task.extB, task.size, bufB[:chunk], off)
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		if nB != chunk {
			return false, fmt.Errorf("%w: short read on target file %q at offset %d (want %d, got %d)", ErrIntegrityMismatch, task.path, off, chunk, nB)
		}
		if !bytes.Equal(bufA[:chunk], bufB[:chunk]) {
			return false, nil
		}
		off += int64(chunk)
	}
	return true, nil
}
