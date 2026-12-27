package diff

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
	"github.com/starsrc/bowl/internal/layer/core"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

const diffChunkSize = 64 << 10

type Store struct {
	base *core.Base
}

func New(base *core.Base) *Store {
	return &Store{base: base}
}

type contentCompareTask struct {
	path string
	size int64
	extA []core.FileExtent
	extB []core.FileExtent
}

type diffIndex struct {
	dirtyDirs          map[core.Ino]bool
	dirtyChildDirs     map[core.Ino]map[core.Ino]struct{}
	tracedBaseDirs     map[core.Ino]bool
	tracedTargetDirs   map[core.Ino]bool
	modifiedNonDirInos map[core.Ino]struct{}
	remainingBaseLinks map[core.Ino]int32
	remainingBaseTotal int64
}

func (idx *diffIndex) hasAnyChange() bool {
	if idx == nil {
		return false
	}
	return len(idx.dirtyDirs) > 0 || len(idx.modifiedNonDirInos) > 0
}

func (idx *diffIndex) isDirtyDir(ino core.Ino) bool {
	return idx != nil && idx.dirtyDirs[ino]
}

func (idx *diffIndex) isModifiedNonDir(ino core.Ino) bool {
	if idx == nil {
		return false
	}
	_, ok := idx.modifiedNonDirInos[ino]
	return ok
}

func (idx *diffIndex) hasRemainingBaseLinks() bool {
	return idx != nil && idx.remainingBaseTotal > 0
}

func (idx *diffIndex) needsScanUnchangedDir(dirInoA, dirInoB core.Ino) bool {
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

func (idx *diffIndex) markBaseSeen(ino core.Ino) {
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
	traced map[core.Ino]bool,
	dirRow sqlcgen.LayerInode,
) error {
	cur := dirRow
	for {
		curIno := core.Ino(cur.Ino)
		idx.dirtyDirs[curIno] = true
		if traced[curIno] {
			return nil
		}
		traced[curIno] = true

		if curIno == core.RootIno || cur.ParentIno <= 0 || core.Ino(cur.ParentIno) == curIno {
			return nil
		}
		parentIno := core.Ino(cur.ParentIno)
		children := idx.dirtyChildDirs[parentIno]
		if children == nil {
			children = make(map[core.Ino]struct{})
			idx.dirtyChildDirs[parentIno] = children
		}
		children[curIno] = struct{}{}

		parentRow, err := core.LookupInodeRead(ctx, q, treeRoot, parentIno)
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
	entries        []core.DiffEntry
	contentChecks  []contentCompareTask
}

func (s *Store) Diff(ctx context.Context, baseID, targetID core.LayerID, subpath string) ([]core.DiffEntry, error) {
	if ctx == nil {
		return nil, core.ErrNilContext
	}
	if err := core.ValidateLayerID(baseID); err != nil {
		return nil, err
	}
	if err := core.ValidateLayerID(targetID); err != nil {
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
		entries: []core.DiffEntry{},
	}

	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		baseLayer, err := q.GetLayer(ctx, string(baseID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		if baseID == targetID {
			return nil
		}
		targetLayer, err := q.GetLayer(ctx, string(targetID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		if baseLayer.InodeTreeRoot == targetLayer.InodeTreeRoot {
			return nil
		}

		runner.baseTreeRoot = baseLayer.InodeTreeRoot
		runner.targetTreeRoot = targetLayer.InodeTreeRoot

		if cleanSubpath == "/" {
			idx, err := buildDiffIndex(ctx, q, baseLayer.InodeTreeRoot, targetLayer.InodeTreeRoot)
			if err != nil {
				return err
			}
			if !idx.hasAnyChange() {
				return nil
			}
			runner.idx = idx

			rootA, err := core.LookupInodeRead(ctx, q, baseLayer.InodeTreeRoot, core.RootIno)
			if err != nil {
				return err
			}
			rootB, err := core.LookupInodeRead(ctx, q, targetLayer.InodeTreeRoot, core.RootIno)
			if err != nil {
				return err
			}
			return runner.compareInodes(ctx, q, "/", rootA, rootB)
		}

		inodeA, foundA, err := lookupPathForDiff(ctx, q, baseLayer.InodeTreeRoot, cleanSubpath)
		if err != nil {
			return err
		}
		inodeB, foundB, err := lookupPathForDiff(ctx, q, targetLayer.InodeTreeRoot, cleanSubpath)
		if err != nil {
			return err
		}
		if !foundA && !foundB {
			return nil
		}
		if !foundA {
			return runner.emitSubtreeRow(ctx, q, targetLayer.InodeTreeRoot, cleanSubpath, inodeB, core.DiffAdded)
		}
		if !foundB {
			return runner.emitSubtreeRow(ctx, q, baseLayer.InodeTreeRoot, cleanSubpath, inodeA, core.DiffDeleted)
		}

		if core.Kind(inodeA.Kind) == core.KindDir && core.Kind(inodeB.Kind) == core.KindDir {
			idx, err := buildDiffIndex(ctx, q, baseLayer.InodeTreeRoot, targetLayer.InodeTreeRoot)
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
				runner.entries = append(runner.entries, core.DiffEntry{
					Path:    chk.path,
					Kind:    core.DiffModified,
					OldKind: core.KindRegular,
					NewKind: core.KindRegular,
				})
			}
		}
	}

	slices.SortFunc(runner.entries, func(a, b core.DiffEntry) int {
		return cmp.Compare(a.Path, b.Path)
	})
	return runner.entries, nil
}

func cleanDiffSubpath(subpath string) (string, error) {
	if !utf8.ValidString(subpath) {
		return "", fmt.Errorf("%w: subpath is not valid UTF-8", core.ErrInvalidInput)
	}
	if strings.IndexByte(subpath, 0) >= 0 {
		return "", fmt.Errorf("%w: subpath must not contain NUL byte", core.ErrInvalidInput)
	}
	if subpath == "" || subpath == "/" {
		return "/", nil
	}
	cleaned := path.Clean("/" + subpath)
	if cleaned == "/" {
		return "/", nil
	}
	for comp := range strings.SplitSeq(cleaned[1:], "/") {
		if len(comp) > core.MaxEntryNameLength {
			return "", fmt.Errorf("%w: path component length %d exceeds max %d", core.ErrInvalidInput, len(comp), core.MaxEntryNameLength)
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

func lookupPathForDiff(ctx context.Context, q *sqlcgen.Queries, treeRoot int64, cleanPath string) (sqlcgen.LayerInode, bool, error) {
	cur, err := core.LookupInodeRead(ctx, q, treeRoot, core.RootIno)
	if err != nil {
		return sqlcgen.LayerInode{}, false, err
	}
	if cleanPath == "/" {
		return cur, true, nil
	}
	for comp := range strings.SplitSeq(cleanPath[1:], "/") {
		if core.Kind(cur.Kind) != core.KindDir {
			return sqlcgen.LayerInode{}, false, nil
		}
		childIno, ok, err := core.DirLookup(ctx, q, core.NullableInt64(cur.DirRootID), comp)
		if err != nil {
			return sqlcgen.LayerInode{}, false, err
		}
		if !ok {
			return sqlcgen.LayerInode{}, false, nil
		}
		cur, err = core.LookupInodeRead(ctx, q, treeRoot, childIno)
		if err != nil {
			return sqlcgen.LayerInode{}, false, err
		}
	}
	return cur, true, nil
}

func buildDiffIndex(ctx context.Context, q *sqlcgen.Queries, baseTreeRoot, targetTreeRoot int64) (*diffIndex, error) {
	changes, err := core.CollectInodeChanges(ctx, q, baseTreeRoot, targetTreeRoot)
	if err != nil {
		return nil, err
	}

	idx := &diffIndex{
		dirtyDirs:          make(map[core.Ino]bool),
		dirtyChildDirs:     make(map[core.Ino]map[core.Ino]struct{}),
		tracedBaseDirs:     make(map[core.Ino]bool),
		tracedTargetDirs:   make(map[core.Ino]bool),
		modifiedNonDirInos: make(map[core.Ino]struct{}),
		remainingBaseLinks: make(map[core.Ino]int32),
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
			if core.Kind(oldRow.Kind) == core.KindDir {
				if err := idx.markDirAndAncestors(ctx, q, baseTreeRoot, idx.tracedBaseDirs, oldRow); err != nil {
					return nil, err
				}
			}

		case ch.OldID == 0 && ch.NewID > 0:
			newRow, err := q.GetInode(ctx, ch.NewID)
			if err != nil {
				return nil, err
			}
			if core.Kind(newRow.Kind) == core.KindDir {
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
			oldIsDir := core.Kind(oldRow.Kind) == core.KindDir
			newIsDir := core.Kind(newRow.Kind) == core.KindDir
			if oldIsDir || newIsDir {
				dirChanged := oldIsDir != newIsDir ||
					core.NullableInt64(oldRow.DirRootID) != core.NullableInt64(newRow.DirRootID) ||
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

func (d *diffRunner) compareInodes(ctx context.Context, q *sqlcgen.Queries, p string, a, b sqlcgen.LayerInode) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	kindA := core.Kind(a.Kind)
	kindB := core.Kind(b.Kind)

	if kindA == core.KindDir && kindB == core.KindDir {
		return d.compareDirs(ctx, q, p, a, b)
	}

	if kindA != kindB {
		if p != "/" {
			d.entries = append(d.entries, core.DiffEntry{
				Path:    p,
				Kind:    core.DiffModified,
				OldKind: kindA,
				NewKind: kindB,
			})
		}
		if kindA == core.KindDir {
			return d.emitDirChildren(ctx, q, d.baseTreeRoot, p, a, core.DiffDeleted)
		}
		if kindB == core.KindDir {
			return d.emitDirChildren(ctx, q, d.targetTreeRoot, p, b, core.DiffAdded)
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
		d.entries = append(d.entries, core.DiffEntry{
			Path:    p,
			Kind:    core.DiffModified,
			OldKind: kindA,
			NewKind: kindB,
		})
		return nil
	}

	if kindA == core.KindRegular && a.Size > 0 {
		if bytes.Equal(a.Extents, b.Extents) {
			return nil
		}
		extA, err := core.UnmarshalExtents(a.Extents)
		if err != nil {
			return err
		}
		extB, err := core.UnmarshalExtents(b.Extents)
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

func (d *diffRunner) compareDirs(ctx context.Context, q *sqlcgen.Queries, p string, dirA, dirB sqlcgen.LayerInode) error {
	if dirA.ID != dirB.ID && p != "/" {
		sameAttrs, err := dirSemanticAttrsEqual(dirA, dirB)
		if err != nil {
			return err
		}
		if !sameAttrs {
			d.entries = append(d.entries, core.DiffEntry{
				Path:    p,
				Kind:    core.DiffModified,
				OldKind: core.KindDir,
				NewKind: core.KindDir,
			})
		}
	}

	rootA := core.NullableInt64(dirA.DirRootID)
	rootB := core.NullableInt64(dirB.DirRootID)
	if rootA == rootB {
		if rootA <= 0 {
			return nil
		}
		if !d.idx.needsScanUnchangedDir(core.Ino(dirA.Ino), core.Ino(dirB.Ino)) {
			return nil
		}
		return d.scanUnchangedDirNode(ctx, q, p, rootA)
	}

	return d.diffDirNodes(ctx, q, p, core.Ino(dirA.Ino), core.Ino(dirB.Ino), rootA, rootB)
}

func (d *diffRunner) diffDirNodes(
	ctx context.Context,
	q *sqlcgen.Queries,
	dirPath string,
	dirInoA, dirInoB core.Ino,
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
		return d.emitDirNodeSubtree(ctx, q, d.targetTreeRoot, dirPath, nodeIDB, core.DiffAdded)
	}
	if nodeIDB <= 0 {
		return d.emitDirNodeSubtree(ctx, q, d.baseTreeRoot, dirPath, nodeIDA, core.DiffDeleted)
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
		if len(nodeA.Children) != core.DirTreeFanout {
			return fmt.Errorf("%w: dir_node %d has %d children", core.ErrIntegrityMismatch, nodeA.ID, len(nodeA.Children))
		}
		if len(nodeB.Children) != core.DirTreeFanout {
			return fmt.Errorf("%w: dir_node %d has %d children", core.ErrIntegrityMismatch, nodeB.ID, len(nodeB.Children))
		}

		var unchanged []int64
		for slot := range core.DirTreeFanout {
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
		entriesA, err = core.UnmarshalDirEntries(nodeA.Entries)
	} else {
		entriesA, err = collectDirNodeEntries(ctx, q, nodeA.ID)
	}
	if err != nil {
		return err
	}

	var entriesB map[string]uint64
	if nodeB.Level == 0 {
		entriesB, err = core.UnmarshalDirEntries(nodeB.Entries)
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
		childIno := core.Ino(rawIno)
		d.idx.markBaseSeen(childIno)
		childPath := joinDiffPath(dirPath, name)

		if d.idx.isDirtyDir(childIno) || d.idx.isModifiedNonDir(childIno) {
			rowA, err := core.LookupInodeRead(ctx, q, d.baseTreeRoot, childIno)
			if err != nil {
				return err
			}
			rowB, err := core.LookupInodeRead(ctx, q, d.targetTreeRoot, childIno)
			if err != nil {
				return err
			}
			if err := d.compareInodes(ctx, q, childPath, rowA, rowB); err != nil {
				return err
			}
			continue
		}

		if d.idx.hasRemainingBaseLinks() {
			rowA, err := core.LookupInodeRead(ctx, q, d.baseTreeRoot, childIno)
			if err != nil {
				return err
			}
			if core.Kind(rowA.Kind) == core.KindDir {
				childDirRoot := core.NullableInt64(rowA.DirRootID)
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
		inoA := core.Ino(rawInoA)
		childPath := joinDiffPath(dirPath, name)
		rawInoB, inB := entriesB[name]
		if !inB {
			if err := d.emitSubtree(ctx, q, d.baseTreeRoot, childPath, inoA, core.DiffDeleted); err != nil {
				return err
			}
			continue
		}

		d.idx.markBaseSeen(inoA)
		inoB := core.Ino(rawInoB)
		if inoA == inoB && !d.idx.isDirtyDir(inoA) && !d.idx.isModifiedNonDir(inoA) && !d.idx.hasRemainingBaseLinks() {
			continue
		}

		idA, err := core.LookupInodeIDRead(ctx, q, d.baseTreeRoot, inoA)
		if err != nil {
			return err
		}
		idB, err := core.LookupInodeIDRead(ctx, q, d.targetTreeRoot, inoB)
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
			if core.Kind(row.Kind) == core.KindDir {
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
		if err := d.emitSubtree(ctx, q, d.targetTreeRoot, joinDiffPath(dirPath, name), core.Ino(rawInoB), core.DiffAdded); err != nil {
			return err
		}
	}
	return nil
}

func (d *diffRunner) emitSubtree(ctx context.Context, q *sqlcgen.Queries, treeRoot int64, p string, ino core.Ino, kind core.DiffKind) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if kind == core.DiffDeleted {
		d.idx.markBaseSeen(ino)
	}
	row, err := core.LookupInodeRead(ctx, q, treeRoot, ino)
	if err != nil {
		return err
	}
	return d.emitSubtreeRow(ctx, q, treeRoot, p, row, kind)
}

func (d *diffRunner) emitSubtreeRow(ctx context.Context, q *sqlcgen.Queries, treeRoot int64, p string, row sqlcgen.LayerInode, kind core.DiffKind) error {
	if p != "/" {
		entry := core.DiffEntry{Path: p, Kind: kind}
		if kind == core.DiffAdded {
			entry.NewKind = core.Kind(row.Kind)
		} else {
			entry.OldKind = core.Kind(row.Kind)
		}
		d.entries = append(d.entries, entry)
	}
	if core.Kind(row.Kind) == core.KindDir {
		return d.emitDirChildren(ctx, q, treeRoot, p, row, kind)
	}
	return nil
}

func (d *diffRunner) emitDirChildren(ctx context.Context, q *sqlcgen.Queries, treeRoot int64, dirPath string, dirRow sqlcgen.LayerInode, kind core.DiffKind) error {
	dirRoot := core.NullableInt64(dirRow.DirRootID)
	if dirRoot <= 0 {
		return nil
	}
	return d.emitDirNodeSubtree(ctx, q, treeRoot, dirPath, dirRoot, kind)
}

func (d *diffRunner) emitDirNodeSubtree(ctx context.Context, q *sqlcgen.Queries, treeRoot int64, dirPath string, nodeID int64, kind core.DiffKind) error {
	entries, err := collectDirNodeEntries(ctx, q, nodeID)
	if err != nil {
		return err
	}
	for name, rawIno := range entries {
		if err := d.emitSubtree(ctx, q, treeRoot, joinDiffPath(dirPath, name), core.Ino(rawIno), kind); err != nil {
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
		m, err := core.UnmarshalDirEntries(raw)
		if err != nil {
			return nil, err
		}
		maps.Copy(merged, m)
	}
	return merged, nil
}

func dirSemanticAttrsEqual(a, b sqlcgen.LayerInode) (bool, error) {
	if a.Mode != b.Mode || a.Uid != b.Uid || a.Gid != b.Gid {
		return false, nil
	}
	return xattrsEqual(a.Xattrs, b.Xattrs)
}

func nonDirMetaEqual(a, b sqlcgen.LayerInode) (bool, error) {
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

func nonDirDefinitelyEqual(a, b sqlcgen.LayerInode) (bool, error) {
	metaEqual, err := nonDirMetaEqual(a, b)
	if err != nil || !metaEqual {
		return false, err
	}
	if core.Kind(a.Kind) == core.KindRegular && a.Size > 0 {
		if bytes.Equal(a.Extents, b.Extents) {
			return true, nil
		}
		extA, err := core.UnmarshalExtents(a.Extents)
		if err != nil {
			return false, err
		}
		extB, err := core.UnmarshalExtents(b.Extents)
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
	mapA, err := core.UnmarshalXattrs(rawA)
	if err != nil {
		return false, err
	}
	mapB, err := core.UnmarshalXattrs(rawB)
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
		nA, err := core.ReadAtExtents(ctx, s.base.Objects, task.extA, task.size, bufA[:chunk], off)
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		if nA != chunk {
			return false, fmt.Errorf("%w: short read on base file %q at offset %d (want %d, got %d)", core.ErrIntegrityMismatch, task.path, off, chunk, nA)
		}
		nB, err := core.ReadAtExtents(ctx, s.base.Objects, task.extB, task.size, bufB[:chunk], off)
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		if nB != chunk {
			return false, fmt.Errorf("%w: short read on target file %q at offset %d (want %d, got %d)", core.ErrIntegrityMismatch, task.path, off, chunk, nB)
		}
		if !bytes.Equal(bufA[:chunk], bufB[:chunk]) {
			return false, nil
		}
		off += int64(chunk)
	}
	return true, nil
}
