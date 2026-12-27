package layer

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

const (
	inodeTreeFanout   = 64
	inodeTreeMaxLevel = 10
)

func inodeTreeFits(ino Ino, level int16) bool {
	if level >= inodeTreeMaxLevel {
		return true
	}
	return (uint64(ino) >> (uint(level+1) * 6)) == 0
}

func inodeTreeSlot(ino Ino, level int16) int {
	return int((uint64(ino) >> (uint(level) * 6)) & 63)
}

type preparedInodePaths struct {
	rootChanged      bool
	leaves           map[Ino]*sqlcgen.LayerInodeTreeNode
	pendingInodeIncs map[int64]int64
}

func (p *preparedInodePaths) RootChanged() bool {
	if p == nil {
		return false
	}
	return p.rootChanged
}

func (p *preparedInodePaths) InodeID(ino Ino) int64 {
	if p == nil {
		return 0
	}
	leaf := p.leaves[ino]
	if leaf == nil {
		return 0
	}
	return leaf.Children[inodeTreeSlot(ino, 0)]
}

func (p *preparedInodePaths) SetInodeID(ctx context.Context, q *sqlcgen.Queries, ino Ino, inodeID int64) error {
	if p == nil {
		return fmt.Errorf("%w: missing prepared leaf for ino %d", ErrIntegrityMismatch, ino)
	}
	leaf := p.leaves[ino]
	if leaf == nil {
		return fmt.Errorf("%w: missing prepared leaf for ino %d", ErrIntegrityMismatch, ino)
	}
	slot := inodeTreeSlot(ino, 0)
	if leaf.Children[slot] == inodeID {
		return nil
	}
	leaf.Children[slot] = inodeID
	return q.UpdateInodeTreeNodeChildren(ctx, sqlcgen.UpdateInodeTreeNodeChildrenParams{
		ID:       leaf.ID,
		Children: leaf.Children,
	})
}

func (p *preparedInodePaths) stageInodeID(ino Ino, inodeID int64, dirty map[int64]*sqlcgen.LayerInodeTreeNode) error {
	if p == nil {
		return fmt.Errorf("%w: missing prepared leaf for ino %d", ErrIntegrityMismatch, ino)
	}
	leaf := p.leaves[ino]
	if leaf == nil {
		return fmt.Errorf("%w: missing prepared leaf for ino %d", ErrIntegrityMismatch, ino)
	}
	slot := inodeTreeSlot(ino, 0)
	if leaf.Children[slot] == inodeID {
		return nil
	}
	leaf.Children[slot] = inodeID
	dirty[leaf.ID] = leaf
	return nil
}

func flushDirtyInodeTreeLeaves(ctx context.Context, q *sqlcgen.Queries, dirty map[int64]*sqlcgen.LayerInodeTreeNode) error {
	if len(dirty) == 0 {
		return nil
	}
	ids := make([]int64, 0, len(dirty))
	for id := range dirty {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		leaf := dirty[id]
		if err := q.UpdateInodeTreeNodeChildren(ctx, sqlcgen.UpdateInodeTreeNodeChildrenParams{
			ID:       leaf.ID,
			Children: leaf.Children,
		}); err != nil {
			return err
		}
	}
	return nil
}

func ensureInodeTreePaths(
	ctx context.Context,
	q *sqlcgen.Queries,
	layerRow *sqlcgen.LayerLayer,
	inos []Ino,
) (*preparedInodePaths, error) {
	if len(inos) == 0 {
		return &preparedInodePaths{
			leaves:           map[Ino]*sqlcgen.LayerInodeTreeNode{},
			pendingInodeIncs: map[int64]int64{},
		}, nil
	}

	uniqInos := slices.Clone(inos)
	slices.Sort(uniqInos)
	uniqInos = slices.Compact(uniqInos)
	maxIno := uniqInos[len(uniqInos)-1]

	rootMeta, err := q.GetInodeTreeNode(ctx, layerRow.InodeTreeRoot)
	if err != nil {
		return nil, err
	}

	curRootID := rootMeta.ID
	curLevel := rootMeta.Level
	rootChanged := false

	for !inodeTreeFits(maxIno, curLevel) {
		if curLevel >= inodeTreeMaxLevel {
			return nil, fmt.Errorf("%w: inode number %d exceeds tree capacity", ErrInvalidInput, maxIno)
		}
		children := make([]int64, inodeTreeFanout)
		children[0] = curRootID
		newRoot, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
			RefCount: 1,
			Level:    curLevel + 1,
			Children: children,
		})
		if err != nil {
			return nil, err
		}
		curRootID = newRoot.ID
		curLevel = newRoot.Level
		rootChanged = true
	}

	curNodeID := make(map[Ino]int64, len(uniqInos))
	parentNode := make(map[Ino]*sqlcgen.LayerInodeTreeNode, len(uniqInos))
	parentSlot := make(map[Ino]int, len(uniqInos))
	for _, ino := range uniqInos {
		curNodeID[ino] = curRootID
	}

	pendingInc := make(map[int64]int64)
	leaves := make(map[Ino]*sqlcgen.LayerInodeTreeNode, len(uniqInos))
	var pendingInodeIncs map[int64]int64

	for level := curLevel; level >= 0; level-- {
		pathNodeSet := make(map[int64]struct{}, len(uniqInos))
		pathNodeIDs := make([]int64, 0, len(uniqInos))
		for _, ino := range uniqInos {
			nid := curNodeID[ino]
			if _, seen := pathNodeSet[nid]; !seen {
				pathNodeSet[nid] = struct{}{}
				pathNodeIDs = append(pathNodeIDs, nid)
			}
		}
		slices.Sort(pathNodeIDs)

		lockedNodes, err := lockInodeTreeNodesOrdered(ctx, q, pendingInc, pathNodeIDs)
		if err != nil {
			return nil, err
		}

		var decIDs []int64
		var decDeltas []int64
		nextPendingInc := make(map[int64]int64)
		exclusiveNodes := make(map[int64]*sqlcgen.LayerInodeTreeNode, len(pathNodeIDs))
		dirtyParents := make(map[int64]*sqlcgen.LayerInodeTreeNode)

		for _, pid := range pathNodeIDs {
			node := lockedNodes[pid]
			if node.RefCount > 1 {
				clone, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
					RefCount: 1,
					Level:    node.Level,
					Children: slices.Clone(node.Children),
				})
				if err != nil {
					return nil, err
				}
				decIDs = append(decIDs, node.ID)
				decDeltas = append(decDeltas, 1)
				for _, cid := range clone.Children {
					if cid > 0 {
						nextPendingInc[cid]++
					}
				}
				cloneCopy := clone
				exclusiveNodes[pid] = &cloneCopy

				if level == curLevel {
					curRootID = cloneCopy.ID
					rootChanged = true
				} else {
					for _, ino := range uniqInos {
						if curNodeID[ino] == pid {
							p := parentNode[ino]
							p.Children[parentSlot[ino]] = cloneCopy.ID
							dirtyParents[p.ID] = p
						}
					}
				}
			} else {
				nodeCopy := node
				exclusiveNodes[pid] = &nodeCopy
			}
		}

		if len(decIDs) > 0 {
			deleted, err := q.DecInodeTreeNodeRefs(ctx, sqlcgen.DecInodeTreeNodeRefsParams{
				Ids:    decIDs,
				Deltas: decDeltas,
			})
			if err != nil {
				return nil, err
			}
			if len(deleted) > 0 {
				return nil, fmt.Errorf("%w: unexpected deletion of shared inode_tree_node during CoW", ErrIntegrityMismatch)
			}
		}

		for _, p := range dirtyParents {
			if err := q.UpdateInodeTreeNodeChildren(ctx, sqlcgen.UpdateInodeTreeNodeChildrenParams{
				ID:       p.ID,
				Children: p.Children,
			}); err != nil {
				return nil, err
			}
		}

		if level > 0 {
			dirtyCur := make(map[int64]*sqlcgen.LayerInodeTreeNode)
			for _, ino := range uniqInos {
				exNode := exclusiveNodes[curNodeID[ino]]
				slot := inodeTreeSlot(ino, level)
				childID := exNode.Children[slot]
				if childID == 0 {
					newChild, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
						RefCount: 1,
						Level:    level - 1,
						Children: make([]int64, inodeTreeFanout),
					})
					if err != nil {
						return nil, err
					}
					exNode.Children[slot] = newChild.ID
					dirtyCur[exNode.ID] = exNode
					childID = newChild.ID
				}
				parentNode[ino] = exNode
				parentSlot[ino] = slot
				curNodeID[ino] = childID
			}
			for _, n := range dirtyCur {
				if err := q.UpdateInodeTreeNodeChildren(ctx, sqlcgen.UpdateInodeTreeNodeChildrenParams{
					ID:       n.ID,
					Children: n.Children,
				}); err != nil {
					return nil, err
				}
			}
			pendingInc = nextPendingInc
		} else {
			for _, ino := range uniqInos {
				leaves[ino] = exclusiveNodes[curNodeID[ino]]
			}
			pendingInodeIncs = nextPendingInc
		}
	}

	layerRow.InodeTreeRoot = curRootID
	return &preparedInodePaths{
		rootChanged:      rootChanged,
		leaves:           leaves,
		pendingInodeIncs: pendingInodeIncs,
	}, nil
}

func lockRowsOrdered[T any](
	pendingInc map[int64]int64,
	sortedTargetIDs []int64,
	incRefs func(ids, deltas []int64) error,
	lockRow func(id int64) (T, error),
) (map[int64]T, error) {
	incIDs, incDeltas := sortedInt64MapEntries(pendingInc)
	locked := make(map[int64]T, len(sortedTargetIDs))

	i, j := 0, 0
	for i < len(incIDs) || j < len(sortedTargetIDs) {
		batchStart := i
		if j < len(sortedTargetIDs) {
			for i < len(incIDs) && incIDs[i] < sortedTargetIDs[j] {
				i++
			}
		} else {
			i = len(incIDs)
		}
		if i > batchStart {
			if err := incRefs(incIDs[batchStart:i], incDeltas[batchStart:i]); err != nil {
				return nil, err
			}
		}

		if j < len(sortedTargetIDs) {
			tid := sortedTargetIDs[j]
			if i < len(incIDs) && incIDs[i] == tid {
				if err := incRefs([]int64{tid}, []int64{incDeltas[i]}); err != nil {
					return nil, err
				}
				i++
			}
			row, err := lockRow(tid)
			if err != nil {
				return nil, err
			}
			locked[tid] = row
			j++
		}
	}
	return locked, nil
}

func lockInodeTreeNodesOrdered(
	ctx context.Context,
	q *sqlcgen.Queries,
	pendingInc map[int64]int64,
	sortedPathIDs []int64,
) (map[int64]sqlcgen.LayerInodeTreeNode, error) {
	return lockRowsOrdered(
		pendingInc,
		sortedPathIDs,
		func(ids, deltas []int64) error {
			return q.IncInodeTreeNodeRefs(ctx, sqlcgen.IncInodeTreeNodeRefsParams{
				Ids:    ids,
				Deltas: deltas,
			})
		},
		func(id int64) (sqlcgen.LayerInodeTreeNode, error) {
			return q.GetInodeTreeNodeForUpdate(ctx, id)
		},
	)
}

func lockInodesOrdered(
	ctx context.Context,
	q *sqlcgen.Queries,
	prepared *preparedInodePaths,
	targetInodeIDs []int64,
) (map[int64]sqlcgen.LayerInode, error) {
	sortedTargets := make([]int64, 0, len(targetInodeIDs))
	for _, id := range targetInodeIDs {
		if id > 0 {
			sortedTargets = append(sortedTargets, id)
		}
	}
	slices.Sort(sortedTargets)
	sortedTargets = slices.Compact(sortedTargets)

	var pendingInodeIncs map[int64]int64
	if prepared != nil {
		pendingInodeIncs = prepared.pendingInodeIncs
	}

	return lockRowsOrdered(
		pendingInodeIncs,
		sortedTargets,
		func(ids, deltas []int64) error {
			return q.IncInodeRefs(ctx, sqlcgen.IncInodeRefsParams{
				Ids:    ids,
				Deltas: deltas,
			})
		},
		func(id int64) (sqlcgen.LayerInode, error) {
			return q.GetInodeForUpdate(ctx, id)
		},
	)
}

func cowInodeForMutation(
	ctx context.Context,
	q *sqlcgen.Queries,
	prepared *preparedInodePaths,
	row sqlcgen.LayerInode,
) (sqlcgen.LayerInode, bool, error) {
	if row.RefCount == 1 {
		return row, false, nil
	}

	clone, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
		RefCount:      1,
		Ino:           row.Ino,
		Kind:          row.Kind,
		Mode:          row.Mode,
		Uid:           row.Uid,
		Gid:           row.Gid,
		Nlink:         row.Nlink,
		Size:          row.Size,
		Rdev:          row.Rdev,
		AtimeNs:       row.AtimeNs,
		MtimeNs:       row.MtimeNs,
		CtimeNs:       row.CtimeNs,
		ParentIno:     row.ParentIno,
		EntryCount:    row.EntryCount,
		DirRootID:     pgtype.Int8{Valid: false},
		SymlinkTarget: row.SymlinkTarget,
		Xattrs:        slices.Clone(row.Xattrs),
		Extents:       slices.Clone(row.Extents),
		ObjectKeys:    slices.Clone(row.ObjectKeys),
	})
	if err != nil {
		return sqlcgen.LayerInode{}, false, err
	}
	clone.DirRootID = row.DirRootID
	if err := prepared.SetInodeID(ctx, q, Ino(row.Ino), clone.ID); err != nil {
		return sqlcgen.LayerInode{}, false, err
	}
	deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
		Ids:    []int64{row.ID},
		Deltas: []int64{1},
	})
	if err != nil {
		return sqlcgen.LayerInode{}, false, err
	}
	if len(deleted) > 0 {
		return sqlcgen.LayerInode{}, false, fmt.Errorf("%w: unexpected deletion of shared inode %d during CoW", ErrIntegrityMismatch, row.ID)
	}
	return clone, true, nil
}

func updateInodeRow(ctx context.Context, q *sqlcgen.Queries, row sqlcgen.LayerInode) error {
	objKeys := row.ObjectKeys
	if objKeys == nil {
		objKeys = []string{}
	}
	xattrs := row.Xattrs
	if len(xattrs) == 0 {
		xattrs = []byte("{}")
	}
	extents := row.Extents
	if len(extents) == 0 {
		extents = []byte("[]")
	}
	return q.UpdateInode(ctx, sqlcgen.UpdateInodeParams{
		ID:            row.ID,
		Mode:          row.Mode,
		Uid:           row.Uid,
		Gid:           row.Gid,
		Nlink:         row.Nlink,
		Size:          row.Size,
		Rdev:          row.Rdev,
		AtimeNs:       row.AtimeNs,
		MtimeNs:       row.MtimeNs,
		CtimeNs:       row.CtimeNs,
		ParentIno:     row.ParentIno,
		EntryCount:    row.EntryCount,
		DirRootID:     row.DirRootID,
		SymlinkTarget: row.SymlinkTarget,
		Xattrs:        xattrs,
		Extents:       extents,
		ObjectKeys:    objKeys,
	})
}

type inodeChange struct {
	OldID int64
	NewID int64
}

func collectInodeChanges(ctx context.Context, q *sqlcgen.Queries, rootIDA, rootIDB int64) (map[Ino]inodeChange, error) {
	out := make(map[Ino]inodeChange)
	if rootIDA == rootIDB {
		return out, nil
	}
	rootA, err := q.GetInodeTreeNode(ctx, rootIDA)
	if err != nil {
		return nil, err
	}
	rootB, err := q.GetInodeTreeNode(ctx, rootIDB)
	if err != nil {
		return nil, err
	}
	if err := diffInodeTreeNodes(ctx, q, rootA, rootB, 0, out); err != nil {
		return nil, err
	}
	return out, nil
}

func diffInodeTreeNodes(
	ctx context.Context,
	q *sqlcgen.Queries,
	nodeA sqlcgen.LayerInodeTreeNode,
	nodeB sqlcgen.LayerInodeTreeNode,
	prefix Ino,
	out map[Ino]inodeChange,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if nodeA.ID == nodeB.ID {
		return nil
	}
	if len(nodeA.Children) != inodeTreeFanout {
		return fmt.Errorf("%w: inode_tree_node %d has %d children", ErrIntegrityMismatch, nodeA.ID, len(nodeA.Children))
	}
	if len(nodeB.Children) != inodeTreeFanout {
		return fmt.Errorf("%w: inode_tree_node %d has %d children", ErrIntegrityMismatch, nodeB.ID, len(nodeB.Children))
	}

	if nodeA.Level > nodeB.Level {
		return descendHigherInodeTreeNode(ctx, q, nodeA, nodeB, prefix, true, out)
	}

	if nodeB.Level > nodeA.Level {
		return descendHigherInodeTreeNode(ctx, q, nodeB, nodeA, prefix, false, out)
	}

	if nodeA.Level == 0 {
		for slot := range inodeTreeFanout {
			idA := nodeA.Children[slot]
			idB := nodeB.Children[slot]
			if idA == idB {
				continue
			}
			out[prefix|Ino(slot)] = inodeChange{OldID: idA, NewID: idB}
		}
		return nil
	}

	shift := uint(nodeA.Level) * 6
	for slot := range inodeTreeFanout {
		cA := nodeA.Children[slot]
		cB := nodeB.Children[slot]
		if cA == cB {
			continue
		}
		childPrefix := prefix | (Ino(slot) << shift)
		switch {
		case cA == 0:
			if err := collectInodeSubtree(ctx, q, cB, childPrefix, false, out); err != nil {
				return err
			}
		case cB == 0:
			if err := collectInodeSubtree(ctx, q, cA, childPrefix, true, out); err != nil {
				return err
			}
		default:
			childA, err := q.GetInodeTreeNode(ctx, cA)
			if err != nil {
				return err
			}
			childB, err := q.GetInodeTreeNode(ctx, cB)
			if err != nil {
				return err
			}
			if err := diffInodeTreeNodes(ctx, q, childA, childB, childPrefix, out); err != nil {
				return err
			}
		}
	}
	return nil
}

func descendHigherInodeTreeNode(
	ctx context.Context,
	q *sqlcgen.Queries,
	higher sqlcgen.LayerInodeTreeNode,
	lower sqlcgen.LayerInodeTreeNode,
	prefix Ino,
	higherIsOld bool,
	out map[Ino]inodeChange,
) error {
	shift := uint(higher.Level) * 6
	for slot := 1; slot < inodeTreeFanout; slot++ {
		if child := higher.Children[slot]; child > 0 {
			if err := collectInodeSubtree(ctx, q, child, prefix|(Ino(slot)<<shift), higherIsOld, out); err != nil {
				return err
			}
		}
	}
	if higher.Children[0] == 0 {
		return collectInodeSubtreeLoaded(ctx, q, lower, prefix, !higherIsOld, out)
	}
	if higher.Children[0] == lower.ID {
		return nil
	}
	child0, err := q.GetInodeTreeNode(ctx, higher.Children[0])
	if err != nil {
		return err
	}
	if higherIsOld {
		return diffInodeTreeNodes(ctx, q, child0, lower, prefix, out)
	}
	return diffInodeTreeNodes(ctx, q, lower, child0, prefix, out)
}

func collectInodeSubtree(
	ctx context.Context,
	q *sqlcgen.Queries,
	nodeID int64,
	prefix Ino,
	isOld bool,
	out map[Ino]inodeChange,
) error {
	if nodeID <= 0 {
		return nil
	}
	node, err := q.GetInodeTreeNode(ctx, nodeID)
	if err != nil {
		return err
	}
	return collectInodeSubtreeLoaded(ctx, q, node, prefix, isOld, out)
}

func collectInodeSubtreeLoaded(
	ctx context.Context,
	q *sqlcgen.Queries,
	node sqlcgen.LayerInodeTreeNode,
	prefix Ino,
	isOld bool,
	out map[Ino]inodeChange,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(node.Children) != inodeTreeFanout {
		return fmt.Errorf("%w: inode_tree_node %d has %d children", ErrIntegrityMismatch, node.ID, len(node.Children))
	}
	if node.Level == 0 {
		for slot, inodeID := range node.Children {
			if inodeID == 0 {
				continue
			}
			ino := prefix | Ino(slot)
			if isOld {
				out[ino] = inodeChange{OldID: inodeID}
			} else {
				out[ino] = inodeChange{NewID: inodeID}
			}
		}
		return nil
	}
	shift := uint(node.Level) * 6
	for slot, childID := range node.Children {
		if childID == 0 {
			continue
		}
		if err := collectInodeSubtree(ctx, q, childID, prefix|(Ino(slot)<<shift), isOld, out); err != nil {
			return err
		}
	}
	return nil
}
