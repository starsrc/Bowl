package ext4blk

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func replayIncremental(
	ctx context.Context,
	upper UpperWriter,
	prevManifest *ext4meta.BaseManifest,
	snap *FrozenSnapshot,
	inc *IncrementalFS,
) (*ext4meta.BaseManifest, ReplayResult, error) {
	if err := checkReplayQuotaIncremental(upper, inc); err != nil {
		return nil, ReplayResult{}, err
	}

	r := &diffReplayer{
		upper:                upper,
		prevManifest:         prevManifest,
		prevByExt4:           inc.prevByExt4,
		curFS:                inc.asFileReaderFS(),
		inc:                  inc,
		snap:                 snap,
		ext4ToLayer:          make(map[uint32]fstree.Ino, len(inc.Updated)+len(inc.DirtyDirs)+1),
		reusedLayer:          make(map[fstree.Ino]uint32, len(inc.Updated)+len(inc.DirtyDirs)+1),
		desiredSlots:         make(map[fstree.Ino]map[string]fstree.Ino, len(inc.DirtyDirs)),
		affectedDesiredCount: make(map[uint32]int),
		createdInos:          make(map[fstree.Ino]bool),
		mutatedDirs:          make(map[fstree.Ino]bool),
		contentWritten:       make(map[fstree.Ino]bool),
	}
	if bw, ok := upper.(TreeBatchUpperWriter); ok {
		r.batchWriter = bw
	}

	if len(inc.DirtyDirs) == 0 && len(inc.Removed) == 0 {
		for ext4Ino := range inc.Updated {
			if pe := inc.prevByExt4[ext4Ino]; pe != nil {
				r.ext4ToLayer[ext4Ino] = pe.TreeIno
			}
		}
	} else {
		affectedPrevDirs := r.collectAffectedPrevDirs()
		r.tracker = newScopedUpperTracker(prevManifest, inc.prevByExt4, affectedPrevDirs)
		r.matchReusedInodesIncremental(affectedPrevDirs)
		r.buildDesiredSlotsIncremental()
		if err := r.stashUnplacedReusedIncremental(ctx); err != nil {
			return nil, ReplayResult{}, err
		}
		if err := r.removeStaleEntries(ctx); err != nil {
			return nil, ReplayResult{}, err
		}
		if err := r.reconcileTreeIncremental(ctx); err != nil {
			return nil, ReplayResult{}, err
		}
		if err := r.flushNamespaceBatch(ctx); err != nil {
			return nil, ReplayResult{}, err
		}
	}

	touchedInodes := sortedInodeMap(inc.Updated)
	if err := r.syncRegularFiles(ctx, touchedInodes); err != nil {
		return nil, ReplayResult{}, err
	}
	if err := r.syncMetadataIncremental(ctx, touchedInodes); err != nil {
		return nil, ReplayResult{}, err
	}
	return r.buildManifestIncremental(), ReplayResult{
		Changed:    r.mutated,
		TreeOps:    r.appliedTreeOps,
		DataWrites: r.dataWrites,
	}, nil
}

func (r *diffReplayer) collectAffectedPrevDirs() map[uint32]struct{} {
	affected := make(map[uint32]struct{}, len(r.inc.DirtyDirs)+len(r.inc.Removed))
	for d := range r.inc.DirtyDirs {
		if pe := r.prevByExt4[d]; pe != nil && pe.Attr.Kind == fstree.KindDir {
			affected[d] = struct{}{}
		}
	}
	for u := range r.inc.Removed {
		if pe := r.prevByExt4[u]; pe != nil && pe.Attr.Kind == fstree.KindDir {
			affected[u] = struct{}{}
		}
	}
	for ino, cur := range r.inc.Updated {
		if cur.Kind != fstree.KindDir {
			if pe := r.prevByExt4[ino]; pe != nil && pe.Attr.Kind == fstree.KindDir {
				affected[ino] = struct{}{}
			}
		}
	}
	return affected
}

func (r *diffReplayer) matchReusedInodesIncremental(affectedPrevDirs map[uint32]struct{}) {
	r.ext4ToLayer[ext4meta.RootIno] = fstree.RootIno
	r.reusedLayer[fstree.RootIno] = ext4meta.RootIno

	candidates := make(map[uint32]struct{}, len(r.inc.Updated)+len(affectedPrevDirs)*2)
	addCand := func(ext4Ino uint32) {
		if ext4Ino == ext4meta.RootIno {
			return
		}
		if _, removed := r.inc.Removed[ext4Ino]; removed {
			return
		}
		candidates[ext4Ino] = struct{}{}
	}

	for d := range affectedPrevDirs {
		addCand(d)
		if pe := r.prevByExt4[d]; pe != nil {
			for _, de := range pe.Entries {
				if childExt4, ok := r.inc.prevLayerToExt4[de.Ino]; ok {
					addCand(childExt4)
				}
			}
		}
	}
	for d := range r.inc.DirtyDirs {
		addCand(d)
		if curDir := r.inc.Updated[d]; curDir != nil {
			for _, de := range curDir.Entries {
				addCand(de.Ext4Ino)
			}
		}
	}
	for ino := range r.inc.Updated {
		addCand(ino)
	}

	for ext4Ino := range candidates {
		prev := r.prevByExt4[ext4Ino]
		if prev == nil {
			continue
		}
		curKind := prev.Attr.Kind
		curSym := prev.SymlinkTarget
		if cur, ok := r.inc.Updated[ext4Ino]; ok {
			curKind = cur.Kind
			curSym = cur.SymlinkTarget
		}
		if prev.Attr.Kind != curKind {
			continue
		}
		if curKind == fstree.KindSymlink && prev.SymlinkTarget != curSym {
			continue
		}
		r.ext4ToLayer[ext4Ino] = prev.TreeIno
		r.reusedLayer[prev.TreeIno] = ext4Ino
	}
}

func (r *diffReplayer) buildDesiredSlotsIncremental() {
	for d := range r.inc.DirtyDirs {
		curDir := r.inc.Updated[d]
		if curDir == nil || curDir.Kind != fstree.KindDir {
			continue
		}
		parentLayer, hasParentLayer := r.ext4ToLayer[d]
		var slotMap map[string]fstree.Ino
		if hasParentLayer {
			slotMap = make(map[string]fstree.Ino, len(curDir.Entries))
		}
		for _, de := range curDir.Entries {
			r.affectedDesiredCount[de.Ext4Ino]++
			if hasParentLayer {
				if childLayer, ok := r.ext4ToLayer[de.Ext4Ino]; ok {
					slotMap[de.Name] = childLayer
				}
			}
		}
		if hasParentLayer {
			r.desiredSlots[parentLayer] = slotMap
		}
	}
}

func (r *diffReplayer) stashUnplacedReusedIncremental(ctx context.Context) error {
	reusedTreeInos := make([]fstree.Ino, 0, len(r.reusedLayer))
	for layerIno := range r.reusedLayer {
		if layerIno != fstree.RootIno {
			reusedTreeInos = append(reusedTreeInos, layerIno)
		}
	}
	slices.Sort(reusedTreeInos)

	for _, layerIno := range reusedTreeInos {
		links := r.tracker.inoLinks[layerIno]
		if len(links) == 0 {
			continue
		}
		ext4Ino := r.reusedLayer[layerIno]
		if r.inc.refCount[ext4Ino] > r.affectedDesiredCount[ext4Ino] {
			continue
		}
		hasDesired := false
		for _, lk := range links {
			if r.isDesiredSlot(lk.parent, lk.name, layerIno) {
				hasDesired = true
				break
			}
		}
		if hasDesired {
			continue
		}
		src := links[0]
		tmpName := r.tracker.allocTempName(layerIno)
		if err := r.renameOp(ctx, src.parent, src.name, fstree.RootIno, tmpName); err != nil {
			return fmt.Errorf("stash inode %d (%q): %w", layerIno, src.name, err)
		}
		r.tracker.recordStash(src, layerIno, tmpName)
		r.mutatedDirs[src.parent] = true
		r.mutatedDirs[fstree.RootIno] = true
	}
	return nil
}

func (r *diffReplayer) reconcileTreeIncremental(ctx context.Context) error {
	visitedDirs := make(map[uint32]bool, len(r.inc.DirtyDirs))
	seed := make([]uint32, 0, len(r.inc.DirtyDirs))
	for d := range r.inc.DirtyDirs {
		if _, exists := r.ext4ToLayer[d]; exists {
			seed = append(seed, d)
		}
	}
	slices.Sort(seed)

	queue := make([]*ParsedInode, 0, len(r.inc.DirtyDirs))
	for _, d := range seed {
		visitedDirs[d] = true
		queue = append(queue, r.inc.Updated[d])
	}

	for len(queue) > 0 {
		curDir := queue[0]
		queue = queue[1:]
		parentLayer := r.ext4ToLayer[curDir.Ext4Ino]

		for _, de := range curDir.Entries {
			child := r.inc.Updated[de.Ext4Ino]
			if child == nil {
				pe := r.prevByExt4[de.Ext4Ino]
				if pe == nil {
					return fmt.Errorf("%w: missing parsed inode %d", ErrInvalidFormat, de.Ext4Ino)
				}
				child = parsedInodeFromManifest(pe, r.inc.prevLayerToExt4)
			}
			if err := r.placeDirEntry(ctx, parentLayer, de.Name, child); err != nil {
				return err
			}
			if child.Kind == fstree.KindDir {
				if _, isDirty := r.inc.DirtyDirs[child.Ext4Ino]; isDirty && !visitedDirs[child.Ext4Ino] {
					visitedDirs[child.Ext4Ino] = true
					queue = append(queue, r.inc.Updated[child.Ext4Ino])
				}
			}
		}
	}
	return nil
}

func sortedInodeMap(m map[uint32]*ParsedInode) []*ParsedInode {
	out := make([]*ParsedInode, 0, len(m))
	for _, ino := range m {
		out = append(out, ino)
	}
	slices.SortFunc(out, func(a, b *ParsedInode) int {
		return cmp.Compare(a.Ext4Ino, b.Ext4Ino)
	})
	return out
}

func (r *diffReplayer) syncMetadataIncremental(ctx context.Context, touchedInodes []*ParsedInode) error {
	metaTargets := slices.Clone(touchedInodes)
	seen := make(map[uint32]bool, len(touchedInodes)+len(r.mutatedDirs))
	for _, ino := range touchedInodes {
		seen[ino.Ext4Ino] = true
	}

	for dirLayer := range r.mutatedDirs {
		if r.tracker != nil && dirLayer != fstree.RootIno && len(r.tracker.inoLinks[dirLayer]) == 0 {
			continue
		}
		ext4Ino, ok := r.reusedLayer[dirLayer]
		if !ok {
			if e, ok := r.inc.prevLayerToExt4[dirLayer]; ok {
				ext4Ino = e
			} else {
				continue
			}
		}
		if _, removed := r.inc.Removed[ext4Ino]; removed {
			continue
		}
		if seen[ext4Ino] {
			continue
		}
		if pe := r.prevByExt4[ext4Ino]; pe != nil {
			seen[ext4Ino] = true
			metaTargets = append(metaTargets, parsedInodeFromManifest(pe, r.inc.prevLayerToExt4))
		}
	}

	if r.tracker != nil && len(metaTargets) > 1 {
		depthOf := func(ino *ParsedInode) int {
			lino := r.layerInoOf(ino.Ext4Ino)
			if ino.Kind == fstree.KindDir {
				return r.tracker.depthOfDir(lino)
			}
			best := 0
			for _, lk := range r.tracker.inoLinks[lino] {
				if d := r.tracker.depthOfDir(lk.parent) + 1; d > best {
					best = d
				}
			}
			return best
		}
		slices.SortFunc(metaTargets, func(a, b *ParsedInode) int {
			if c := cmp.Compare(depthOf(b), depthOf(a)); c != 0 {
				return c
			}
			return cmp.Compare(a.Ext4Ino, b.Ext4Ino)
		})
	} else {
		slices.SortFunc(metaTargets, func(a, b *ParsedInode) int {
			return cmp.Compare(a.Ext4Ino, b.Ext4Ino)
		})
	}

	for _, curIno := range metaTargets {
		if err := r.syncSingleInodeMetadata(ctx, curIno); err != nil {
			return err
		}
	}
	return r.flushMetadataBatch(ctx)
}

func (r *diffReplayer) buildManifestIncremental() *ext4meta.BaseManifest {
	newEntries := make([]ext4meta.ManifestEntry, 0, len(r.prevManifest.Entries)+len(r.inc.Updated))
	for i := range r.prevManifest.Entries {
		e := &r.prevManifest.Entries[i]
		if _, removed := r.inc.Removed[e.Ext4Ino]; removed {
			continue
		}
		if cur, updated := r.inc.Updated[e.Ext4Ino]; updated {
			newEntries = append(newEntries, r.buildManifestEntry(cur))
			continue
		}
		newEntries = append(newEntries, *e)
	}

	addedAny := false
	for ext4Ino, cur := range r.inc.Updated {
		if r.prevByExt4[ext4Ino] != nil {
			continue
		}
		newEntries = append(newEntries, r.buildManifestEntry(cur))
		addedAny = true
	}
	if addedAny {
		slices.SortFunc(newEntries, func(a, b ext4meta.ManifestEntry) int {
			return cmp.Compare(a.Ext4Ino, b.Ext4Ino)
		})
	}
	return &ext4meta.BaseManifest{
		FormatVersion: ext4meta.ManifestFormatV2,
		Entries:       newEntries,
	}
}
