package ext4blk

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const (
	replayTempNamePrefix          = ".bowl_replay_tmp_"
	maxDirDepth                   = 4096
	batchTempInoMask     layer.Ino = 1 << 63

	ReplayModeNoChanges    = "no_changes"
	ReplayModeIncremental  = "incremental"
	ReplayModeFullFallback = "full_fallback"
)

type ReplayResult struct {
	Mode           string
	FallbackReason string
	Changed        bool
	DirtyLBAs      int
	TouchedInodes  int
	TreeOps        int
	DataWrites     int
}

type TreeBatchUpperWriter interface {
	ApplyTreeOpsBatch(ctx context.Context, ops []layer.TreeOp) (layer.TreeBatchResult, error)
}

func tempLayerIno(tempID uint32) layer.Ino {
	return batchTempInoMask | layer.Ino(tempID)
}

func isTempLayerIno(ino layer.Ino) bool {
	return ino&batchTempInoMask != 0
}

func tempIDOfLayerIno(ino layer.Ino) uint32 {
	return uint32(ino &^ batchTempInoMask)
}

func toBatchIno(ino layer.Ino) layer.BatchIno {
	if isTempLayerIno(ino) {
		return layer.BatchIno{TempID: tempIDOfLayerIno(ino)}
	}
	return layer.BatchIno{Ino: ino}
}

type UpperWriter interface {
	CreateFile(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error)
	Mkdir(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error)
	Symlink(ctx context.Context, dirIno layer.Ino, name, target string, meta layer.CreateMeta) (layer.Attr, error)
	Mknod(ctx context.Context, dirIno layer.Ino, name string, kind layer.Kind, meta layer.CreateMeta) (layer.Attr, error)
	Link(ctx context.Context, dirIno layer.Ino, name string, targetIno layer.Ino) (layer.Attr, error)
	Unlink(ctx context.Context, dirIno layer.Ino, name string) error
	Rmdir(ctx context.Context, dirIno layer.Ino, name string) error
	Rename(ctx context.Context, oldDirIno layer.Ino, oldName string, newDirIno layer.Ino, newName string) error
	WriteFilesBatch(ctx context.Context, writes []layer.FileDataWrite) error
	SetAttr(ctx context.Context, ino layer.Ino, in layer.SetAttrInput) (layer.Attr, error)
	SetXattr(ctx context.Context, ino layer.Ino, name string, value []byte) error
	RemoveXattr(ctx context.Context, ino layer.Ino, name string) error
	QuotaLimits() (maxBytes, maxFiles int64)
	CurrentUsage() (usedBytes, usedFiles int64)
}

type upperLink struct {
	parent layer.Ino
	name   string
}

type upperTracker struct {
	dirChildren       map[layer.Ino]map[string]layer.Ino
	dirParent         map[layer.Ino]layer.Ino
	inoKind           map[layer.Ino]layer.Kind
	inoLinks          map[layer.Ino][]upperLink
	stashed           map[layer.Ino]string
	stashNames        map[string]struct{}
	rootReservedNames map[string]struct{}
	tmpSeq            int
}

func newUpperTracker(prev *ext4meta.BaseManifest) *upperTracker {
	t := &upperTracker{
		dirChildren: make(map[layer.Ino]map[string]layer.Ino),
		dirParent:   make(map[layer.Ino]layer.Ino),
		inoKind:     make(map[layer.Ino]layer.Kind),
		inoLinks:    make(map[layer.Ino][]upperLink),
		stashed:     make(map[layer.Ino]string),
		stashNames:  make(map[string]struct{}),
	}
	t.dirChildren[layer.RootIno] = make(map[string]layer.Ino)
	t.dirParent[layer.RootIno] = layer.RootIno
	t.inoKind[layer.RootIno] = layer.KindDir

	if prev == nil {
		return t
	}
	for i := range prev.Entries {
		e := &prev.Entries[i]
		t.inoKind[e.LayerIno] = e.Attr.Kind
		if e.Attr.Kind == layer.KindDir {
			if t.dirChildren[e.LayerIno] == nil {
				t.dirChildren[e.LayerIno] = make(map[string]layer.Ino, len(e.Entries))
			}
			for _, de := range e.Entries {
				if de.Name == "" || de.Name == "." || de.Name == ".." {
					continue
				}
				t.addLink(e.LayerIno, de.Name, de.Ino, de.Kind)
			}
		}
	}
	return t
}

func newScopedUpperTracker(
	prev *ext4meta.BaseManifest,
	prevByExt4 map[uint32]*ext4meta.ManifestEntry,
	affectedPrevDirs map[uint32]struct{},
) *upperTracker {
	t := &upperTracker{
		dirChildren: make(map[layer.Ino]map[string]layer.Ino, len(affectedPrevDirs)+1),
		dirParent:   make(map[layer.Ino]layer.Ino, len(affectedPrevDirs)+1),
		inoKind:     make(map[layer.Ino]layer.Kind),
		inoLinks:    make(map[layer.Ino][]upperLink),
		stashed:     make(map[layer.Ino]string),
		stashNames:  make(map[string]struct{}),
	}
	t.dirParent[layer.RootIno] = layer.RootIno
	t.inoKind[layer.RootIno] = layer.KindDir

	if prev == nil {
		return t
	}

	prevDirParent := make(map[layer.Ino]layer.Ino)
	prevDirParent[layer.RootIno] = layer.RootIno
	for i := range prev.Entries {
		e := &prev.Entries[i]
		if e.Attr.Kind != layer.KindDir {
			continue
		}
		for _, de := range e.Entries {
			if de.Kind == layer.KindDir && de.Name != "" && de.Name != "." && de.Name != ".." {
				prevDirParent[de.Ino] = e.LayerIno
			}
		}
	}

	if _, rootAffected := affectedPrevDirs[ext4meta.RootIno]; !rootAffected {
		if rootPrev := prevByExt4[ext4meta.RootIno]; rootPrev != nil {
			t.rootReservedNames = make(map[string]struct{}, len(rootPrev.Entries))
			for _, de := range rootPrev.Entries {
				t.rootReservedNames[de.Name] = struct{}{}
			}
		}
	}

	for ext4Ino := range affectedPrevDirs {
		e := prevByExt4[ext4Ino]
		if e == nil || e.Attr.Kind != layer.KindDir {
			continue
		}
		t.inoKind[e.LayerIno] = layer.KindDir
		if t.dirChildren[e.LayerIno] == nil {
			t.dirChildren[e.LayerIno] = make(map[string]layer.Ino, len(e.Entries))
		}
		cur := e.LayerIno
		for steps := 0; cur != layer.RootIno && steps < maxDirDepth; steps++ {
			p, ok := prevDirParent[cur]
			if !ok || p == cur {
				break
			}
			t.dirParent[cur] = p
			cur = p
		}
		for _, de := range e.Entries {
			if de.Name == "" || de.Name == "." || de.Name == ".." {
				continue
			}
			t.addLink(e.LayerIno, de.Name, de.Ino, de.Kind)
		}
	}
	return t
}

func (t *upperTracker) addLink(parent layer.Ino, name string, child layer.Ino, kind layer.Kind) {
	if t.dirChildren[parent] == nil {
		t.dirChildren[parent] = make(map[string]layer.Ino)
	}
	t.dirChildren[parent][name] = child
	if kind != 0 {
		t.inoKind[child] = kind
	}
	if t.inoKind[child] == layer.KindDir {
		t.dirParent[child] = parent
		if t.dirChildren[child] == nil {
			t.dirChildren[child] = make(map[string]layer.Ino)
		}
	}
	t.inoLinks[child] = append(t.inoLinks[child], upperLink{
		parent: parent,
		name:   name,
	})
}

func (t *upperTracker) removeLink(parent layer.Ino, name string, child layer.Ino) {
	if m := t.dirChildren[parent]; m != nil {
		delete(m, name)
	}
	links := t.inoLinks[child]
	for i := range links {
		if links[i].parent == parent && links[i].name == name {
			links = slices.Delete(links, i, i+1)
			break
		}
	}
	if len(links) > 0 {
		t.inoLinks[child] = links
		return
	}
	delete(t.inoLinks, child)
	if t.inoKind[child] == layer.KindDir {
		delete(t.dirParent, child)
		delete(t.dirChildren, child)
	}
}

func (t *upperTracker) moveLink(oldParent layer.Ino, oldName string, newParent layer.Ino, newName string, child layer.Ino) {
	if m := t.dirChildren[oldParent]; m != nil {
		delete(m, oldName)
	}
	if t.dirChildren[newParent] == nil {
		t.dirChildren[newParent] = make(map[string]layer.Ino)
	}
	t.dirChildren[newParent][newName] = child
	if t.inoKind[child] == layer.KindDir {
		t.dirParent[child] = newParent
	}
	links := t.inoLinks[child]
	for i := range links {
		if links[i].parent == oldParent && links[i].name == oldName {
			links[i].parent = newParent
			links[i].name = newName
			break
		}
	}
	t.inoLinks[child] = links
}

func (t *upperTracker) recordStash(src upperLink, ino layer.Ino, tmpName string) {
	t.moveLink(src.parent, src.name, layer.RootIno, tmpName, ino)
	t.stashed[ino] = tmpName
	t.stashNames[tmpName] = struct{}{}
}

func (t *upperTracker) unstash(ino layer.Ino, dstParent layer.Ino, dstName string) {
	tmpName := t.stashed[ino]
	t.moveLink(layer.RootIno, tmpName, dstParent, dstName, ino)
	delete(t.stashed, ino)
	delete(t.stashNames, tmpName)
}

func (t *upperTracker) stashedName(ino layer.Ino) (string, bool) {
	name, ok := t.stashed[ino]
	return name, ok
}

func (t *upperTracker) isStashEntry(parent layer.Ino, name string) bool {
	if parent != layer.RootIno {
		return false
	}
	_, ok := t.stashNames[name]
	return ok
}

func (t *upperTracker) allocTempName(ino layer.Ino) string {
	rootChildren := t.dirChildren[layer.RootIno]
	for {
		t.tmpSeq++
		cand := fmt.Sprintf("%s%d_%d", replayTempNamePrefix, ino, t.tmpSeq)
		if _, exists := rootChildren[cand]; exists {
			continue
		}
		if _, reserved := t.rootReservedNames[cand]; reserved {
			continue
		}
		if _, used := t.stashNames[cand]; used {
			continue
		}
		return cand
	}
}

func (t *upperTracker) depthOfDir(dir layer.Ino) int {
	depth := 0
	cur := dir
	for cur != layer.RootIno && depth < maxDirDepth {
		p, ok := t.dirParent[cur]
		if !ok || p == cur {
			break
		}
		cur = p
		depth++
	}
	return depth
}

func checkReplayQuotaDelta(upper UpperWriter, deltaFiles, deltaBytes int64) error {
	maxBytes, maxFiles := upper.QuotaLimits()
	if maxBytes <= 0 && maxFiles <= 0 {
		return nil
	}
	usedBytes, usedFiles := upper.CurrentUsage()
	if maxFiles > 0 && deltaFiles > 0 && (usedFiles >= maxFiles || deltaFiles > maxFiles-usedFiles) {
		return fmt.Errorf("%w: files used=%d delta=%d max=%d", ErrQuotaExceeded, usedFiles, deltaFiles, maxFiles)
	}
	if maxBytes > 0 && deltaBytes > 0 && (usedBytes >= maxBytes || deltaBytes > maxBytes-usedBytes) {
		return fmt.Errorf("%w: bytes used=%d delta=%d max=%d", ErrQuotaExceeded, usedBytes, deltaBytes, maxBytes)
	}
	return nil
}

func checkReplayQuota(upper UpperWriter, prevManifest *ext4meta.BaseManifest, curFS *ParsedFS) error {
	maxBytes, maxFiles := upper.QuotaLimits()
	if maxBytes <= 0 && maxFiles <= 0 {
		return nil
	}

	var curFiles, curBytes int64
	for ext4Ino, ino := range curFS.ByExt4Ino {
		if ext4Ino == ext4meta.RootIno {
			continue
		}
		curFiles++
		if ino.Kind == layer.KindRegular && ino.Size > 0 {
			curBytes += ino.Size
		}
	}

	var prevFiles, prevBytes int64
	if prevManifest != nil {
		for i := range prevManifest.Entries {
			e := &prevManifest.Entries[i]
			if e.Ext4Ino == ext4meta.RootIno || e.LayerIno == layer.RootIno {
				continue
			}
			prevFiles++
			if e.Attr.Kind == layer.KindRegular && e.Attr.Size > 0 {
				prevBytes += e.Attr.Size
			}
		}
	}

	return checkReplayQuotaDelta(upper, curFiles-prevFiles, curBytes-prevBytes)
}

func checkReplayQuotaIncremental(upper UpperWriter, inc *IncrementalFS) error {
	maxBytes, maxFiles := upper.QuotaLimits()
	if maxBytes <= 0 && maxFiles <= 0 {
		return nil
	}

	var deltaFiles, deltaBytes int64
	for ext4Ino := range inc.Removed {
		if ext4Ino == ext4meta.RootIno {
			continue
		}
		pe := inc.prevByExt4[ext4Ino]
		if pe == nil {
			continue
		}
		deltaFiles--
		if pe.Attr.Kind == layer.KindRegular && pe.Attr.Size > 0 {
			deltaBytes -= pe.Attr.Size
		}
	}
	for ext4Ino, cur := range inc.Updated {
		if ext4Ino == ext4meta.RootIno {
			continue
		}
		pe := inc.prevByExt4[ext4Ino]
		if pe == nil {
			deltaFiles++
			if cur.Kind == layer.KindRegular && cur.Size > 0 {
				deltaBytes += cur.Size
			}
			continue
		}
		if pe.Attr.Kind == layer.KindRegular && pe.Attr.Size > 0 {
			deltaBytes -= pe.Attr.Size
		}
		if cur.Kind == layer.KindRegular && cur.Size > 0 {
			deltaBytes += cur.Size
		}
	}
	return checkReplayQuotaDelta(upper, deltaFiles, deltaBytes)
}

type diffReplayer struct {
	upper                UpperWriter
	batchWriter          TreeBatchUpperWriter
	batchOps             []layer.TreeOp
	nextTempID           uint32
	prevManifest         *ext4meta.BaseManifest
	prevByExt4           map[uint32]*ext4meta.ManifestEntry
	curFS                *ParsedFS
	inc                  *IncrementalFS
	snap                 *FrozenSnapshot
	tracker              *upperTracker
	ext4ToLayer          map[uint32]layer.Ino
	reusedLayer          map[layer.Ino]uint32
	desiredSlots         map[layer.Ino]map[string]layer.Ino
	affectedDesiredCount map[uint32]int
	createdInos          map[layer.Ino]bool
	mutatedDirs          map[layer.Ino]bool
	contentWritten       map[layer.Ino]bool
	mutated              bool
	appliedTreeOps       int
	dataWrites           int
}

func ReplayDiffToUpper(
	ctx context.Context,
	upper UpperWriter,
	prevManifest *ext4meta.BaseManifest,
	snap *FrozenSnapshot,
) (*ext4meta.BaseManifest, ReplayResult, error) {
	if ctx == nil {
		return nil, ReplayResult{}, ErrNilContext
	}
	if upper == nil {
		return nil, ReplayResult{}, fmt.Errorf("%w: upper must not be nil", ErrInvalidInput)
	}
	if snap == nil {
		return nil, ReplayResult{}, fmt.Errorf("%w: snapshot must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, ReplayResult{}, err
	}

	dirtyLBAs := snap.DirtyLBACount()
	inc, err := ReadFSIncremental(snap, prevManifest)
	if err != nil {
		return nil, ReplayResult{}, err
	}
	if inc.NoChanges {
		return &ext4meta.BaseManifest{
			FormatVersion: prevManifest.FormatVersion,
			Entries:       slices.Clone(prevManifest.Entries),
		}, ReplayResult{
			Mode:      ReplayModeNoChanges,
			DirtyLBAs: dirtyLBAs,
		}, nil
	}
	if inc.FullFallback {
		manifest, res, err := replayFull(ctx, upper, prevManifest, snap, inc.FullFS)
		if err != nil {
			return nil, ReplayResult{}, err
		}
		res.DirtyLBAs = dirtyLBAs
		res.TouchedInodes = len(inc.FullFS.ByExt4Ino)
		res.FallbackReason = inc.FallbackReason
		if res.Changed {
			res.Mode = ReplayModeFullFallback
		} else {
			res.Mode = ReplayModeNoChanges
		}
		return manifest, res, nil
	}
	manifest, res, err := replayIncremental(ctx, upper, prevManifest, snap, inc)
	if err != nil {
		return nil, ReplayResult{}, err
	}
	res.DirtyLBAs = dirtyLBAs
	res.TouchedInodes = len(inc.Updated) + len(inc.Removed)
	if res.Changed {
		res.Mode = ReplayModeIncremental
	} else {
		res.Mode = ReplayModeNoChanges
	}
	return manifest, res, nil
}

func replayFull(
	ctx context.Context,
	upper UpperWriter,
	prevManifest *ext4meta.BaseManifest,
	snap *FrozenSnapshot,
	curFS *ParsedFS,
) (*ext4meta.BaseManifest, ReplayResult, error) {
	if err := checkReplayQuota(upper, prevManifest, curFS); err != nil {
		return nil, ReplayResult{}, err
	}

	r := &diffReplayer{
		upper:          upper,
		prevManifest:   prevManifest,
		prevByExt4:     prevManifest.ByExt4Ino(),
		curFS:          curFS,
		snap:           snap,
		tracker:        newUpperTracker(prevManifest),
		ext4ToLayer:    make(map[uint32]layer.Ino, len(curFS.ByExt4Ino)),
		reusedLayer:    make(map[layer.Ino]uint32, len(curFS.ByExt4Ino)),
		desiredSlots:   make(map[layer.Ino]map[string]layer.Ino),
		createdInos:    make(map[layer.Ino]bool),
		mutatedDirs:    make(map[layer.Ino]bool),
		contentWritten: make(map[layer.Ino]bool),
	}
	if bw, ok := upper.(TreeBatchUpperWriter); ok {
		r.batchWriter = bw
	}

	r.matchReusedInodes()
	r.buildDesiredSlots()
	if err := r.stashUnplacedReused(ctx); err != nil {
		return nil, ReplayResult{}, err
	}
	if err := r.removeStaleEntries(ctx); err != nil {
		return nil, ReplayResult{}, err
	}
	if err := r.reconcileTree(ctx); err != nil {
		return nil, ReplayResult{}, err
	}
	if err := r.flushNamespaceBatch(ctx); err != nil {
		return nil, ReplayResult{}, err
	}

	allInodes := r.sortedInodes()
	if err := r.syncRegularFiles(ctx, allInodes); err != nil {
		return nil, ReplayResult{}, err
	}
	if err := r.syncMetadata(ctx, allInodes); err != nil {
		return nil, ReplayResult{}, err
	}
	return r.buildManifest(allInodes), ReplayResult{
		Changed:    r.mutated,
		TreeOps:    r.appliedTreeOps,
		DataWrites: r.dataWrites,
	}, nil
}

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
		ext4ToLayer:          make(map[uint32]layer.Ino, len(inc.Updated)+len(inc.DirtyDirs)+1),
		reusedLayer:          make(map[layer.Ino]uint32, len(inc.Updated)+len(inc.DirtyDirs)+1),
		desiredSlots:         make(map[layer.Ino]map[string]layer.Ino, len(inc.DirtyDirs)),
		affectedDesiredCount: make(map[uint32]int),
		createdInos:          make(map[layer.Ino]bool),
		mutatedDirs:          make(map[layer.Ino]bool),
		contentWritten:       make(map[layer.Ino]bool),
	}
	if bw, ok := upper.(TreeBatchUpperWriter); ok {
		r.batchWriter = bw
	}

	if len(inc.DirtyDirs) == 0 && len(inc.Removed) == 0 {
		for ext4Ino := range inc.Updated {
			if pe := inc.prevByExt4[ext4Ino]; pe != nil {
				r.ext4ToLayer[ext4Ino] = pe.LayerIno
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
		if pe := r.prevByExt4[d]; pe != nil && pe.Attr.Kind == layer.KindDir {
			affected[d] = struct{}{}
		}
	}
	for u := range r.inc.Removed {
		if pe := r.prevByExt4[u]; pe != nil && pe.Attr.Kind == layer.KindDir {
			affected[u] = struct{}{}
		}
	}
	for ino, cur := range r.inc.Updated {
		if cur.Kind != layer.KindDir {
			if pe := r.prevByExt4[ino]; pe != nil && pe.Attr.Kind == layer.KindDir {
				affected[ino] = struct{}{}
			}
		}
	}
	return affected
}

func (r *diffReplayer) matchReusedInodesIncremental(affectedPrevDirs map[uint32]struct{}) {
	r.ext4ToLayer[ext4meta.RootIno] = layer.RootIno
	r.reusedLayer[layer.RootIno] = ext4meta.RootIno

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
		if curKind == layer.KindSymlink && prev.SymlinkTarget != curSym {
			continue
		}
		r.ext4ToLayer[ext4Ino] = prev.LayerIno
		r.reusedLayer[prev.LayerIno] = ext4Ino
	}
}

func (r *diffReplayer) buildDesiredSlotsIncremental() {
	for d := range r.inc.DirtyDirs {
		curDir := r.inc.Updated[d]
		if curDir == nil || curDir.Kind != layer.KindDir {
			continue
		}
		parentLayer, hasParentLayer := r.ext4ToLayer[d]
		var slotMap map[string]layer.Ino
		if hasParentLayer {
			slotMap = make(map[string]layer.Ino, len(curDir.Entries))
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
	reusedLayerInos := make([]layer.Ino, 0, len(r.reusedLayer))
	for layerIno := range r.reusedLayer {
		if layerIno != layer.RootIno {
			reusedLayerInos = append(reusedLayerInos, layerIno)
		}
	}
	slices.Sort(reusedLayerInos)

	for _, layerIno := range reusedLayerInos {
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
		if err := r.renameOp(ctx, src.parent, src.name, layer.RootIno, tmpName); err != nil {
			return fmt.Errorf("stash inode %d (%q): %w", layerIno, src.name, err)
		}
		r.tracker.recordStash(src, layerIno, tmpName)
		r.mutatedDirs[src.parent] = true
		r.mutatedDirs[layer.RootIno] = true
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
			if child.Kind == layer.KindDir {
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

func (r *diffReplayer) layerInoOf(ext4Ino uint32) layer.Ino {
	if lino, ok := r.ext4ToLayer[ext4Ino]; ok {
		return lino
	}
	if prev := r.prevByExt4[ext4Ino]; prev != nil {
		return prev.LayerIno
	}
	return 0
}

func (r *diffReplayer) matchReusedInodes() {
	r.ext4ToLayer[ext4meta.RootIno] = layer.RootIno
	r.reusedLayer[layer.RootIno] = ext4meta.RootIno

	for ext4Ino, curIno := range r.curFS.ByExt4Ino {
		if ext4Ino == ext4meta.RootIno {
			continue
		}
		prev, ok := r.prevByExt4[ext4Ino]
		if !ok || prev == nil {
			continue
		}
		if prev.Attr.Kind != curIno.Kind {
			continue
		}
		if curIno.Kind == layer.KindSymlink && prev.SymlinkTarget != curIno.SymlinkTarget {
			continue
		}
		if len(r.tracker.inoLinks[prev.LayerIno]) == 0 {
			continue
		}
		r.ext4ToLayer[ext4Ino] = prev.LayerIno
		r.reusedLayer[prev.LayerIno] = ext4Ino
	}
}

func (r *diffReplayer) buildDesiredSlots() {
	for ext4Ino, parentLayer := range r.ext4ToLayer {
		curDir := r.curFS.ByExt4Ino[ext4Ino]
		if curDir == nil || curDir.Kind != layer.KindDir {
			continue
		}
		slotMap := make(map[string]layer.Ino, len(curDir.Entries))
		for _, de := range curDir.Entries {
			if childLayer, ok := r.ext4ToLayer[de.Ext4Ino]; ok {
				slotMap[de.Name] = childLayer
			}
		}
		r.desiredSlots[parentLayer] = slotMap
	}
}

func (r *diffReplayer) isDesiredSlot(parent layer.Ino, name string, child layer.Ino) bool {
	m, ok := r.desiredSlots[parent]
	if !ok {
		return false
	}
	want, ok := m[name]
	return ok && want == child
}

func (r *diffReplayer) stashUnplacedReused(ctx context.Context) error {
	reusedLayerInos := make([]layer.Ino, 0, len(r.reusedLayer))
	for layerIno := range r.reusedLayer {
		if layerIno != layer.RootIno {
			reusedLayerInos = append(reusedLayerInos, layerIno)
		}
	}
	slices.Sort(reusedLayerInos)

	for _, layerIno := range reusedLayerInos {
		links := r.tracker.inoLinks[layerIno]
		if len(links) == 0 {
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
		if err := r.renameOp(ctx, src.parent, src.name, layer.RootIno, tmpName); err != nil {
			return fmt.Errorf("stash inode %d (%q): %w", layerIno, src.name, err)
		}
		r.tracker.recordStash(src, layerIno, tmpName)
		r.mutatedDirs[src.parent] = true
		r.mutatedDirs[layer.RootIno] = true
	}
	return nil
}

type staleEntry struct {
	parent layer.Ino
	name   string
	child  layer.Ino
	kind   layer.Kind
	depth  int
}

func (r *diffReplayer) removeStaleEntries(ctx context.Context) error {
	var stale []staleEntry
	for parent, children := range r.tracker.dirChildren {
		depth := r.tracker.depthOfDir(parent)
		for name, child := range children {
			if r.tracker.isStashEntry(parent, name) {
				continue
			}
			if r.isDesiredSlot(parent, name, child) {
				continue
			}
			stale = append(stale, staleEntry{
				parent: parent,
				name:   name,
				child:  child,
				kind:   r.tracker.inoKind[child],
				depth:  depth,
			})
		}
	}

	slices.SortFunc(stale, func(a, b staleEntry) int {
		if c := cmp.Compare(b.depth, a.depth); c != 0 {
			return c
		}
		aDir := a.kind == layer.KindDir
		bDir := b.kind == layer.KindDir
		if aDir != bDir {
			if aDir {
				return 1
			}
			return -1
		}
		if c := cmp.Compare(a.parent, b.parent); c != 0 {
			return c
		}
		return cmp.Compare(a.name, b.name)
	})

	for _, se := range stale {
		if se.kind == layer.KindDir {
			if err := r.rmdirOp(ctx, se.parent, se.name); err != nil {
				return fmt.Errorf("rmdir stale %q in dir %d: %w", se.name, se.parent, err)
			}
			delete(r.mutatedDirs, se.child)
		} else {
			if err := r.unlinkOp(ctx, se.parent, se.name); err != nil {
				return fmt.Errorf("unlink stale %q in dir %d: %w", se.name, se.parent, err)
			}
		}
		r.tracker.removeLink(se.parent, se.name, se.child)
		r.mutatedDirs[se.parent] = true
	}
	return nil
}

func (r *diffReplayer) reconcileTree(ctx context.Context) error {
	visitedDirs := map[uint32]bool{ext4meta.RootIno: true}
	queue := []*ParsedInode{r.curFS.Root}

	for len(queue) > 0 {
		curDir := queue[0]
		queue = queue[1:]
		parentLayer := r.ext4ToLayer[curDir.Ext4Ino]

		for _, de := range curDir.Entries {
			child := r.curFS.ByExt4Ino[de.Ext4Ino]
			if child == nil {
				return fmt.Errorf("%w: missing parsed inode %d", ErrInvalidFormat, de.Ext4Ino)
			}
			if err := r.placeDirEntry(ctx, parentLayer, de.Name, child); err != nil {
				return err
			}
			if child.Kind == layer.KindDir && !visitedDirs[child.Ext4Ino] {
				visitedDirs[child.Ext4Ino] = true
				queue = append(queue, child)
			}
		}
	}
	return nil
}

func (r *diffReplayer) placeDirEntry(ctx context.Context, parentLayer layer.Ino, name string, child *ParsedInode) error {
	if curChild, exists := r.tracker.dirChildren[parentLayer][name]; exists {
		if curChild != r.ext4ToLayer[child.Ext4Ino] {
			return fmt.Errorf("%w: unexpected existing entry %q in dir %d", ErrInvalidFormat, name, parentLayer)
		}
		return nil
	}
	if existingLayer, placed := r.ext4ToLayer[child.Ext4Ino]; placed {
		if tmpName, isStashed := r.tracker.stashedName(existingLayer); isStashed {
			if err := r.renameOp(ctx, layer.RootIno, tmpName, parentLayer, name); err != nil {
				return fmt.Errorf("unstash %q into dir %d: %w", name, parentLayer, err)
			}
			r.tracker.unstash(existingLayer, parentLayer, name)
			r.mutatedDirs[layer.RootIno] = true
			r.mutatedDirs[parentLayer] = true
			return nil
		}
		if err := r.linkOp(ctx, parentLayer, name, existingLayer); err != nil {
			return fmt.Errorf("link %q in dir %d to inode %d: %w", name, parentLayer, existingLayer, err)
		}
		r.tracker.addLink(parentLayer, name, existingLayer, child.Kind)
		r.mutatedDirs[parentLayer] = true
		return nil
	}
	return r.createEntry(ctx, parentLayer, name, child)
}

func (r *diffReplayer) renameOp(ctx context.Context, oldDir layer.Ino, oldName string, newDir layer.Ino, newName string) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, layer.TreeOp{
			Kind:    layer.TreeOpRename,
			Dir:     toBatchIno(oldDir),
			Name:    oldName,
			NewDir:  toBatchIno(newDir),
			NewName: newName,
		})
		return nil
	}
	if err := r.upper.Rename(ctx, oldDir, oldName, newDir, newName); err != nil {
		return err
	}
	r.mutated = true
	return nil
}

func (r *diffReplayer) unlinkOp(ctx context.Context, dir layer.Ino, name string) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, layer.TreeOp{
			Kind: layer.TreeOpUnlink,
			Dir:  toBatchIno(dir),
			Name: name,
		})
		return nil
	}
	if err := r.upper.Unlink(ctx, dir, name); err != nil {
		return err
	}
	r.mutated = true
	return nil
}

func (r *diffReplayer) rmdirOp(ctx context.Context, dir layer.Ino, name string) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, layer.TreeOp{
			Kind: layer.TreeOpRmdir,
			Dir:  toBatchIno(dir),
			Name: name,
		})
		return nil
	}
	if err := r.upper.Rmdir(ctx, dir, name); err != nil {
		return err
	}
	r.mutated = true
	return nil
}

func (r *diffReplayer) linkOp(ctx context.Context, dir layer.Ino, name string, target layer.Ino) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, layer.TreeOp{
			Kind:   layer.TreeOpLink,
			Dir:    toBatchIno(dir),
			Name:   name,
			Target: toBatchIno(target),
		})
		return nil
	}
	if _, err := r.upper.Link(ctx, dir, name, target); err != nil {
		return err
	}
	r.mutated = true
	return nil
}

func (r *diffReplayer) createEntry(ctx context.Context, parentLayer layer.Ino, name string, child *ParsedInode) error {
	meta := createMetaFromParsed(child)
	if r.batchWriter != nil {
		r.nextTempID++
		tid := r.nextTempID
		op := layer.TreeOp{
			AssignTempID: tid,
			Dir:          toBatchIno(parentLayer),
			Name:         name,
			CreateMeta:   meta,
		}
		switch child.Kind {
		case layer.KindDir:
			op.Kind = layer.TreeOpMkdir
		case layer.KindRegular:
			op.Kind = layer.TreeOpCreateFile
		case layer.KindSymlink:
			op.Kind = layer.TreeOpSymlink
			op.SymlinkTarget = child.SymlinkTarget
		case layer.KindFIFO, layer.KindChar, layer.KindBlock, layer.KindSocket:
			op.Kind = layer.TreeOpMknod
			op.EntryKind = child.Kind
		default:
			return fmt.Errorf("%w: unsupported inode kind %v", ErrInvalidFormat, child.Kind)
		}
		r.batchOps = append(r.batchOps, op)
		newIno := tempLayerIno(tid)
		r.ext4ToLayer[child.Ext4Ino] = newIno
		r.createdInos[newIno] = true
		r.tracker.addLink(parentLayer, name, newIno, child.Kind)
		r.mutatedDirs[parentLayer] = true
		return nil
	}

	var (
		attr layer.Attr
		err  error
	)
	switch child.Kind {
	case layer.KindDir:
		attr, err = r.upper.Mkdir(ctx, parentLayer, name, meta)
	case layer.KindRegular:
		attr, err = r.upper.CreateFile(ctx, parentLayer, name, meta)
	case layer.KindSymlink:
		attr, err = r.upper.Symlink(ctx, parentLayer, name, child.SymlinkTarget, meta)
	case layer.KindFIFO, layer.KindChar, layer.KindBlock, layer.KindSocket:
		attr, err = r.upper.Mknod(ctx, parentLayer, name, child.Kind, meta)
	default:
		return fmt.Errorf("%w: unsupported inode kind %v", ErrInvalidFormat, child.Kind)
	}
	if err != nil {
		return fmt.Errorf("create %q in dir %d: %w", name, parentLayer, err)
	}
	r.mutated = true
	r.ext4ToLayer[child.Ext4Ino] = attr.Ino
	r.createdInos[attr.Ino] = true
	r.tracker.addLink(parentLayer, name, attr.Ino, child.Kind)
	r.mutatedDirs[parentLayer] = true
	return nil
}

func (r *diffReplayer) flushNamespaceBatch(ctx context.Context) error {
	if r.batchWriter == nil || len(r.batchOps) == 0 {
		return nil
	}
	ops := r.batchOps
	r.batchOps = nil
	res, err := r.batchWriter.ApplyTreeOpsBatch(ctx, ops)
	if err != nil {
		return fmt.Errorf("apply tree ops batch: %w", err)
	}
	r.mutated = true
	r.appliedTreeOps += len(ops)
	if len(res.TempToIno) > 0 {
		r.remapBatchTempInos(res.TempToIno)
	}
	return nil
}

func (r *diffReplayer) remapBatchTempInos(tempToIno map[uint32]layer.Ino) {
	resolve := func(ino layer.Ino) layer.Ino {
		if !isTempLayerIno(ino) {
			return ino
		}
		return tempToIno[tempIDOfLayerIno(ino)]
	}
	for ext4Ino, lino := range r.ext4ToLayer {
		if isTempLayerIno(lino) {
			r.ext4ToLayer[ext4Ino] = resolve(lino)
		}
	}
	if len(r.createdInos) > 0 {
		remapped := make(map[layer.Ino]bool, len(r.createdInos))
		for lino, v := range r.createdInos {
			remapped[resolve(lino)] = v
		}
		r.createdInos = remapped
	}
	if len(r.mutatedDirs) > 0 {
		remapped := make(map[layer.Ino]bool, len(r.mutatedDirs))
		for lino, v := range r.mutatedDirs {
			remapped[resolve(lino)] = v
		}
		r.mutatedDirs = remapped
	}
	if r.tracker != nil {
		remappedParents := make(map[layer.Ino]layer.Ino, len(r.tracker.dirParent))
		for child, parent := range r.tracker.dirParent {
			remappedParents[resolve(child)] = resolve(parent)
		}
		r.tracker.dirParent = remappedParents

		remappedLinks := make(map[layer.Ino][]upperLink, len(r.tracker.inoLinks))
		for child, links := range r.tracker.inoLinks {
			for i := range links {
				links[i].parent = resolve(links[i].parent)
			}
			remappedLinks[resolve(child)] = links
		}
		r.tracker.inoLinks = remappedLinks
	}
}

func (r *diffReplayer) sortedInodes() []*ParsedInode {
	allInodes := make([]*ParsedInode, 0, len(r.curFS.ByExt4Ino))
	for _, ino := range r.curFS.ByExt4Ino {
		allInodes = append(allInodes, ino)
	}
	slices.SortFunc(allInodes, func(a, b *ParsedInode) int {
		return cmp.Compare(a.Ext4Ino, b.Ext4Ino)
	})
	return allInodes
}

func (r *diffReplayer) prevManifestEntry(ext4Ino uint32, isNew bool) *ext4meta.ManifestEntry {
	if isNew {
		return nil
	}
	return r.prevByExt4[ext4Ino]
}

func (r *diffReplayer) syncRegularFiles(ctx context.Context, allInodes []*ParsedInode) error {
	planner := &fileWritePlanner{
		curFS: r.curFS,
		snap:  r.snap,
	}
	var batchWrites []layer.FileDataWrite
	for _, curIno := range allInodes {
		if curIno.Kind != layer.KindRegular {
			continue
		}
		layerIno := r.layerInoOf(curIno.Ext4Ino)
		isNew := r.createdInos[layerIno]
		prev := r.prevManifestEntry(curIno.Ext4Ino, isNew)
		var wrote bool
		batchWrites, wrote = planner.appendRegularFileWrites(batchWrites, layerIno, isNew, curIno, prev)
		if wrote {
			r.contentWritten[layerIno] = true
		}
	}
	if len(batchWrites) == 0 {
		return nil
	}
	if err := r.upper.WriteFilesBatch(ctx, batchWrites); err != nil {
		return fmt.Errorf("write files batch: %w", err)
	}
	r.mutated = true
	r.dataWrites += len(batchWrites)
	return nil
}

func (r *diffReplayer) syncMetadata(ctx context.Context, allInodes []*ParsedInode) error {
	metaOrder := slices.Clone(allInodes)
	slices.SortFunc(metaOrder, func(a, b *ParsedInode) int {
		if c := cmp.Compare(maxPathDepth(b.Paths), maxPathDepth(a.Paths)); c != 0 {
			return c
		}
		return cmp.Compare(a.Ext4Ino, b.Ext4Ino)
	})

	for _, curIno := range metaOrder {
		if err := r.syncSingleInodeMetadata(ctx, curIno); err != nil {
			return err
		}
	}
	return r.flushMetadataBatch(ctx)
}

func (r *diffReplayer) syncMetadataIncremental(ctx context.Context, touchedInodes []*ParsedInode) error {
	metaTargets := slices.Clone(touchedInodes)
	seen := make(map[uint32]bool, len(touchedInodes)+len(r.mutatedDirs))
	for _, ino := range touchedInodes {
		seen[ino.Ext4Ino] = true
	}

	for dirLayer := range r.mutatedDirs {
		if r.tracker != nil && dirLayer != layer.RootIno && len(r.tracker.inoLinks[dirLayer]) == 0 {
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
			if ino.Kind == layer.KindDir {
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

func (r *diffReplayer) flushMetadataBatch(ctx context.Context) error {
	if r.batchWriter == nil || len(r.batchOps) == 0 {
		return nil
	}
	ops := r.batchOps
	r.batchOps = nil
	if _, err := r.batchWriter.ApplyTreeOpsBatch(ctx, ops); err != nil {
		return fmt.Errorf("apply metadata ops batch: %w", err)
	}
	r.mutated = true
	r.appliedTreeOps += len(ops)
	return nil
}

func (r *diffReplayer) syncSingleInodeMetadata(ctx context.Context, curIno *ParsedInode) error {
	layerIno := r.layerInoOf(curIno.Ext4Ino)
	isNew := r.createdInos[layerIno]
	prev := r.prevManifestEntry(curIno.Ext4Ino, isNew)

	var prevXattrs map[string][]byte
	if prev != nil {
		prevXattrs = prev.Xattrs
	}
	xattrChanged, err := r.syncXattrs(ctx, layerIno, prevXattrs, curIno.Xattrs)
	if err != nil {
		return err
	}

	needSetAttr := isNew || r.contentWritten[layerIno] || r.mutatedDirs[layerIno] || xattrChanged || attrDiffers(prev, curIno)
	if !needSetAttr {
		return nil
	}
	in := setAttrInputFromParsed(curIno)
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, layer.TreeOp{
			Kind:    layer.TreeOpSetAttr,
			Target:  layer.BatchIno{Ino: layerIno},
			SetAttr: in,
		})
		return nil
	}
	if _, err := r.upper.SetAttr(ctx, layerIno, in); err != nil {
		return fmt.Errorf("set attr inode %d: %w", layerIno, err)
	}
	r.mutated = true
	return nil
}

func (r *diffReplayer) buildManifestEntry(curIno *ParsedInode) ext4meta.ManifestEntry {
	layerIno := r.layerInoOf(curIno.Ext4Ino)

	var dirEntries []layer.DirEntry
	if curIno.Kind == layer.KindDir {
		dirEntries = make([]layer.DirEntry, len(curIno.Entries))
		for i, de := range curIno.Entries {
			dirEntries[i] = layer.DirEntry{
				Name: de.Name,
				Ino:  r.layerInoOf(de.Ext4Ino),
				Kind: de.Kind,
			}
		}
	}

	var xattrsCopy map[string][]byte
	if len(curIno.Xattrs) > 0 {
		xattrsCopy = make(map[string][]byte, len(curIno.Xattrs))
		for k, v := range curIno.Xattrs {
			vc := make([]byte, len(v))
			copy(vc, v)
			xattrsCopy[k] = vc
		}
	}

	var ext4Leaves []ext4meta.ExtentLeaf
	if len(curIno.Leaves) > 0 && (curIno.Kind == layer.KindRegular || curIno.Kind == layer.KindDir || curIno.Kind == layer.KindSymlink) {
		ext4Leaves = slices.Clone(curIno.Leaves)
	}

	var metaLBAs []uint64
	if len(curIno.MetaLBAs) > 0 {
		metaLBAs = slices.Clone(curIno.MetaLBAs)
	}

	return ext4meta.ManifestEntry{
		Ext4Ino:  curIno.Ext4Ino,
		LayerIno: layerIno,
		Attr: layer.Attr{
			Ino:   layerIno,
			Kind:  curIno.Kind,
			Mode:  curIno.Mode,
			UID:   curIno.UID,
			GID:   curIno.GID,
			Nlink: curIno.Nlink,
			Size:  curIno.Size,
			Rdev:  curIno.Rdev,
			Atime: curIno.Atime,
			Mtime: curIno.Mtime,
			Ctime: curIno.Ctime,
		},
		SymlinkTarget: curIno.SymlinkTarget,
		Xattrs:        xattrsCopy,
		Ext4Leaves:    ext4Leaves,
		MetaLBAs:      metaLBAs,
		Entries:       dirEntries,
	}
}

func (r *diffReplayer) buildManifest(allInodes []*ParsedInode) *ext4meta.BaseManifest {
	newEntries := make([]ext4meta.ManifestEntry, 0, len(allInodes))
	for _, curIno := range allInodes {
		newEntries = append(newEntries, r.buildManifestEntry(curIno))
	}
	return &ext4meta.BaseManifest{
		FormatVersion: ext4meta.ManifestFormatV2,
		Entries:       newEntries,
	}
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

func createMetaFromParsed(ino *ParsedInode) layer.CreateMeta {
	atime := ino.Atime
	mtime := ino.Mtime
	ctime := ino.Ctime
	return layer.CreateMeta{
		Mode:  ino.Mode,
		UID:   ino.UID,
		GID:   ino.GID,
		Rdev:  ino.Rdev,
		Atime: &atime,
		Mtime: &mtime,
		Ctime: &ctime,
	}
}

func setAttrInputFromParsed(ino *ParsedInode) layer.SetAttrInput {
	mode := ino.Mode
	uid := ino.UID
	gid := ino.GID
	rdev := ino.Rdev
	atime := ino.Atime
	mtime := ino.Mtime
	ctime := ino.Ctime
	in := layer.SetAttrInput{
		Mode:  &mode,
		UID:   &uid,
		GID:   &gid,
		Atime: &atime,
		Mtime: &mtime,
		Ctime: &ctime,
	}
	if ino.Kind == layer.KindChar || ino.Kind == layer.KindBlock {
		in.Rdev = &rdev
	}
	return in
}

func (r *diffReplayer) syncXattrs(
	ctx context.Context,
	ino layer.Ino,
	prev, cur map[string][]byte,
) (bool, error) {
	changed := false
	if len(prev) > 0 {
		var removeKeys []string
		for k := range prev {
			if _, ok := cur[k]; !ok {
				removeKeys = append(removeKeys, k)
			}
		}
		slices.Sort(removeKeys)
		for _, k := range removeKeys {
			if r.batchWriter != nil {
				r.batchOps = append(r.batchOps, layer.TreeOp{
					Kind:      layer.TreeOpRemoveXattr,
					Target:    layer.BatchIno{Ino: ino},
					XattrName: k,
				})
			} else if err := r.upper.RemoveXattr(ctx, ino, k); err != nil {
				return false, fmt.Errorf("remove xattr %q on inode %d: %w", k, ino, err)
			} else {
				r.mutated = true
			}
			changed = true
		}
	}
	if len(cur) > 0 {
		setKeys := make([]string, 0, len(cur))
		for k, v := range cur {
			if old, ok := prev[k]; !ok || !bytes.Equal(old, v) {
				setKeys = append(setKeys, k)
			}
		}
		slices.Sort(setKeys)
		for _, k := range setKeys {
			if r.batchWriter != nil {
				r.batchOps = append(r.batchOps, layer.TreeOp{
					Kind:       layer.TreeOpSetXattr,
					Target:     layer.BatchIno{Ino: ino},
					XattrName:  k,
					XattrValue: cur[k],
				})
			} else if err := r.upper.SetXattr(ctx, ino, k, cur[k]); err != nil {
				return false, fmt.Errorf("set xattr %q on inode %d: %w", k, ino, err)
			} else {
				r.mutated = true
			}
			changed = true
		}
	}
	return changed, nil
}

func attrDiffers(prev *ext4meta.ManifestEntry, cur *ParsedInode) bool {
	if prev == nil {
		return true
	}
	if prev.Attr.Mode != cur.Mode ||
		prev.Attr.UID != cur.UID ||
		prev.Attr.GID != cur.GID ||
		prev.Attr.Rdev != cur.Rdev {
		return true
	}
	if !prev.Attr.Atime.Equal(cur.Atime) ||
		!prev.Attr.Mtime.Equal(cur.Mtime) ||
		!prev.Attr.Ctime.Equal(cur.Ctime) {
		return true
	}
	return false
}

func maxPathDepth(paths []string) int {
	best := 0
	for _, p := range paths {
		if p == "/" {
			continue
		}
		if d := strings.Count(p, "/"); d > best {
			best = d
		}
	}
	return best
}
