package ext4blk

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const (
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

type UpperWriter interface {
	CreateFile(ctx context.Context, dirIno fstree.Ino, name string, meta fstree.CreateMeta) (fstree.Attr, error)
	Mkdir(ctx context.Context, dirIno fstree.Ino, name string, meta fstree.CreateMeta) (fstree.Attr, error)
	Symlink(ctx context.Context, dirIno fstree.Ino, name, target string, meta fstree.CreateMeta) (fstree.Attr, error)
	Mknod(ctx context.Context, dirIno fstree.Ino, name string, kind fstree.Kind, meta fstree.CreateMeta) (fstree.Attr, error)
	Link(ctx context.Context, dirIno fstree.Ino, name string, targetIno fstree.Ino) (fstree.Attr, error)
	Unlink(ctx context.Context, dirIno fstree.Ino, name string) error
	Rmdir(ctx context.Context, dirIno fstree.Ino, name string) error
	Rename(ctx context.Context, oldDirIno fstree.Ino, oldName string, newDirIno fstree.Ino, newName string) error
	WriteFilesBatch(ctx context.Context, writes []fstree.FileDataWrite) error
	SetAttr(ctx context.Context, ino fstree.Ino, in fstree.SetAttrInput) (fstree.Attr, error)
	SetXattr(ctx context.Context, ino fstree.Ino, name string, value []byte) error
	RemoveXattr(ctx context.Context, ino fstree.Ino, name string) error
	QuotaLimits() (maxBytes, maxFiles int64)
	CurrentUsage() (usedBytes, usedFiles int64)
}

type diffReplayer struct {
	upper                UpperWriter
	batchWriter          TreeBatchUpperWriter
	batchOps             []fstree.TreeOp
	nextTempID           uint32
	prevManifest         *ext4meta.BaseManifest
	prevByExt4           map[uint32]*ext4meta.ManifestEntry
	curFS                *ParsedFS
	inc                  *IncrementalFS
	snap                 *FrozenSnapshot
	tracker              *upperTracker
	ext4ToLayer          map[uint32]fstree.Ino
	reusedLayer          map[fstree.Ino]uint32
	desiredSlots         map[fstree.Ino]map[string]fstree.Ino
	affectedDesiredCount map[uint32]int
	createdInos          map[fstree.Ino]bool
	mutatedDirs          map[fstree.Ino]bool
	contentWritten       map[fstree.Ino]bool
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
		ext4ToLayer:    make(map[uint32]fstree.Ino, len(curFS.ByExt4Ino)),
		reusedLayer:    make(map[fstree.Ino]uint32, len(curFS.ByExt4Ino)),
		desiredSlots:   make(map[fstree.Ino]map[string]fstree.Ino),
		createdInos:    make(map[fstree.Ino]bool),
		mutatedDirs:    make(map[fstree.Ino]bool),
		contentWritten: make(map[fstree.Ino]bool),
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

func (r *diffReplayer) layerInoOf(ext4Ino uint32) fstree.Ino {
	if lino, ok := r.ext4ToLayer[ext4Ino]; ok {
		return lino
	}
	if prev := r.prevByExt4[ext4Ino]; prev != nil {
		return prev.TreeIno
	}
	return 0
}

func (r *diffReplayer) matchReusedInodes() {
	r.ext4ToLayer[ext4meta.RootIno] = fstree.RootIno
	r.reusedLayer[fstree.RootIno] = ext4meta.RootIno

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
		if curIno.Kind == fstree.KindSymlink && prev.SymlinkTarget != curIno.SymlinkTarget {
			continue
		}
		if len(r.tracker.inoLinks[prev.TreeIno]) == 0 {
			continue
		}
		r.ext4ToLayer[ext4Ino] = prev.TreeIno
		r.reusedLayer[prev.TreeIno] = ext4Ino
	}
}

func (r *diffReplayer) buildDesiredSlots() {
	for ext4Ino, parentLayer := range r.ext4ToLayer {
		curDir := r.curFS.ByExt4Ino[ext4Ino]
		if curDir == nil || curDir.Kind != fstree.KindDir {
			continue
		}
		slotMap := make(map[string]fstree.Ino, len(curDir.Entries))
		for _, de := range curDir.Entries {
			if childLayer, ok := r.ext4ToLayer[de.Ext4Ino]; ok {
				slotMap[de.Name] = childLayer
			}
		}
		r.desiredSlots[parentLayer] = slotMap
	}
}

func (r *diffReplayer) isDesiredSlot(parent fstree.Ino, name string, child fstree.Ino) bool {
	m, ok := r.desiredSlots[parent]
	if !ok {
		return false
	}
	want, ok := m[name]
	return ok && want == child
}

func (r *diffReplayer) stashUnplacedReused(ctx context.Context) error {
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

type staleEntry struct {
	parent fstree.Ino
	name   string
	child  fstree.Ino
	kind   fstree.Kind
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
		aDir := a.kind == fstree.KindDir
		bDir := b.kind == fstree.KindDir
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
		if se.kind == fstree.KindDir {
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
			if child.Kind == fstree.KindDir && !visitedDirs[child.Ext4Ino] {
				visitedDirs[child.Ext4Ino] = true
				queue = append(queue, child)
			}
		}
	}
	return nil
}

func (r *diffReplayer) placeDirEntry(ctx context.Context, parentLayer fstree.Ino, name string, child *ParsedInode) error {
	if curChild, exists := r.tracker.dirChildren[parentLayer][name]; exists {
		if curChild != r.ext4ToLayer[child.Ext4Ino] {
			return fmt.Errorf("%w: unexpected existing entry %q in dir %d", ErrInvalidFormat, name, parentLayer)
		}
		return nil
	}
	if existingLayer, placed := r.ext4ToLayer[child.Ext4Ino]; placed {
		if tmpName, isStashed := r.tracker.stashedName(existingLayer); isStashed {
			if err := r.renameOp(ctx, fstree.RootIno, tmpName, parentLayer, name); err != nil {
				return fmt.Errorf("unstash %q into dir %d: %w", name, parentLayer, err)
			}
			r.tracker.unstash(existingLayer, parentLayer, name)
			r.mutatedDirs[fstree.RootIno] = true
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
	var batchWrites []fstree.FileDataWrite
	for _, curIno := range allInodes {
		if curIno.Kind != fstree.KindRegular {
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
		r.batchOps = append(r.batchOps, fstree.TreeOp{
			Kind:    fstree.TreeOpSetAttr,
			Target:  fstree.BatchIno{Ino: layerIno},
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

	var dirEntries []fstree.DirEntry
	if curIno.Kind == fstree.KindDir {
		dirEntries = make([]fstree.DirEntry, len(curIno.Entries))
		for i, de := range curIno.Entries {
			dirEntries[i] = fstree.DirEntry{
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
	if len(curIno.Leaves) > 0 && (curIno.Kind == fstree.KindRegular || curIno.Kind == fstree.KindDir || curIno.Kind == fstree.KindSymlink) {
		ext4Leaves = slices.Clone(curIno.Leaves)
	}

	var metaLBAs []uint64
	if len(curIno.MetaLBAs) > 0 {
		metaLBAs = slices.Clone(curIno.MetaLBAs)
	}

	return ext4meta.ManifestEntry{
		Ext4Ino:  curIno.Ext4Ino,
		TreeIno: layerIno,
		Attr: fstree.Attr{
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

func createMetaFromParsed(ino *ParsedInode) fstree.CreateMeta {
	atime := ino.Atime
	mtime := ino.Mtime
	ctime := ino.Ctime
	return fstree.CreateMeta{
		Mode:  ino.Mode,
		UID:   ino.UID,
		GID:   ino.GID,
		Rdev:  ino.Rdev,
		Atime: &atime,
		Mtime: &mtime,
		Ctime: &ctime,
	}
}

func setAttrInputFromParsed(ino *ParsedInode) fstree.SetAttrInput {
	mode := ino.Mode
	uid := ino.UID
	gid := ino.GID
	rdev := ino.Rdev
	atime := ino.Atime
	mtime := ino.Mtime
	ctime := ino.Ctime
	in := fstree.SetAttrInput{
		Mode:  &mode,
		UID:   &uid,
		GID:   &gid,
		Atime: &atime,
		Mtime: &mtime,
		Ctime: &ctime,
	}
	if ino.Kind == fstree.KindChar || ino.Kind == fstree.KindBlock {
		in.Rdev = &rdev
	}
	return in
}

func (r *diffReplayer) syncXattrs(
	ctx context.Context,
	ino fstree.Ino,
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
				r.batchOps = append(r.batchOps, fstree.TreeOp{
					Kind:      fstree.TreeOpRemoveXattr,
					Target:    fstree.BatchIno{Ino: ino},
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
				r.batchOps = append(r.batchOps, fstree.TreeOp{
					Kind:       fstree.TreeOpSetXattr,
					Target:     fstree.BatchIno{Ino: ino},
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
