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
	replayTempNamePrefix = ".bowl_replay_tmp_"
	maxDirDepth          = 4096
)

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
	dirChildren map[layer.Ino]map[string]layer.Ino
	dirParent   map[layer.Ino]layer.Ino
	inoKind     map[layer.Ino]layer.Kind
	inoLinks    map[layer.Ino][]upperLink
	stashed     map[layer.Ino]string
	stashNames  map[string]struct{}
	tmpSeq      int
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

	usedBytes, usedFiles := upper.CurrentUsage()
	deltaFiles := curFiles - prevFiles
	if maxFiles > 0 && deltaFiles > 0 && (usedFiles >= maxFiles || deltaFiles > maxFiles-usedFiles) {
		return fmt.Errorf("%w: files used=%d delta=%d max=%d", ErrQuotaExceeded, usedFiles, deltaFiles, maxFiles)
	}
	deltaBytes := curBytes - prevBytes
	if maxBytes > 0 && deltaBytes > 0 && (usedBytes >= maxBytes || deltaBytes > maxBytes-usedBytes) {
		return fmt.Errorf("%w: bytes used=%d delta=%d max=%d", ErrQuotaExceeded, usedBytes, deltaBytes, maxBytes)
	}
	return nil
}

type diffReplayer struct {
	upper          UpperWriter
	prevManifest   *ext4meta.BaseManifest
	prevByExt4     map[uint32]*ext4meta.ManifestEntry
	curFS          *ParsedFS
	snap           *FrozenSnapshot
	tracker        *upperTracker
	ext4ToLayer    map[uint32]layer.Ino
	reusedLayer    map[layer.Ino]uint32
	desiredSlots   map[layer.Ino]map[string]layer.Ino
	createdInos    map[layer.Ino]bool
	mutatedDirs    map[layer.Ino]bool
	contentWritten map[layer.Ino]bool
}

func ReplayDiffToUpper(
	ctx context.Context,
	upper UpperWriter,
	prevManifest *ext4meta.BaseManifest,
	snap *FrozenSnapshot,
) (*ext4meta.BaseManifest, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if upper == nil {
		return nil, fmt.Errorf("%w: upper must not be nil", ErrInvalidInput)
	}
	if snap == nil {
		return nil, fmt.Errorf("%w: snapshot must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	curFS, err := ReadFS(snap)
	if err != nil {
		return nil, err
	}
	if err := checkReplayQuota(upper, prevManifest, curFS); err != nil {
		return nil, err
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

	r.matchReusedInodes()
	r.buildDesiredSlots()
	if err := r.stashUnplacedReused(ctx); err != nil {
		return nil, err
	}
	if err := r.removeStaleEntries(ctx); err != nil {
		return nil, err
	}
	if err := r.reconcileTree(ctx); err != nil {
		return nil, err
	}

	allInodes := r.sortedInodes()
	if err := r.syncRegularFiles(ctx, allInodes); err != nil {
		return nil, err
	}
	if err := r.syncMetadata(ctx, allInodes); err != nil {
		return nil, err
	}
	return r.buildManifest(allInodes), nil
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
		if err := r.upper.Rename(ctx, src.parent, src.name, layer.RootIno, tmpName); err != nil {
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
			if err := r.upper.Rmdir(ctx, se.parent, se.name); err != nil {
				return fmt.Errorf("rmdir stale %q in dir %d: %w", se.name, se.parent, err)
			}
		} else {
			if err := r.upper.Unlink(ctx, se.parent, se.name); err != nil {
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
			if err := r.upper.Rename(ctx, layer.RootIno, tmpName, parentLayer, name); err != nil {
				return fmt.Errorf("unstash %q into dir %d: %w", name, parentLayer, err)
			}
			r.tracker.unstash(existingLayer, parentLayer, name)
			r.mutatedDirs[layer.RootIno] = true
			r.mutatedDirs[parentLayer] = true
			return nil
		}
		if _, err := r.upper.Link(ctx, parentLayer, name, existingLayer); err != nil {
			return fmt.Errorf("link %q in dir %d to inode %d: %w", name, parentLayer, existingLayer, err)
		}
		r.tracker.addLink(parentLayer, name, existingLayer, child.Kind)
		r.mutatedDirs[parentLayer] = true
		return nil
	}
	return r.createEntry(ctx, parentLayer, name, child)
}

func (r *diffReplayer) createEntry(ctx context.Context, parentLayer layer.Ino, name string, child *ParsedInode) error {
	meta := createMetaFromParsed(child)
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
	r.ext4ToLayer[child.Ext4Ino] = attr.Ino
	r.createdInos[attr.Ino] = true
	r.tracker.addLink(parentLayer, name, attr.Ino, child.Kind)
	r.mutatedDirs[parentLayer] = true
	return nil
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
		layerIno := r.ext4ToLayer[curIno.Ext4Ino]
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
		layerIno := r.ext4ToLayer[curIno.Ext4Ino]
		isNew := r.createdInos[layerIno]
		prev := r.prevManifestEntry(curIno.Ext4Ino, isNew)

		var prevXattrs map[string][]byte
		if prev != nil {
			prevXattrs = prev.Xattrs
		}
		xattrChanged, err := syncXattrs(ctx, r.upper, layerIno, prevXattrs, curIno.Xattrs)
		if err != nil {
			return err
		}

		needSetAttr := isNew || r.contentWritten[layerIno] || r.mutatedDirs[layerIno] || xattrChanged || attrDiffers(prev, curIno)
		if !needSetAttr {
			continue
		}
		if _, err := r.upper.SetAttr(ctx, layerIno, setAttrInputFromParsed(curIno)); err != nil {
			return fmt.Errorf("set attr inode %d: %w", layerIno, err)
		}
	}
	return nil
}

func (r *diffReplayer) buildManifest(allInodes []*ParsedInode) *ext4meta.BaseManifest {
	newEntries := make([]ext4meta.ManifestEntry, 0, len(allInodes))
	for _, curIno := range allInodes {
		layerIno := r.ext4ToLayer[curIno.Ext4Ino]

		var dirEntries []layer.DirEntry
		if curIno.Kind == layer.KindDir {
			dirEntries = make([]layer.DirEntry, len(curIno.Entries))
			for i, de := range curIno.Entries {
				dirEntries[i] = layer.DirEntry{
					Name: de.Name,
					Ino:  r.ext4ToLayer[de.Ext4Ino],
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
		if curIno.Kind == layer.KindRegular {
			ext4Leaves = slices.Clone(curIno.Leaves)
		}

		newEntries = append(newEntries, ext4meta.ManifestEntry{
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
			Entries:       dirEntries,
		})
	}
	return &ext4meta.BaseManifest{Entries: newEntries}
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

func syncXattrs(
	ctx context.Context,
	upper UpperWriter,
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
			if err := upper.RemoveXattr(ctx, ino, k); err != nil {
				return false, fmt.Errorf("remove xattr %q on inode %d: %w", k, ino, err)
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
			if err := upper.SetXattr(ctx, ino, k, cur[k]); err != nil {
				return false, fmt.Errorf("set xattr %q on inode %d: %w", k, ino, err)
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
