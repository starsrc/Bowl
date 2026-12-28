package ext4blk

import (
	"cmp"
	"fmt"
	"io"
	"slices"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const (
	incFallbackMinDirs   = 32
	incFallbackMinInodes = 128
)

type IncrementalFS struct {
	reader         io.ReaderAt
	blockSize      uint64
	FullFallback   bool
	FallbackReason string
	NoChanges      bool
	FullFS         *ParsedFS
	Updated       map[uint32]*ParsedInode
	Removed       map[uint32]struct{}
	DirtyDirs     map[uint32]struct{}
	DirtyDataInos map[uint32]struct{}

	prevByExt4      map[uint32]*ext4meta.ManifestEntry
	prevLayerToExt4 map[layer.Ino]uint32
	refCount        map[uint32]int
}

func (inc *IncrementalFS) BlockSize() uint64 {
	if inc == nil {
		return ext4meta.BlockSize
	}
	if inc.FullFS != nil {
		return inc.FullFS.blockSize
	}
	return inc.blockSize
}

func (inc *IncrementalFS) asFileReaderFS() *ParsedFS {
	if inc.FullFS != nil {
		return inc.FullFS
	}
	return &ParsedFS{
		reader:    inc.reader,
		blockSize: inc.blockSize,
	}
}

func ReadFSIncremental(snap *FrozenSnapshot, prev *ext4meta.BaseManifest) (*IncrementalFS, error) {
	if snap == nil {
		return nil, fmt.Errorf("%w: snapshot must not be nil", ErrInvalidInput)
	}
	if prev == nil || len(prev.Entries) == 0 || prev.FormatVersion < ext4meta.ManifestFormatV2 {
		return readFSFullFallback(snap, "manifest_missing_or_v1")
	}
	if snap.DirtyLBACount() == 0 {
		return &IncrementalFS{
			reader:    snap,
			blockSize: ext4meta.BlockSize,
			NoChanges: true,
		}, nil
	}

	er, err := openFSReader(snap)
	if err != nil {
		return nil, err
	}
	if er.blockSize != ext4meta.BlockSize || er.inodeSize <= 0 || er.blockSize%uint64(er.inodeSize) != 0 {
		return readFSFullFallback(snap, "unsupported_layout")
	}

	dirtyLBAs := snap.AppendDirtyLBAs(nil)
	if len(dirtyLBAs) == 0 {
		return &IncrementalFS{
			reader:    snap,
			blockSize: er.blockSize,
			NoChanges: true,
		}, nil
	}

	dirtyItableInos := collectDirtyItableInos(er, dirtyLBAs)

	prevByExt4 := make(map[uint32]*ext4meta.ManifestEntry, len(prev.Entries))
	prevLayerToExt4 := make(map[layer.Ino]uint32, len(prev.Entries))
	dirtyDirs := make(map[uint32]struct{})
	dirtyMetaInos := make(map[uint32]struct{})
	dirtyDataInos := make(map[uint32]struct{})

	prevDirCount := 0
	dirtyPrevInodeCount := 0
	for i := range prev.Entries {
		e := &prev.Entries[i]
		if e.Ext4Ino == 0 || e.Ext4Ino > er.inodesCount {
			return readFSFullFallback(snap, "invalid_manifest_inode")
		}
		if int((e.Ext4Ino-1)/er.inodesPerGroup) >= len(er.inodeTables) {
			return readFSFullFallback(snap, "invalid_manifest_inode")
		}
		prevByExt4[e.Ext4Ino] = e
		prevLayerToExt4[e.LayerIno] = e.Ext4Ino

		_, itableDirty := dirtyItableInos[e.Ext4Ino]
		if itableDirty {
			dirtyPrevInodeCount++
		}
		metaDirty := metaLBAsHitDirty(dirtyLBAs, e.MetaLBAs)

		switch e.Attr.Kind {
		case layer.KindDir:
			prevDirCount++
			if itableDirty || metaDirty || leavesHitDirty(dirtyLBAs, e.Ext4Leaves) {
				dirtyDirs[e.Ext4Ino] = struct{}{}
			}
		case layer.KindRegular:
			if metaDirty {
				dirtyMetaInos[e.Ext4Ino] = struct{}{}
			}
			if leavesHitDirty(dirtyLBAs, e.Ext4Leaves) {
				dirtyDataInos[e.Ext4Ino] = struct{}{}
			}
		case layer.KindSymlink:
			if metaDirty || leavesHitDirty(dirtyLBAs, e.Ext4Leaves) {
				dirtyMetaInos[e.Ext4Ino] = struct{}{}
			}
		default:
			if metaDirty {
				dirtyMetaInos[e.Ext4Ino] = struct{}{}
			}
		}
	}

	rootPrev := prevByExt4[ext4meta.RootIno]
	if rootPrev == nil || rootPrev.Attr.Kind != layer.KindDir {
		return readFSFullFallback(snap, "missing_root_inode")
	}

	if (prevDirCount >= incFallbackMinDirs && len(dirtyDirs) > prevDirCount/2) ||
		(len(prev.Entries) >= incFallbackMinInodes && dirtyPrevInodeCount > len(prev.Entries)/2) {
		return readFSFullFallback(snap, "dirty_ratio_exceeded")
	}

	if len(dirtyDirs) == 0 {
		return readIncrementalNoDirChanges(snap, er, prevByExt4, prevLayerToExt4, dirtyItableInos, dirtyMetaInos, dirtyDataInos)
	}

	return readIncrementalWithDirChanges(
		snap,
		er,
		prev,
		prevByExt4,
		prevLayerToExt4,
		dirtyItableInos,
		dirtyMetaInos,
		dirtyDirs,
		dirtyDataInos,
	)
}

func readFSFullFallback(snap *FrozenSnapshot, reason string) (*IncrementalFS, error) {
	full, err := ReadFS(snap)
	if err != nil {
		return nil, err
	}
	return &IncrementalFS{
		reader:         snap,
		blockSize:      full.blockSize,
		FullFallback:   true,
		FallbackReason: reason,
		FullFS:         full,
	}, nil
}

func readIncrementalNoDirChanges(
	snap *FrozenSnapshot,
	er *fsReader,
	prevByExt4 map[uint32]*ext4meta.ManifestEntry,
	prevLayerToExt4 map[layer.Ino]uint32,
	dirtyItableInos map[uint32]struct{},
	dirtyMetaInos map[uint32]struct{},
	dirtyDataInos map[uint32]struct{},
) (*IncrementalFS, error) {
	updated := make(map[uint32]*ParsedInode, len(dirtyDataInos)+len(dirtyMetaInos))

	reread := func(ino uint32) (bool, error) {
		if _, done := updated[ino]; done {
			return false, nil
		}
		pe := prevByExt4[ino]
		if pe == nil {
			return false, nil
		}
		cur, err := er.readInode(ino)
		if err != nil {
			return false, err
		}
		if cur.Kind != pe.Attr.Kind {
			return true, nil
		}
		if cur.Kind == layer.KindSymlink && cur.SymlinkTarget != pe.SymlinkTarget {
			return true, nil
		}
		updated[ino] = cur
		return false, nil
	}

	for ino := range dirtyItableInos {
		needFallback, err := reread(ino)
		if err != nil {
			return nil, err
		}
		if needFallback {
			return readFSFullFallback(snap, "kind_or_symlink_changed")
		}
	}
	for ino := range dirtyMetaInos {
		needFallback, err := reread(ino)
		if err != nil {
			return nil, err
		}
		if needFallback {
			return readFSFullFallback(snap, "kind_or_symlink_changed")
		}
	}
	for ino := range dirtyDataInos {
		if _, done := updated[ino]; !done {
			updated[ino] = parsedInodeFromManifest(prevByExt4[ino], prevLayerToExt4)
		}
	}

	return &IncrementalFS{
		reader:          snap,
		blockSize:       er.blockSize,
		Updated:         updated,
		DirtyDataInos:   dirtyDataInos,
		prevByExt4:      prevByExt4,
		prevLayerToExt4: prevLayerToExt4,
	}, nil
}

func readIncrementalWithDirChanges(
	snap *FrozenSnapshot,
	er *fsReader,
	prev *ext4meta.BaseManifest,
	prevByExt4 map[uint32]*ext4meta.ManifestEntry,
	prevLayerToExt4 map[layer.Ino]uint32,
	dirtyItableInos map[uint32]struct{},
	dirtyMetaInos map[uint32]struct{},
	dirtyDirs map[uint32]struct{},
	dirtyDataInos map[uint32]struct{},
) (*IncrementalFS, error) {
	refCount := make(map[uint32]int, len(prev.Entries))
	refCount[ext4meta.RootIno] = 1
	for i := range prev.Entries {
		e := &prev.Entries[i]
		if e.Attr.Kind != layer.KindDir {
			continue
		}
		for _, de := range e.Entries {
			if childExt4, ok := prevLayerToExt4[de.Ino]; ok {
				refCount[childExt4]++
			}
		}
	}

	pendingDirs := make([]uint32, 0, len(dirtyDirs))
	queuedDirs := make(map[uint32]bool, len(dirtyDirs))
	for d := range dirtyDirs {
		pendingDirs = append(pendingDirs, d)
		queuedDirs[d] = true
	}
	slices.Sort(pendingDirs)

	newDirs := make(map[uint32]*ParsedInode, len(dirtyDirs))
	rawDirChildren := make(map[uint32][]ext4meta.RawDirEntry, len(dirtyDirs))
	reusedAsNonDir := make(map[uint32]*ParsedInode)
	newInodes := make(map[uint32]*ParsedInode)
	deferredDirErr := make(map[uint32]error)
	zeroLinkDirs := make(map[uint32]bool)

	for len(pendingDirs) > 0 {
		d := pendingDirs[0]
		pendingDirs = pendingDirs[1:]

		var oldCounts map[uint32]int
		if pe := prevByExt4[d]; pe != nil && pe.Attr.Kind == layer.KindDir {
			oldCounts = make(map[uint32]int, len(pe.Entries))
			for _, de := range pe.Entries {
				if childExt4, ok := prevLayerToExt4[de.Ino]; ok {
					oldCounts[childExt4]++
				}
			}
		}

		var newCounts map[uint32]int
		var cleaned []ext4meta.RawDirEntry

		raw, err := er.readRawInode(d)
		switch {
		case err != nil:
			if d == ext4meta.RootIno {
				return nil, err
			}
			deferredDirErr[d] = err
		case d != ext4meta.RootIno && (raw.Mode == 0 || ext4meta.ModeToLayerKind(raw.Mode) == 0):
			deferredDirErr[d] = fmt.Errorf("%w: inode %d has unsupported mode 0x%04x", ErrInvalidFormat, d, raw.Mode)
		case d != ext4meta.RootIno && raw.LinksCount == 0:
			zeroLinkDirs[d] = true
		default:
			cur, err := er.decodeParsedInode(d, raw)
			if err != nil {
				if d == ext4meta.RootIno {
					return nil, err
				}
				deferredDirErr[d] = err
			} else if cur.Kind != layer.KindDir {
				if d == ext4meta.RootIno {
					return nil, fmt.Errorf("%w: root inode is not a directory", ErrInvalidFormat)
				}
				reusedAsNonDir[d] = cur
			} else {
				cleaned, err = er.readCleanedDirEntries(cur)
				if err != nil {
					if d == ext4meta.RootIno {
						return nil, err
					}
					deferredDirErr[d] = err
				} else {
					newDirs[d] = cur
					rawDirChildren[d] = cleaned
					newCounts = make(map[uint32]int, len(cleaned))
					for _, re := range cleaned {
						newCounts[re.Inode]++
					}
				}
			}
		}

		for c, oldN := range oldCounts {
			refCount[c] += newCounts[c] - oldN
		}
		for c, newN := range newCounts {
			if _, hadOld := oldCounts[c]; !hadOld {
				refCount[c] += newN
			}
		}

		for _, re := range cleaned {
			c := re.Inode
			if queuedDirs[c] {
				continue
			}
			pe := prevByExt4[c]
			_, itableDirty := dirtyItableInos[c]
			needInspect := pe == nil || (itableDirty && pe.Attr.Kind != layer.KindDir)
			if !needInspect || newInodes[c] != nil {
				continue
			}
			childIno, err := er.readInode(c)
			if err != nil {
				if d == ext4meta.RootIno {
					return nil, err
				}
				if _, exists := deferredDirErr[d]; !exists {
					deferredDirErr[d] = err
				}
				continue
			}
			newInodes[c] = childIno
			if childIno.Kind == layer.KindDir {
				dirtyDirs[c] = struct{}{}
				queuedDirs[c] = true
				pendingDirs = append(pendingDirs, c)
			}
		}
	}

	var deadQueue []uint32
	for ino, cnt := range refCount {
		if cnt <= 0 && ino != ext4meta.RootIno {
			deadQueue = append(deadQueue, ino)
		}
	}
	removed := make(map[uint32]struct{})
	cascaded := make(map[uint32]bool, len(deadQueue))
	for len(deadQueue) > 0 {
		u := deadQueue[0]
		deadQueue = deadQueue[1:]
		if cascaded[u] {
			continue
		}
		cascaded[u] = true
		if prevByExt4[u] != nil {
			removed[u] = struct{}{}
		}
		if queuedDirs[u] {
			for _, re := range rawDirChildren[u] {
				c := re.Inode
				refCount[c]--
				if refCount[c] == 0 && c != ext4meta.RootIno && !cascaded[c] {
					deadQueue = append(deadQueue, c)
				}
			}
			continue
		}
		if pe := prevByExt4[u]; pe != nil && pe.Attr.Kind == layer.KindDir {
			for _, de := range pe.Entries {
				c, ok := prevLayerToExt4[de.Ino]
				if !ok {
					continue
				}
				refCount[c]--
				if refCount[c] == 0 && c != ext4meta.RootIno && !cascaded[c] {
					deadQueue = append(deadQueue, c)
				}
			}
		}
	}

	for d := range zeroLinkDirs {
		if refCount[d] > 0 {
			return readFSFullFallback(snap, "zero_link_dir_referenced")
		}
	}
	for d, err := range deferredDirErr {
		if refCount[d] > 0 {
			return nil, err
		}
	}

	for d := range dirtyDirs {
		if refCount[d] <= 0 || newDirs[d] == nil {
			delete(dirtyDirs, d)
		}
	}
	for ino := range dirtyDataInos {
		if refCount[ino] <= 0 {
			delete(dirtyDataInos, ino)
		}
	}

	updated := make(map[uint32]*ParsedInode, len(newDirs)+len(newInodes)+len(dirtyDataInos))
	for d, cur := range newDirs {
		if refCount[d] > 0 {
			updated[d] = cur
		}
	}
	for ino, cur := range reusedAsNonDir {
		if refCount[ino] > 0 {
			updated[ino] = cur
		}
	}
	for ino, cur := range newInodes {
		if refCount[ino] > 0 && updated[ino] == nil {
			updated[ino] = cur
		}
	}

	rereadSurviving := func(ino uint32) (bool, error) {
		if refCount[ino] <= 0 || updated[ino] != nil {
			return false, nil
		}
		cur, err := er.readInode(ino)
		if err != nil {
			return false, err
		}
		if cur.Kind == layer.KindDir {
			return true, nil
		}
		updated[ino] = cur
		return false, nil
	}

	for ino := range dirtyItableInos {
		needFallback, err := rereadSurviving(ino)
		if err != nil {
			return nil, err
		}
		if needFallback {
			return readFSFullFallback(snap, "dir_inode_reused")
		}
	}
	for ino := range dirtyMetaInos {
		needFallback, err := rereadSurviving(ino)
		if err != nil {
			return nil, err
		}
		if needFallback {
			return readFSFullFallback(snap, "dir_inode_reused")
		}
	}
	for ino := range dirtyDataInos {
		if refCount[ino] > 0 && updated[ino] == nil {
			updated[ino] = parsedInodeFromManifest(prevByExt4[ino], prevLayerToExt4)
		}
	}

	for ino, cur := range updated {
		pe := prevByExt4[ino]
		if pe == nil {
			continue
		}
		if cur.Kind != pe.Attr.Kind ||
			(cur.Kind == layer.KindSymlink && cur.SymlinkTarget != pe.SymlinkTarget) {
			if !allPrevParentsDirty(prev, prevLayerToExt4, ino, dirtyDirs) {
				return readFSFullFallback(snap, "kind_or_symlink_changed")
			}
		}
	}

	for d := range dirtyDirs {
		cur := updated[d]
		rawChildren := rawDirChildren[d]
		entries := make([]ParsedDirEntry, 0, len(rawChildren))
		for _, re := range rawChildren {
			var kind layer.Kind
			if childCur, ok := updated[re.Inode]; ok {
				kind = childCur.Kind
			} else if childPrev := prevByExt4[re.Inode]; childPrev != nil {
				kind = childPrev.Attr.Kind
			} else {
				return nil, fmt.Errorf("%w: missing inode %d referenced by dir %d", ErrInvalidFormat, re.Inode, d)
			}
			entries = append(entries, ParsedDirEntry{
				Name:    re.Name,
				Ext4Ino: re.Inode,
				Kind:    kind,
			})
		}
		cur.Entries = entries
	}

	return &IncrementalFS{
		reader:          snap,
		blockSize:       er.blockSize,
		Updated:         updated,
		Removed:         removed,
		DirtyDirs:       dirtyDirs,
		DirtyDataInos:   dirtyDataInos,
		prevByExt4:      prevByExt4,
		prevLayerToExt4: prevLayerToExt4,
		refCount:        refCount,
	}, nil
}

func (er *fsReader) readCleanedDirEntries(dir *ParsedInode) ([]ext4meta.RawDirEntry, error) {
	rawEntries, err := er.readDirEntries(dir)
	if err != nil {
		return nil, err
	}
	entries := make([]ext4meta.RawDirEntry, 0, len(rawEntries))
	seenNames := make(map[string]bool, len(rawEntries))
	for _, rawEntry := range rawEntries {
		if rawEntry.Name == "." || rawEntry.Name == ".." {
			continue
		}
		if err := validateEntryName(rawEntry.Name); err != nil {
			return nil, err
		}
		if seenNames[rawEntry.Name] {
			continue
		}
		seenNames[rawEntry.Name] = true
		entries = append(entries, rawEntry)
	}
	slices.SortFunc(entries, func(a, b ext4meta.RawDirEntry) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return entries, nil
}

func collectDirtyItableInos(er *fsReader, dirtyLBAs []uint64) map[uint32]struct{} {
	inodesPerBlock := uint32(er.blockSize / uint64(er.inodeSize))
	itableBlocks := uint64((er.inodesPerGroup + inodesPerBlock - 1) / inodesPerBlock)
	out := make(map[uint32]struct{})
	for g, startLBA := range er.inodeTables {
		endLBA := startLBA + itableBlocks
		idx, _ := slices.BinarySearch(dirtyLBAs, startLBA)
		groupMaxIno := min(uint32(g+1)*er.inodesPerGroup, er.inodesCount)
		for idx < len(dirtyLBAs) && dirtyLBAs[idx] < endLBA {
			blkOff := dirtyLBAs[idx] - startLBA
			firstIno := uint32(g)*er.inodesPerGroup + uint32(blkOff)*inodesPerBlock + 1
			for k := range inodesPerBlock {
				ino := firstIno + k
				if ino > groupMaxIno {
					break
				}
				out[ino] = struct{}{}
			}
			idx++
		}
	}
	return out
}

func hasDirtyLBA(dirtyLBAs []uint64, lba uint64) bool {
	_, ok := slices.BinarySearch(dirtyLBAs, lba)
	return ok
}

func hasDirtyLBARange(dirtyLBAs []uint64, startLBA, count uint64) bool {
	if count == 0 || len(dirtyLBAs) == 0 {
		return false
	}
	idx, _ := slices.BinarySearch(dirtyLBAs, startLBA)
	if idx >= len(dirtyLBAs) {
		return false
	}
	return dirtyLBAs[idx]-startLBA < count
}

func leavesHitDirty(dirtyLBAs []uint64, leaves []ext4meta.ExtentLeaf) bool {
	for _, lf := range leaves {
		if lf.Length > 0 && hasDirtyLBARange(dirtyLBAs, lf.PhysicalBlock, uint64(lf.Length)) {
			return true
		}
	}
	return false
}

func metaLBAsHitDirty(dirtyLBAs []uint64, metaLBAs []uint64) bool {
	for _, lba := range metaLBAs {
		if hasDirtyLBA(dirtyLBAs, lba) {
			return true
		}
	}
	return false
}

func allPrevParentsDirty(
	prev *ext4meta.BaseManifest,
	prevLayerToExt4 map[layer.Ino]uint32,
	targetExt4 uint32,
	dirtyDirs map[uint32]struct{},
) bool {
	for i := range prev.Entries {
		e := &prev.Entries[i]
		if e.Attr.Kind != layer.KindDir {
			continue
		}
		if _, isDirty := dirtyDirs[e.Ext4Ino]; isDirty {
			continue
		}
		for _, de := range e.Entries {
			if prevLayerToExt4[de.Ino] == targetExt4 {
				return false
			}
		}
	}
	return true
}

func parsedInodeFromManifest(e *ext4meta.ManifestEntry, prevLayerToExt4 map[layer.Ino]uint32) *ParsedInode {
	var entries []ParsedDirEntry
	if e.Attr.Kind == layer.KindDir && len(e.Entries) > 0 {
		entries = make([]ParsedDirEntry, 0, len(e.Entries))
		for _, de := range e.Entries {
			if childExt4, ok := prevLayerToExt4[de.Ino]; ok {
				entries = append(entries, ParsedDirEntry{
					Name:    de.Name,
					Ext4Ino: childExt4,
					Kind:    de.Kind,
				})
			}
		}
	}
	return &ParsedInode{
		Ext4Ino:       e.Ext4Ino,
		Kind:          e.Attr.Kind,
		Mode:          e.Attr.Mode,
		UID:           e.Attr.UID,
		GID:           e.Attr.GID,
		Nlink:         e.Attr.Nlink,
		Size:          e.Attr.Size,
		Rdev:          e.Attr.Rdev,
		Atime:         e.Attr.Atime,
		Mtime:         e.Attr.Mtime,
		Ctime:         e.Attr.Ctime,
		SymlinkTarget: e.SymlinkTarget,
		Xattrs:        e.Xattrs,
		Leaves:        e.Ext4Leaves,
		MetaLBAs:      e.MetaLBAs,
		Entries:       entries,
	}
}
