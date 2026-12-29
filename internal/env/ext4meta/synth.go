package ext4meta

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
)

const (
	defaultVolumeName = "bowl-env"
	minInodeHeadroom  = 1024
	minBlockHeadroom  = 4096
)

type groupState struct {
	idx             uint32
	startLBA        uint64
	blockBitmapLBA  uint64
	inodeBitmapLBA  uint64
	inodeTableLBA   uint64
	nextFreeOffset  uint32
	freeBlocksCount uint16
	freeInodesCount uint16
	usedDirsCount   uint16
	blockBitmap     []byte
	inodeBitmap     []byte
}

func (g *groupState) markBlockUsed(offset uint32) {
	g.blockBitmap[offset/8] |= 1 << (offset % 8)
}

type fsGeometry struct {
	numGroups      uint64
	inodesPerGroup uint32
	itableBlocks   uint32
	gdtBlocks      uint32
	totalBlocks    uint64
	totalInodes    uint64
}

type synthesizer struct {
	groups         []groupState
	allocGroup     int
	inodesPerGroup uint32
	metaBlocks     map[uint64][]byte
	dataRuns       []DataRun
}

func newSynthesizer(geom fsGeometry) (*synthesizer, error) {
	s := &synthesizer{
		groups:         make([]groupState, geom.numGroups),
		inodesPerGroup: geom.inodesPerGroup,
		metaBlocks:     make(map[uint64][]byte),
	}

	for g := range geom.numGroups {
		startLBA := g * uint64(BlocksPerGroup)
		var metaOff uint32
		if hasSuper(uint32(g)) {
			metaOff = 1 + geom.gdtBlocks
		}
		blkBitmapOff := metaOff
		inoBitmapOff := metaOff + 1
		itableOff := metaOff + 2
		firstDataOff := itableOff + geom.itableBlocks

		gs := groupState{
			idx:             uint32(g),
			startLBA:        startLBA,
			blockBitmapLBA:  startLBA + uint64(blkBitmapOff),
			inodeBitmapLBA:  startLBA + uint64(inoBitmapOff),
			inodeTableLBA:   startLBA + uint64(itableOff),
			nextFreeOffset:  firstDataOff,
			freeBlocksCount: uint16(BlocksPerGroup - firstDataOff),
			freeInodesCount: uint16(geom.inodesPerGroup),
			blockBitmap:     make([]byte, BlockSize),
			inodeBitmap:     make([]byte, BlockSize),
		}
		for off := range firstDataOff {
			gs.markBlockUsed(off)
		}
		for b := geom.inodesPerGroup / 8; b < BlockSize; b++ {
			gs.inodeBitmap[b] = 0xFF
		}
		s.groups[g] = gs
	}

	for r := uint32(1); r < firstIno; r++ {
		if err := s.markInodeUsed(r); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *synthesizer) metaBlock(lba uint64) []byte {
	blk, ok := s.metaBlocks[lba]
	if !ok {
		blk = make([]byte, BlockSize)
		s.metaBlocks[lba] = blk
	}
	return blk
}

func (s *synthesizer) markInodeUsed(ext4Ino uint32) error {
	if ext4Ino == 0 {
		return fmt.Errorf("%w: invalid ext4 inode 0", ErrInvalidFormat)
	}
	gIdx := (ext4Ino - 1) / s.inodesPerGroup
	local := (ext4Ino - 1) % s.inodesPerGroup
	if int(gIdx) >= len(s.groups) {
		return fmt.Errorf("%w: inode %d exceeds total groups", ErrInvalidFormat, ext4Ino)
	}
	g := &s.groups[gIdx]
	byteIdx := local / 8
	bit := byte(1 << (local % 8))
	if g.inodeBitmap[byteIdx]&bit == 0 {
		g.inodeBitmap[byteIdx] |= bit
		g.freeInodesCount--
	}
	return nil
}

func (s *synthesizer) allocBlockRuns(count uint32) ([]blockMapping, error) {
	if count == 0 {
		return nil, nil
	}
	var out []blockMapping
	remaining := count
	var logicalOff uint32
	for remaining > 0 {
		for s.allocGroup < len(s.groups) && s.groups[s.allocGroup].freeBlocksCount == 0 {
			s.allocGroup++
		}
		if s.allocGroup >= len(s.groups) {
			return nil, fmt.Errorf("%w: out of ext4 blocks during synthesis", ErrInvalidFormat)
		}
		g := &s.groups[s.allocGroup]
		take := min(remaining, uint32(g.freeBlocksCount))
		startOff := g.nextFreeOffset
		startLBA := g.startLBA + uint64(startOff)
		for i := range take {
			g.markBlockUsed(startOff + i)
		}
		g.nextFreeOffset += take
		g.freeBlocksCount -= uint16(take)
		out = append(out, blockMapping{
			logicalStart:  logicalOff,
			physicalStart: startLBA,
			count:         take,
		})
		logicalOff += take
		remaining -= take
	}
	return out, nil
}

func (s *synthesizer) allocSingleMetaBlock() (uint64, []byte, error) {
	runs, err := s.allocBlockRuns(1)
	if err != nil {
		return 0, nil, err
	}
	lba := runs[0].physicalStart
	return lba, s.metaBlock(lba), nil
}

func (s *synthesizer) allocAndWriteBlocks(blocks [][]byte) ([]ExtentLeaf, uint64, error) {
	mappings, err := s.allocBlockRuns(uint32(len(blocks)))
	if err != nil {
		return nil, 0, err
	}
	leaves := make([]ExtentLeaf, 0, len(mappings))
	var allocated uint64
	blkIdx := 0
	for _, m := range mappings {
		for i := range m.count {
			copy(s.metaBlock(m.physicalStart+uint64(i)), blocks[blkIdx])
			blkIdx++
		}
		leaves = append(leaves, ExtentLeaf{
			LogicalBlock:  m.logicalStart,
			Length:        uint16(m.count),
			PhysicalBlock: m.physicalStart,
		})
		allocated += uint64(m.count)
	}
	return leaves, allocated, nil
}

func Synthesize(inodes []InputInode, requestedDiskSize int64) (*Bundle, error) {
	if len(inodes) == 0 {
		return nil, fmt.Errorf("%w: empty inode list", ErrInvalidFormat)
	}
	if requestedDiskSize < 0 {
		return nil, fmt.Errorf("%w: negative disk size %d", ErrInvalidFormat, requestedDiskSize)
	}

	sorted, idxByIno, inputToExt4, nextExt4Ino, err := indexInodes(inodes)
	if err != nil {
		return nil, err
	}

	cleanDirs, linkCounts, err := collectDirsAndLinks(sorted, idxByIno)
	if err != nil {
		return nil, err
	}

	highestExt4Ino := uint64(firstIno - 1)
	if len(sorted) > 1 {
		highestExt4Ino = uint64(nextExt4Ino - 1)
	}
	geom, err := planFSGeometry(sorted, cleanDirs, highestExt4Ino, requestedDiskSize)
	if err != nil {
		return nil, err
	}

	s, err := newSynthesizer(geom)
	if err != nil {
		return nil, err
	}

	hasAnyXattr := false
	for _, ino := range sorted {
		usedXattr, err := s.synthesizeInode(ino, inputToExt4, cleanDirs, linkCounts)
		if err != nil {
			return nil, err
		}
		if usedXattr {
			hasAnyXattr = true
		}
	}

	rootInode := sorted[idxByIno[InputRootIno]]
	return s.finalize(geom, rootInode, sorted, hasAnyXattr)
}

func indexInodes(inodes []InputInode) (
	sorted []InputInode,
	idxByIno map[Ino]int,
	inputToExt4 map[Ino]uint32,
	nextExt4Ino uint32,
	err error,
) {
	sorted = slices.Clone(inodes)
	slices.SortFunc(sorted, func(a, b InputInode) int {
		return cmp.Compare(a.Ino, b.Ino)
	})

	idxByIno = make(map[Ino]int, len(sorted))
	inputToExt4 = make(map[Ino]uint32, len(sorted))
	nextExt4Ino = firstIno
	hasRoot := false

	for i, ino := range sorted {
		if ino.Ino == 0 {
			return nil, nil, nil, 0, fmt.Errorf("%w: inode with zero ino", ErrInvalidFormat)
		}
		if _, dup := idxByIno[ino.Ino]; dup {
			return nil, nil, nil, 0, fmt.Errorf("%w: duplicate input inode %d", ErrInvalidFormat, ino.Ino)
		}
		idxByIno[ino.Ino] = i
		if ino.Ino == InputRootIno {
			if ino.Kind != KindDir {
				return nil, nil, nil, 0, fmt.Errorf("%w: root inode must be directory", ErrInvalidFormat)
			}
			inputToExt4[ino.Ino] = RootIno
			hasRoot = true
			continue
		}
		if nextExt4Ino == math.MaxUint32 {
			return nil, nil, nil, 0, fmt.Errorf("%w: inode count exceeds uint32", ErrInvalidFormat)
		}
		inputToExt4[ino.Ino] = nextExt4Ino
		nextExt4Ino++
	}
	if !hasRoot {
		return nil, nil, nil, 0, fmt.Errorf("%w: missing root inode %d", ErrInvalidFormat, InputRootIno)
	}
	return sorted, idxByIno, inputToExt4, nextExt4Ino, nil
}

func collectDirsAndLinks(sorted []InputInode, idxByIno map[Ino]int) (
	map[Ino][]DirEntry,
	map[Ino]uint32,
	error,
) {
	cleanDirs := make(map[Ino][]DirEntry)
	linkCounts := make(map[Ino]uint32, len(sorted))
	linkCounts[InputRootIno] = 2

	for _, ino := range sorted {
		if ino.Kind != KindDir {
			continue
		}
		entries := make([]DirEntry, 0, len(ino.Entries))
		for _, e := range ino.Entries {
			if e.Name == "" || e.Name == "." || e.Name == ".." {
				continue
			}
			childIdx, ok := idxByIno[e.Ino]
			if !ok {
				return nil, nil, fmt.Errorf("%w: dir %d references missing child inode %d", ErrInvalidFormat, ino.Ino, e.Ino)
			}
			child := sorted[childIdx]
			if e.Kind == 0 {
				e.Kind = child.Kind
			}
			entries = append(entries, e)
			if child.Kind == KindDir {
				linkCounts[ino.Ino]++
				linkCounts[child.Ino] += 2
			} else {
				linkCounts[child.Ino]++
			}
		}
		slices.SortFunc(entries, func(a, b DirEntry) int {
			return cmp.Compare(a.Name, b.Name)
		})
		cleanDirs[ino.Ino] = entries
	}
	return cleanDirs, linkCounts, nil
}

func planFSGeometry(
	sorted []InputInode,
	cleanDirs map[Ino][]DirEntry,
	highestExt4Ino uint64,
	requestedDiskSize int64,
) (fsGeometry, error) {
	var estimatedContentBlocks uint64
	for _, ino := range sorted {
		xitems := extractXattrs(ino.Xattrs)
		if len(xitems) > 0 && !xattrsFitInline(xitems) {
			estimatedContentBlocks++
		}
		switch ino.Kind {
		case KindDir:
			dirBlks := estimateDirBlocks(cleanDirs[ino.Ino])
			estimatedContentBlocks += dirBlks + estimateExtentOverhead(dirBlks)
		case KindRegular:
			runs := mergeLogicalBlockRuns(ino.Extents)
			var fileBlks uint64
			for _, r := range runs {
				fileBlks += uint64(r.endBlk - r.startBlk)
			}
			estimatedContentBlocks += fileBlks + estimateExtentOverhead(uint64(len(runs))+fileBlks/uint64(BlocksPerGroup)+1)
		case KindSymlink:
			if len(ino.SymlinkTarget) > FastSymlinkMaxLen {
				symBlks := uint64((len(ino.SymlinkTarget) + BlockSize - 1) / BlockSize)
				estimatedContentBlocks += symBlks + estimateExtentOverhead(symBlks)
			}
		}
	}

	inodesPerGroup := uint32(defaultInodesPerGroup)
	itableBlocks := (inodesPerGroup * InodeSize) / BlockSize

	inodeHeadroom := max(uint64(minInodeHeadroom), uint64(len(sorted))/4)
	minInodes := highestExt4Ino + inodeHeadroom
	groupsForInodes := (minInodes + uint64(inodesPerGroup) - 1) / uint64(inodesPerGroup)

	blockHeadroom := max(uint64(minBlockHeadroom), estimatedContentBlocks/5)
	minDataBlocks := estimatedContentBlocks + blockHeadroom

	alignedReq := AlignDiskSize(requestedDiskSize)
	numGroups := max(uint64(alignedReq/diskSizeAlignment), groupsForInodes, 1)

	var gdtBlocks uint32
	usablePerNonSuperGroup := uint64(BlocksPerGroup - 2 - itableBlocks)
	for {
		gdtBlocks = uint32((numGroups*GroupDescSize + BlockSize - 1) / BlockSize)
		avail := computeAvailableDataBlocks(numGroups, gdtBlocks, itableBlocks)
		if avail >= minDataBlocks {
			break
		}
		deficit := minDataBlocks - avail
		numGroups += (deficit + usablePerNonSuperGroup - 1) / usablePerNonSuperGroup
	}

	totalBlocks := numGroups * uint64(BlocksPerGroup)
	if totalBlocks > math.MaxUint32 {
		return fsGeometry{}, fmt.Errorf("%w: disk size exceeds 32-bit block limit", ErrInvalidFormat)
	}
	totalInodes := numGroups * uint64(inodesPerGroup)
	if totalInodes > math.MaxUint32 {
		return fsGeometry{}, fmt.Errorf("%w: inode count exceeds uint32", ErrInvalidFormat)
	}

	return fsGeometry{
		numGroups:      numGroups,
		inodesPerGroup: inodesPerGroup,
		itableBlocks:   itableBlocks,
		gdtBlocks:      gdtBlocks,
		totalBlocks:    totalBlocks,
		totalInodes:    totalInodes,
	}, nil
}

func (s *synthesizer) synthesizeInode(
	ino InputInode,
	inputToExt4 map[Ino]uint32,
	cleanDirs map[Ino][]DirEntry,
	linkCounts map[Ino]uint32,
) (bool, error) {
	ext4Ino := inputToExt4[ino.Ino]
	if err := s.markInodeUsed(ext4Ino); err != nil {
		return false, err
	}
	gIdx := (ext4Ino - 1) / s.inodesPerGroup
	if ino.Kind == KindDir {
		s.groups[gIdx].usedDirsCount++
	}

	raw := RawInode{
		Mode:       kindToModeType(ino.Kind) | uint16(ino.Mode&uint32(ModePermMask)),
		UID:        ino.UID,
		GID:        ino.GID,
		Atime:      ino.Atime,
		Ctime:      ino.Ctime,
		Mtime:      ino.Mtime,
		LinksCount: resolveLinkCount(ino, linkCounts),
		ExtraISize: extraISize,
	}

	xattrBlocks, usedXattr, err := s.writeInodeXattrs(&raw, ino.Xattrs)
	if err != nil {
		return false, fmt.Errorf("inode %d: %w", ino.Ino, err)
	}

	var dataBlocks uint64
	switch ino.Kind {
	case KindDir:
		dataBlocks, err = s.synthesizeDir(&raw, ext4Ino, ino, cleanDirs[ino.Ino], inputToExt4)
	case KindRegular:
		dataBlocks, err = s.synthesizeRegular(&raw, ino)
	case KindSymlink:
		dataBlocks, err = s.synthesizeSymlink(&raw, ino.SymlinkTarget)
	case KindChar, KindBlock:
		encodeRdev(&raw.Block, ino.Rdev)
	}
	if err != nil {
		return false, err
	}

	raw.Blocks512 = (xattrBlocks + dataBlocks) * (BlockSize / sectorSize)

	localIno := (ext4Ino - 1) % s.inodesPerGroup
	inodesPerBlock := uint32(BlockSize / InodeSize)
	itableBlkLBA := s.groups[gIdx].inodeTableLBA + uint64(localIno/inodesPerBlock)
	inodeOff := int((localIno % inodesPerBlock) * InodeSize)
	blk := s.metaBlock(itableBlkLBA)
	if err := EncodeInode(blk[inodeOff:inodeOff+InodeSize], raw); err != nil {
		return false, fmt.Errorf("encode inode %d: %w", ino.Ino, err)
	}

	return usedXattr, nil
}

func resolveLinkCount(ino InputInode, linkCounts map[Ino]uint32) uint16 {
	links := linkCounts[ino.Ino]
	if links == 0 {
		if ino.Nlink > 0 {
			links = ino.Nlink
		} else {
			links = 1
		}
	}
	if links > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(links)
}

func (s *synthesizer) writeInodeXattrs(raw *RawInode, xattrs map[string][]byte) (uint64, bool, error) {
	items := extractXattrs(xattrs)
	if len(items) == 0 {
		return 0, false, nil
	}
	if inlineBuf, ok := encodeInlineXattrs(items); ok {
		raw.InlineBody = inlineBuf
		return 0, true, nil
	}
	extBuf, err := encodeExternalXattrBlock(items)
	if err != nil {
		return 0, false, err
	}
	xLBA, xBlk, err := s.allocSingleMetaBlock()
	if err != nil {
		return 0, false, err
	}
	copy(xBlk, extBuf)
	raw.FileACLLo = uint32(xLBA)
	return 1, true, nil
}

func (s *synthesizer) synthesizeDir(
	raw *RawInode,
	ext4Ino uint32,
	ino InputInode,
	entries []DirEntry,
	inputToExt4 map[Ino]uint32,
) (uint64, error) {
	parentExt4 := RootIno
	if ino.Ino != InputRootIno {
		if p, ok := inputToExt4[ino.ParentIno]; ok {
			parentExt4 = p
		}
	}
	dirBlocks := buildDirBlocks(ext4Ino, parentExt4, entries, inputToExt4)
	leaves, allocated, err := s.allocAndWriteBlocks(dirBlocks)
	if err != nil {
		return 0, err
	}
	rootBlock, treeBlocks, err := s.buildExtentTree(leaves)
	if err != nil {
		return 0, err
	}
	raw.Flags = InodeFlagExtents
	raw.Block = rootBlock
	raw.Size = uint64(len(dirBlocks)) * BlockSize
	return allocated + treeBlocks, nil
}

func (s *synthesizer) synthesizeRegular(raw *RawInode, ino InputInode) (uint64, error) {
	raw.Flags = InodeFlagExtents
	raw.Size = uint64(max(ino.Size, 0))
	logicalRuns := mergeLogicalBlockRuns(ino.Extents)

	var leaves []ExtentLeaf
	var allMappings []blockMapping
	var allocated uint64
	for _, lr := range logicalRuns {
		mappings, err := s.allocBlockRuns(lr.endBlk - lr.startBlk)
		if err != nil {
			return 0, err
		}
		for _, m := range mappings {
			absMapping := blockMapping{
				logicalStart:  lr.startBlk + m.logicalStart,
				physicalStart: m.physicalStart,
				count:         m.count,
			}
			allMappings = append(allMappings, absMapping)
			leaves = append(leaves, ExtentLeaf{
				LogicalBlock:  absMapping.logicalStart,
				Length:        uint16(absMapping.count),
				PhysicalBlock: absMapping.physicalStart,
			})
			allocated += uint64(absMapping.count)
		}
	}

	if len(ino.Extents) > 0 {
		s.dataRuns = append(s.dataRuns, mapExtentsToDataRuns(ino.Extents, allMappings)...)
	}
	rootBlock, treeBlocks, err := s.buildExtentTree(leaves)
	if err != nil {
		return 0, err
	}
	raw.Block = rootBlock
	return allocated + treeBlocks, nil
}

func (s *synthesizer) synthesizeSymlink(raw *RawInode, targetStr string) (uint64, error) {
	target := []byte(targetStr)
	raw.Size = uint64(len(target))
	if len(target) <= FastSymlinkMaxLen {
		copy(raw.Block[:], target)
		return 0, nil
	}

	numBlks := (len(target) + BlockSize - 1) / BlockSize
	symBlocks := make([][]byte, numBlks)
	for i := range numBlks {
		start := i * BlockSize
		end := min(start+BlockSize, len(target))
		blk := make([]byte, BlockSize)
		copy(blk, target[start:end])
		symBlocks[i] = blk
	}
	leaves, allocated, err := s.allocAndWriteBlocks(symBlocks)
	if err != nil {
		return 0, err
	}
	rootBlock, treeBlocks, err := s.buildExtentTree(leaves)
	if err != nil {
		return 0, err
	}
	raw.Flags = InodeFlagExtents
	raw.Block = rootBlock
	return allocated + treeBlocks, nil
}

func (s *synthesizer) finalize(
	geom fsGeometry,
	rootInode InputInode,
	sorted []InputInode,
	hasAnyXattr bool,
) (*Bundle, error) {
	var totalFreeBlocks uint32
	var totalFreeInodes uint32
	gdtRaw := make([]byte, int(geom.gdtBlocks)*BlockSize)
	for i := range s.groups {
		g := &s.groups[i]
		totalFreeBlocks += uint32(g.freeBlocksCount)
		totalFreeInodes += uint32(g.freeInodesCount)

		if err := encodeGroupDesc(gdtRaw[i*GroupDescSize:(i+1)*GroupDescSize], GroupDesc{
			BlockBitmapLo:   uint32(g.blockBitmapLBA),
			InodeBitmapLo:   uint32(g.inodeBitmapLBA),
			InodeTableLo:    uint32(g.inodeTableLBA),
			FreeBlocksCount: g.freeBlocksCount,
			FreeInodesCount: g.freeInodesCount,
			UsedDirsCount:   g.usedDirsCount,
		}); err != nil {
			return nil, err
		}

		copy(s.metaBlock(g.blockBitmapLBA), g.blockBitmap)
		copy(s.metaBlock(g.inodeBitmapLBA), g.inodeBitmap)
	}

	featureCompat := FeatureCompatDirIndex
	if hasAnyXattr {
		featureCompat |= featureCompatExtAttr
	}

	mkfsTime := uint32(max(rootInode.Ctime.Unix(), 0))
	if mkfsTime == 0 {
		mkfsTime = 1
	}

	var volName [16]byte
	copy(volName[:], defaultVolumeName)
	uuidBytes, hashSeed := deterministicFSID(sorted, geom.totalBlocks)

	sb := Superblock{
		InodesCount:     uint32(geom.totalInodes),
		BlocksCount:     uint32(geom.totalBlocks),
		FreeBlocksCount: totalFreeBlocks,
		FreeInodesCount: totalFreeInodes,
		FirstDataBlock:  0,
		LogBlockSize:    LogBlockSize,
		BlocksPerGroup:  BlocksPerGroup,
		InodesPerGroup:  geom.inodesPerGroup,
		WriteTime:       mkfsTime,
		Magic:           SuperMagic,
		State:           validFS,
		Errors:          errorsContinue,
		LastCheck:       mkfsTime,
		CreatorOS:       osLinux,
		RevLevel:        dynamicRev,
		FirstIno:        firstIno,
		InodeSize:       InodeSize,
		FeatureCompat:   featureCompat,
		FeatureIncompat: featureIncompatFiletype | featureIncompatExtents,
		FeatureROCompat: featureROCompatSparseSuper | featureROCompatLargeFile | featureROCompatExtraISize,
		UUID:            uuidBytes,
		VolumeName:      volName,
		HashSeed:        hashSeed,
		DefHashVersion:  dxHashHalfMD4,
		DescSize:        0,
		MkfsTime:        mkfsTime,
		MinExtraISize:   extraISize,
		WantExtraISize:  extraISize,
		Flags:           superFlagSignedDirHash,
	}

	for i := range s.groups {
		g := &s.groups[i]
		if !hasSuper(g.idx) {
			continue
		}
		sbCopy := sb
		sbCopy.BlockGroupNr = uint16(g.idx)
		sbBlk := s.metaBlock(g.startLBA)
		sbOff := 0
		if g.idx == 0 {
			sbOff = SuperblockOffset
		}
		if err := encodeSuperblock(sbBlk[sbOff:sbOff+SuperblockSize], sbCopy); err != nil {
			return nil, err
		}
		for b := range geom.gdtBlocks {
			dst := s.metaBlock(g.startLBA + 1 + uint64(b))
			copy(dst, gdtRaw[int(b)*BlockSize:int(b+1)*BlockSize])
		}
	}

	metaBlocks := make([]MetaBlock, 0, len(s.metaBlocks))
	for lba, data := range s.metaBlocks {
		if isAllZero(data) {
			continue
		}
		metaBlocks = append(metaBlocks, MetaBlock{
			LBA:  lba,
			Data: data,
		})
	}
	slices.SortFunc(metaBlocks, func(a, b MetaBlock) int {
		return cmp.Compare(a.LBA, b.LBA)
	})

	slices.SortFunc(s.dataRuns, func(a, b DataRun) int {
		if c := cmp.Compare(a.StartLBA, b.StartLBA); c != 0 {
			return c
		}
		return cmp.Compare(a.BlockOffset, b.BlockOffset)
	})

	return &Bundle{
		DiskSizeBytes: int64(geom.numGroups) * diskSizeAlignment,
		BlockSize:     BlockSize,
		MetaBlocks:    metaBlocks,
		DataRuns:      s.dataRuns,
	}, nil
}

func estimateDirBlocks(entries []DirEntry) uint64 {
	blocks := uint64(1)
	off := dirEntryRecLen(1) + dirEntryRecLen(2)
	for _, e := range entries {
		recLen := dirEntryRecLen(len(e.Name))
		if off+recLen > BlockSize {
			blocks++
			off = recLen
		} else {
			off += recLen
		}
	}
	return blocks
}

func estimateExtentOverhead(leafCount uint64) uint64 {
	if leafCount <= uint64(ExtentMaxEntriesInode) {
		return 0
	}
	var extra uint64
	nodes := (leafCount + uint64(extentMaxEntriesBlock) - 1) / uint64(extentMaxEntriesBlock)
	for {
		extra += nodes
		if nodes <= uint64(ExtentMaxEntriesInode) {
			break
		}
		nodes = (nodes + uint64(extentMaxEntriesBlock) - 1) / uint64(extentMaxEntriesBlock)
	}
	return extra
}

func computeAvailableDataBlocks(numGroups uint64, gdtBlocks, itableBlocks uint32) uint64 {
	var total uint64
	for g := range numGroups {
		used := uint64(2 + itableBlocks)
		if hasSuper(uint32(g)) {
			used += uint64(1 + gdtBlocks)
		}
		if uint64(BlocksPerGroup) > used {
			total += uint64(BlocksPerGroup) - used
		}
	}
	return total
}

func deterministicFSID(inodes []InputInode, totalBlocks uint64) ([16]byte, [4]uint32) {
	h := sha256.New()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], totalBlocks)
	_, _ = h.Write(buf[:])
	binary.LittleEndian.PutUint64(buf[:], uint64(len(inodes)))
	_, _ = h.Write(buf[:])
	for _, ino := range inodes {
		binary.LittleEndian.PutUint64(buf[:], uint64(ino.Ino))
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(ino.Size))
		_, _ = h.Write(buf[:])
	}
	sum := h.Sum(nil)
	var id [16]byte
	copy(id[:], sum[:16])
	id[6] = (id[6] & 0x0F) | 0x40
	id[8] = (id[8] & 0x3F) | 0x80
	var seed [4]uint32
	for i := range 4 {
		seed[i] = binary.LittleEndian.Uint32(sum[16+i*4 : 16+(i+1)*4])
	}
	return id, seed
}

func isAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}
