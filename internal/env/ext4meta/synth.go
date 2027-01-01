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
	minInodeHeadroom = 1024
	minBlockHeadroom = 4096
)

type groupState struct {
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
	numGroups   uint64
	gdtBlocks   uint32
	totalBlocks uint64
	totalInodes uint64
}

type synthesizer struct {
	groups     []groupState
	allocGroup int
	metaBlocks map[uint64][]byte
	dataRuns   []DataRun
}

func newSynthesizer(geom fsGeometry) *synthesizer {
	s := &synthesizer{
		groups:     make([]groupState, geom.numGroups),
		metaBlocks: make(map[uint64][]byte),
	}

	reservedGDT := max(geom.gdtBlocks, MinReservedGDTBlocks)
	for g := range geom.numGroups {
		startLBA := g * uint64(blocksPerGroup)
		var metaOff uint32
		usedMeta := 2 + itableBlocks
		if hasSuper(uint32(g)) {
			metaOff = 1 + reservedGDT
			usedMeta += 1 + geom.gdtBlocks
		}
		firstDataOff := metaOff + 2 + itableBlocks

		gs := groupState{
			startLBA:        startLBA,
			blockBitmapLBA:  startLBA + uint64(metaOff),
			inodeBitmapLBA:  startLBA + uint64(metaOff+1),
			inodeTableLBA:   startLBA + uint64(metaOff+2),
			nextFreeOffset:  firstDataOff,
			freeBlocksCount: uint16(blocksPerGroup - usedMeta),
			freeInodesCount: uint16(inodesPerGroup),
			blockBitmap:     make([]byte, BlockSize),
			inodeBitmap:     make([]byte, BlockSize),
		}
		if hasSuper(uint32(g)) {
			for off := range 1 + geom.gdtBlocks {
				gs.markBlockUsed(off)
			}
		}
		for off := metaOff; off < firstDataOff; off++ {
			gs.markBlockUsed(off)
		}
		for b := inodesPerGroup / 8; b < BlockSize; b++ {
			gs.inodeBitmap[b] = 0xFF
		}
		s.groups[g] = gs
	}

	for r := uint32(1); r < firstIno; r++ {
		s.markInodeUsed(r)
	}
	return s
}

func (s *synthesizer) metaBlock(lba uint64) []byte {
	blk, ok := s.metaBlocks[lba]
	if !ok {
		blk = make([]byte, BlockSize)
		s.metaBlocks[lba] = blk
	}
	return blk
}

func (s *synthesizer) markInodeUsed(ext4Ino uint32) {
	g := &s.groups[(ext4Ino-1)/inodesPerGroup]
	local := (ext4Ino - 1) % inodesPerGroup
	byteIdx := local / 8
	bit := byte(1 << (local % 8))
	if g.inodeBitmap[byteIdx]&bit == 0 {
		g.inodeBitmap[byteIdx] |= bit
		g.freeInodesCount--
	}
}

func (s *synthesizer) allocBlockRuns(count uint32) ([]blockMapping, error) {
	var out []blockMapping
	remaining := count
	var logicalOff uint32
	for remaining > 0 {
		for s.allocGroup < len(s.groups) && s.groups[s.allocGroup].nextFreeOffset >= blocksPerGroup {
			s.allocGroup++
		}
		if s.allocGroup >= len(s.groups) {
			return nil, fmt.Errorf("%w: out of ext4 blocks during synthesis", ErrInvalidFormat)
		}
		g := &s.groups[s.allocGroup]
		take := min(remaining, blocksPerGroup-g.nextFreeOffset)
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

func (s *synthesizer) allocAndWriteBlocks(blocks [][]byte) ([]extentLeaf, uint64, error) {
	mappings, err := s.allocBlockRuns(uint32(len(blocks)))
	if err != nil {
		return nil, 0, err
	}
	leaves := make([]extentLeaf, 0, len(mappings))
	var allocated uint64
	blkIdx := 0
	for _, m := range mappings {
		for i := range m.count {
			copy(s.metaBlock(m.physicalStart+uint64(i)), blocks[blkIdx])
			blkIdx++
		}
		leaves = append(leaves, extentLeaf{
			LogicalBlock:  m.logicalStart,
			Length:        uint16(m.count),
			PhysicalBlock: m.physicalStart,
		})
		allocated += uint64(m.count)
	}
	return leaves, allocated, nil
}

func Synthesize(inodes []InputInode, requestedDiskSize int64) (*Bundle, error) {
	if len(inodes) == 0 || requestedDiskSize < 0 {
		return nil, fmt.Errorf("%w: invalid synthesize arguments", ErrInvalidFormat)
	}

	sorted := slices.Clone(inodes)
	slices.SortFunc(sorted, func(a, b InputInode) int {
		return cmp.Compare(a.Ino, b.Ino)
	})
	if sorted[0].Ino != InputRootIno || sorted[0].Kind != KindDir {
		return nil, fmt.Errorf("%w: missing root dir inode %d", ErrInvalidFormat, InputRootIno)
	}

	inputToExt4 := make(map[Ino]uint32, len(sorted))
	inputToExt4[InputRootIno] = rootIno
	nextExt4Ino := firstIno
	for _, ino := range sorted[1:] {
		inputToExt4[ino.Ino] = nextExt4Ino
		nextExt4Ino++
	}

	cleanDirs := make(map[Ino][]DirEntry)
	linkCounts := make(map[Ino]uint32, len(sorted))
	linkCounts[InputRootIno] = 2
	for _, ino := range sorted {
		if ino.Kind != KindDir {
			continue
		}
		entries := slices.Clone(ino.Entries)
		slices.SortFunc(entries, func(a, b DirEntry) int {
			return cmp.Compare(a.Name, b.Name)
		})
		for _, e := range entries {
			if e.Kind == KindDir {
				linkCounts[ino.Ino]++
				linkCounts[e.Ino] += 2
			} else {
				linkCounts[e.Ino]++
			}
		}
		cleanDirs[ino.Ino] = entries
	}

	highestExt4Ino := uint64(firstIno-2) + uint64(len(sorted))
	geom, err := planFSGeometry(sorted, cleanDirs, highestExt4Ino, requestedDiskSize)
	if err != nil {
		return nil, err
	}

	s := newSynthesizer(geom)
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

	return s.finalize(geom, sorted[0], sorted, hasAnyXattr)
}

func planFSGeometry(
	sorted []InputInode,
	cleanDirs map[Ino][]DirEntry,
	highestExt4Ino uint64,
	requestedDiskSize int64,
) (fsGeometry, error) {
	var estimatedContentBlocks uint64
	for _, ino := range sorted {
		if xitems := extractXattrs(ino.Xattrs); len(xitems) > 0 && !xattrsFitInline(xitems) {
			estimatedContentBlocks++
		}
		switch ino.Kind {
		case KindDir:
			dirBlks := uint64(1)
			off := dirEntryRecLen(1) + dirEntryRecLen(2)
			for _, e := range cleanDirs[ino.Ino] {
				recLen := dirEntryRecLen(len(e.Name))
				if off+recLen > BlockSize {
					dirBlks++
					off = recLen
				} else {
					off += recLen
				}
			}
			estimatedContentBlocks += dirBlks + estimateExtentOverhead(dirBlks)
		case KindRegular:
			runs := mergeLogicalBlockRuns(ino.Extents)
			var fileBlks uint64
			for _, r := range runs {
				fileBlks += uint64(r.endBlk - r.startBlk)
			}
			estimatedContentBlocks += fileBlks + estimateExtentOverhead(uint64(len(runs))+fileBlks/uint64(blocksPerGroup)+1)
		case KindSymlink:
			if len(ino.SymlinkTarget) > fastSymlinkMaxLen {
				symBlks := uint64((len(ino.SymlinkTarget) + BlockSize - 1) / BlockSize)
				estimatedContentBlocks += symBlks + estimateExtentOverhead(symBlks)
			}
		}
	}

	estimatedContentBlocks += uint64(journalBlocks)
	minInodes := highestExt4Ino + max(uint64(minInodeHeadroom), uint64(len(sorted))/4)
	groupsForInodes := (minInodes + uint64(inodesPerGroup) - 1) / uint64(inodesPerGroup)
	minDataBlocks := estimatedContentBlocks + max(uint64(minBlockHeadroom), estimatedContentBlocks/5)

	var reqGroups uint64
	if requestedDiskSize > 0 {
		reqGroups = uint64((requestedDiskSize + DiskSizeAlignment - 1) / DiskSizeAlignment)
	}
	numGroups := max(reqGroups, groupsForInodes, 1)

	var gdtBlocks uint32
	usablePerNonSuperGroup := uint64(blocksPerGroup - 2 - itableBlocks)
	for {
		gdtBlocks = uint32((numGroups*groupDescSize + BlockSize - 1) / BlockSize)
		reservedGDT := max(gdtBlocks, MinReservedGDTBlocks)
		var avail uint64
		for g := range numGroups {
			used := uint64(2 + itableBlocks)
			if hasSuper(uint32(g)) {
				used += uint64(1 + reservedGDT)
			}
			avail += uint64(blocksPerGroup) - used
		}
		if avail >= minDataBlocks {
			break
		}
		numGroups += (minDataBlocks - avail + usablePerNonSuperGroup - 1) / usablePerNonSuperGroup
	}

	totalBlocks := numGroups * uint64(blocksPerGroup)
	if totalBlocks > math.MaxUint32 {
		return fsGeometry{}, fmt.Errorf("%w: disk size exceeds 32-bit block limit", ErrInvalidFormat)
	}

	return fsGeometry{
		numGroups:   numGroups,
		gdtBlocks:   gdtBlocks,
		totalBlocks: totalBlocks,
		totalInodes: numGroups * uint64(inodesPerGroup),
	}, nil
}

func (s *synthesizer) synthesizeInode(
	ino InputInode,
	inputToExt4 map[Ino]uint32,
	cleanDirs map[Ino][]DirEntry,
	linkCounts map[Ino]uint32,
) (bool, error) {
	ext4Ino := inputToExt4[ino.Ino]
	s.markInodeUsed(ext4Ino)
	gIdx := (ext4Ino - 1) / inodesPerGroup
	if ino.Kind == KindDir {
		s.groups[gIdx].usedDirsCount++
	}

	raw := rawInode{
		Mode:       kindMode[ino.Kind] | uint16(ino.Mode&uint32(modePermMask)),
		UID:        ino.UID,
		GID:        ino.GID,
		Atime:      ino.Atime,
		Ctime:      ino.Ctime,
		Mtime:      ino.Mtime,
		LinksCount: uint16(min(max(linkCounts[ino.Ino], 1), math.MaxUint16)),
	}

	var xattrBlocks uint64
	usedXattr := false
	if items := extractXattrs(ino.Xattrs); len(items) > 0 {
		usedXattr = true
		if inlineBuf, ok := encodeInlineXattrs(items); ok {
			raw.InlineBody = inlineBuf
		} else {
			extBuf, err := encodeExternalXattrBlock(items)
			if err != nil {
				return false, fmt.Errorf("inode %d: %w", ino.Ino, err)
			}
			xLBA, xBlk, err := s.allocSingleMetaBlock()
			if err != nil {
				return false, fmt.Errorf("inode %d: %w", ino.Ino, err)
			}
			copy(xBlk, extBuf)
			raw.FileACLLo = uint32(xLBA)
			xattrBlocks = 1
		}
	}

	var dataBlocks uint64
	var err error
	switch ino.Kind {
	case KindDir:
		dataBlocks, err = s.synthesizeDir(&raw, ext4Ino, inputToExt4[ino.ParentIno], cleanDirs[ino.Ino], inputToExt4)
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

	localIno := (ext4Ino - 1) % inodesPerGroup
	inodesPerBlock := uint32(BlockSize / inodeSize)
	itableBlkLBA := s.groups[gIdx].inodeTableLBA + uint64(localIno/inodesPerBlock)
	inodeOff := int((localIno % inodesPerBlock) * inodeSize)
	encodeInode(s.metaBlock(itableBlkLBA)[inodeOff:inodeOff+inodeSize], raw)
	return usedXattr, nil
}

func (s *synthesizer) synthesizeDir(
	raw *rawInode,
	ext4Ino, parentExt4 uint32,
	entries []DirEntry,
	inputToExt4 map[Ino]uint32,
) (uint64, error) {
	dirBlocks := buildDirBlocks(ext4Ino, parentExt4, entries, inputToExt4)
	leaves, allocated, err := s.allocAndWriteBlocks(dirBlocks)
	if err != nil {
		return 0, err
	}
	rootBlock, treeBlocks, err := s.buildExtentTree(leaves)
	if err != nil {
		return 0, err
	}
	raw.Flags = inodeFlagExtents
	raw.Block = rootBlock
	raw.Size = uint64(len(dirBlocks)) * BlockSize
	return allocated + treeBlocks, nil
}

func (s *synthesizer) synthesizeRegular(raw *rawInode, ino InputInode) (uint64, error) {
	raw.Flags = inodeFlagExtents
	raw.Size = uint64(ino.Size)
	logicalRuns := mergeLogicalBlockRuns(ino.Extents)

	var leaves []extentLeaf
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
			leaves = append(leaves, extentLeaf{
				LogicalBlock:  absMapping.logicalStart,
				Length:        uint16(absMapping.count),
				PhysicalBlock: absMapping.physicalStart,
			})
			allocated += uint64(absMapping.count)
		}
	}

	s.dataRuns = append(s.dataRuns, mapExtentsToDataRuns(ino.Extents, allMappings)...)
	rootBlock, treeBlocks, err := s.buildExtentTree(leaves)
	if err != nil {
		return 0, err
	}
	raw.Block = rootBlock
	return allocated + treeBlocks, nil
}

func (s *synthesizer) synthesizeSymlink(raw *rawInode, targetStr string) (uint64, error) {
	target := []byte(targetStr)
	raw.Size = uint64(len(target))
	if len(target) <= fastSymlinkMaxLen {
		copy(raw.Block[:], target)
		return 0, nil
	}

	numBlks := (len(target) + BlockSize - 1) / BlockSize
	symBlocks := make([][]byte, numBlks)
	for i := range numBlks {
		start := i * BlockSize
		blk := make([]byte, BlockSize)
		copy(blk, target[start:min(start+BlockSize, len(target))])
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
	raw.Flags = inodeFlagExtents
	raw.Block = rootBlock
	return allocated + treeBlocks, nil
}

func (s *synthesizer) finalize(
	geom fsGeometry,
	rootInode InputInode,
	sorted []InputInode,
	hasAnyXattr bool,
) (*Bundle, error) {
	h := sha256.New()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], geom.totalBlocks)
	h.Write(buf[:])
	binary.LittleEndian.PutUint64(buf[:], uint64(len(sorted)))
	h.Write(buf[:])
	for _, ino := range sorted {
		binary.LittleEndian.PutUint64(buf[:], uint64(ino.Ino))
		h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(ino.Size))
		h.Write(buf[:])
	}
	sum := h.Sum(nil)
	var uuidBytes [16]byte
	copy(uuidBytes[:], sum[:16])
	uuidBytes[6] = (uuidBytes[6] & 0x0F) | 0x40
	uuidBytes[8] = (uuidBytes[8] & 0x3F) | 0x80
	var hashSeed [4]uint32
	for i := range 4 {
		hashSeed[i] = binary.LittleEndian.Uint32(sum[16+i*4 : 16+(i+1)*4])
	}

	jMappings, err := s.allocBlockRuns(journalBlocks)
	if err != nil {
		return nil, err
	}
	jLeaves := make([]extentLeaf, len(jMappings))
	for i, m := range jMappings {
		jLeaves[i] = extentLeaf{LogicalBlock: m.logicalStart, Length: uint16(m.count), PhysicalBlock: m.physicalStart}
	}
	var jRootBlock [inodeBlockBytes]byte
	encodeExtentLeafBlock(jRootBlock[:], jLeaves, extentMaxEntriesInode)
	jSB := s.metaBlock(jMappings[0].physicalStart)
	binary.BigEndian.PutUint32(jSB[0x00:0x04], jbd2Magic)
	binary.BigEndian.PutUint32(jSB[0x04:0x08], jbd2SuperblockV2)
	binary.BigEndian.PutUint32(jSB[0x0C:0x10], BlockSize)
	binary.BigEndian.PutUint32(jSB[0x10:0x14], journalBlocks)
	binary.BigEndian.PutUint32(jSB[0x14:0x18], 1)
	binary.BigEndian.PutUint32(jSB[0x18:0x1C], 1)
	copy(jSB[0x30:0x40], uuidBytes[:])
	binary.BigEndian.PutUint32(jSB[0x40:0x44], 1)

	encodeInode(s.metaBlock(s.groups[0].inodeTableLBA)[int(journalIno-1)*inodeSize:int(journalIno)*inodeSize], rawInode{
		Mode:       kindMode[KindRegular] | 0o600,
		LinksCount: 1,
		Size:       uint64(journalBlocks) * BlockSize,
		Blocks512:  uint64(journalBlocks) * (BlockSize / sectorSize),
		Flags:      inodeFlagExtents,
		Block:      jRootBlock,
	})

	var totalFreeBlocks, totalFreeInodes uint32
	gdtRaw := make([]byte, int(geom.gdtBlocks)*BlockSize)
	for i := range s.groups {
		g := &s.groups[i]
		totalFreeBlocks += uint32(g.freeBlocksCount)
		totalFreeInodes += uint32(g.freeInodesCount)

		flags := bgFlagInodeZeroed
		if g.freeInodesCount == uint16(inodesPerGroup) {
			flags |= bgFlagInodeUninit
		} else {
			copy(s.metaBlock(g.inodeBitmapLBA), g.inodeBitmap)
		}
		if i > s.allocGroup {
			flags |= bgFlagBlockUninit
		} else {
			copy(s.metaBlock(g.blockBitmapLBA), g.blockBitmap)
		}

		gd := gdtRaw[i*groupDescSize:]
		binary.LittleEndian.PutUint32(gd[gdOffBlockBitmapLo:gdOffBlockBitmapLo+4], uint32(g.blockBitmapLBA))
		binary.LittleEndian.PutUint32(gd[gdOffInodeBitmapLo:gdOffInodeBitmapLo+4], uint32(g.inodeBitmapLBA))
		binary.LittleEndian.PutUint32(gd[gdOffInodeTableLo:gdOffInodeTableLo+4], uint32(g.inodeTableLBA))
		binary.LittleEndian.PutUint16(gd[gdOffFreeBlocksCount:gdOffFreeBlocksCount+2], g.freeBlocksCount)
		binary.LittleEndian.PutUint16(gd[gdOffFreeInodesCount:gdOffFreeInodesCount+2], g.freeInodesCount)
		binary.LittleEndian.PutUint16(gd[gdOffUsedDirsCount:gdOffUsedDirsCount+2], g.usedDirsCount)
		binary.LittleEndian.PutUint16(gd[gdOffFlags:gdOffFlags+2], flags)
		binary.LittleEndian.PutUint16(gd[gdOffItableUnused:gdOffItableUnused+2], g.freeInodesCount)
		binary.LittleEndian.PutUint16(gd[gdOffChecksum:gdOffChecksum+2], groupDescChecksum(uuidBytes[:], uint32(i), gd))
	}

	featureCompat := featureCompatDirIndex | featureCompatJournal
	if hasAnyXattr {
		featureCompat |= featureCompatExtAttr
	}

	sb := superblock{
		InodesCount:     uint32(geom.totalInodes),
		BlocksCount:     uint32(geom.totalBlocks),
		FreeBlocksCount: totalFreeBlocks,
		FreeInodesCount: totalFreeInodes,
		WriteTime:       uint32(max(rootInode.Ctime.Unix(), 1)),
		FeatureCompat:   featureCompat,
		UUID:            uuidBytes,
		HashSeed:        hashSeed,
		JournalBlocks:   jRootBlock,
	}

	for i := range s.groups {
		gIdx := uint32(i)
		if !hasSuper(gIdx) {
			continue
		}
		sbCopy := sb
		sbCopy.BlockGroupNr = uint16(gIdx)
		sbBlk := s.metaBlock(s.groups[i].startLBA)
		sbOff := 0
		if gIdx == 0 {
			sbOff = superblockOffset
		}
		encodeSuperblock(sbBlk[sbOff:sbOff+superblockSize], sbCopy)
		for b := range geom.gdtBlocks {
			copy(s.metaBlock(s.groups[i].startLBA+1+uint64(b)), gdtRaw[int(b)*BlockSize:int(b+1)*BlockSize])
		}
	}

	metaBlocks := make([]MetaBlock, 0, len(s.metaBlocks))
	for lba, data := range s.metaBlocks {
		metaBlocks = append(metaBlocks, MetaBlock{LBA: lba, Data: data})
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
		DiskSizeBytes: int64(geom.numGroups) * DiskSizeAlignment,
		BlockSize:     BlockSize,
		MetaBlocks:    metaBlocks,
		DataRuns:      s.dataRuns,
	}, nil
}

func estimateExtentOverhead(leafCount uint64) uint64 {
	if leafCount <= uint64(extentMaxEntriesInode) {
		return 0
	}
	var extra uint64
	nodes := (leafCount + uint64(extentMaxEntriesBlock) - 1) / uint64(extentMaxEntriesBlock)
	for {
		extra += nodes
		if nodes <= uint64(extentMaxEntriesInode) {
			break
		}
		nodes = (nodes + uint64(extentMaxEntriesBlock) - 1) / uint64(extentMaxEntriesBlock)
	}
	return extra
}
