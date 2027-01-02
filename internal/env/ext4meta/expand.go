package ext4meta

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"
)

const (
	MinReservedGDTBlocks = 8
	MaxExpandableBytes   = 128 << 30
	DiskSizeAlignment    = 128 << 20
)

type ExpandedOverlay struct {
	DiskSizeBytes int64
	MetaOverrides map[uint64][]byte
}

func Expand(base *Bundle, targetDiskSizeBytes int64) (*ExpandedOverlay, error) {
	if base == nil || base.BlockSize != BlockSize || base.DiskSizeBytes <= 0 || base.DiskSizeBytes%DiskSizeAlignment != 0 {
		return nil, fmt.Errorf("%w: invalid base bundle", ErrInvalidFormat)
	}
	if targetDiskSizeBytes < base.DiskSizeBytes || targetDiskSizeBytes > MaxExpandableBytes {
		return nil, fmt.Errorf("%w: target disk size %d out of range [%d, %d]", ErrInvalidFormat, targetDiskSizeBytes, base.DiskSizeBytes, MaxExpandableBytes)
	}

	aligned := ((targetDiskSizeBytes + DiskSizeAlignment - 1) / DiskSizeAlignment) * DiskSizeAlignment
	if aligned == base.DiskSizeBytes {
		return &ExpandedOverlay{DiskSizeBytes: base.DiskSizeBytes}, nil
	}

	baseGroups := uint64(base.DiskSizeBytes / DiskSizeAlignment)
	targetGroups := uint64(aligned / DiskSizeAlignment)
	baseGDTBlocks := uint32((baseGroups*groupDescSize + BlockSize - 1) / BlockSize)
	targetGDTBlocks := uint32((targetGroups*groupDescSize + BlockSize - 1) / BlockSize)

	sbBlk, ok := findMetaBlock(base.MetaBlocks, 0)
	if !ok {
		return nil, fmt.Errorf("%w: missing base superblock", ErrInvalidFormat)
	}
	baseSB := sbBlk[superblockOffset : superblockOffset+superblockSize]
	if binary.LittleEndian.Uint16(baseSB[sbOffMagic:sbOffMagic+2]) != superMagic {
		return nil, fmt.Errorf("%w: invalid superblock magic", ErrInvalidFormat)
	}

	newGDT := make([]byte, int(targetGDTBlocks)*BlockSize)
	for b := range baseGDTBlocks {
		blk, ok := findMetaBlock(base.MetaBlocks, 1+uint64(b))
		if !ok {
			return nil, fmt.Errorf("%w: missing base GDT block %d", ErrInvalidFormat, b)
		}
		copy(newGDT[int(b)*BlockSize:int(b+1)*BlockSize], blk)
	}

	overrides := make(map[uint64][]byte)
	uuid := baseSB[sbOffUUID : sbOffUUID+16]
	totalFreeBlocks := binary.LittleEndian.Uint32(baseSB[sbOffFreeBlocksCount : sbOffFreeBlocksCount+4])
	totalFreeInodes := binary.LittleEndian.Uint32(baseSB[sbOffFreeInodesCount : sbOffFreeInodesCount+4])

	for g := range baseGroups {
		if !hasSuper(uint32(g)) {
			continue
		}
		gd := newGDT[g*groupDescSize:]
		bbLBA := uint64(binary.LittleEndian.Uint32(gd[gdOffBlockBitmapLo : gdOffBlockBitmapLo+4]))
		startLBA := g * uint64(blocksPerGroup)
		if bbLBA < startLBA+1+uint64(targetGDTBlocks) {
			return nil, fmt.Errorf("%w: group %d lacks reserved GDT space for %d blocks", ErrInvalidFormat, g, targetGDTBlocks)
		}
		if targetGDTBlocks > baseGDTBlocks {
			deltaUsed := targetGDTBlocks - baseGDTBlocks
			if binary.LittleEndian.Uint16(gd[gdOffFlags:gdOffFlags+2])&bgFlagBlockUninit == 0 {
				origBB, ok := findMetaBlock(base.MetaBlocks, bbLBA)
				if !ok {
					return nil, fmt.Errorf("%w: missing block bitmap at LBA %d", ErrInvalidFormat, bbLBA)
				}
				bb := bytes.Clone(origBB)
				for off := 1 + baseGDTBlocks; off < 1+targetGDTBlocks; off++ {
					bb[off/8] |= 1 << (off % 8)
				}
				overrides[bbLBA] = bb
			}
			freeBlks := binary.LittleEndian.Uint16(gd[gdOffFreeBlocksCount : gdOffFreeBlocksCount+2])
			binary.LittleEndian.PutUint16(gd[gdOffFreeBlocksCount:gdOffFreeBlocksCount+2], freeBlks-uint16(deltaUsed))
			binary.LittleEndian.PutUint16(gd[gdOffChecksum:gdOffChecksum+2], groupDescChecksum(uuid, uint32(g), gd))
			totalFreeBlocks -= deltaUsed
		}
	}

	for g := baseGroups; g < targetGroups; g++ {
		startLBA := g * uint64(blocksPerGroup)
		var metaOff uint32
		if hasSuper(uint32(g)) {
			metaOff = 1 + targetGDTBlocks
		}
		bbLBA := startLBA + uint64(metaOff)
		ibLBA := startLBA + uint64(metaOff+1)
		itLBA := startLBA + uint64(metaOff+2)
		freeBlks := uint16(blocksPerGroup - metaOff - 2 - itableBlocks)

		gd := newGDT[g*groupDescSize:]
		binary.LittleEndian.PutUint32(gd[gdOffBlockBitmapLo:gdOffBlockBitmapLo+4], uint32(bbLBA))
		binary.LittleEndian.PutUint32(gd[gdOffInodeBitmapLo:gdOffInodeBitmapLo+4], uint32(ibLBA))
		binary.LittleEndian.PutUint32(gd[gdOffInodeTableLo:gdOffInodeTableLo+4], uint32(itLBA))
		binary.LittleEndian.PutUint16(gd[gdOffFreeBlocksCount:gdOffFreeBlocksCount+2], freeBlks)
		binary.LittleEndian.PutUint16(gd[gdOffFreeInodesCount:gdOffFreeInodesCount+2], uint16(inodesPerGroup))
		binary.LittleEndian.PutUint16(gd[gdOffFlags:gdOffFlags+2], bgFlagInodeUninit|bgFlagBlockUninit|bgFlagInodeZeroed)
		binary.LittleEndian.PutUint16(gd[gdOffItableUnused:gdOffItableUnused+2], uint16(inodesPerGroup))
		binary.LittleEndian.PutUint16(gd[gdOffChecksum:gdOffChecksum+2], groupDescChecksum(uuid, uint32(g), gd))

		totalFreeBlocks += uint32(freeBlks)
		totalFreeInodes += inodesPerGroup
	}

	var targetJournalBlocks uint32
	switch {
	case aligned >= 32<<30:
		targetJournalBlocks = 122880
	case aligned >= 16<<30:
		targetJournalBlocks = 65536
	case aligned >= 4<<30:
		targetJournalBlocks = 32768
	}

	updatedSB := bytes.Clone(baseSB)
	if targetJournalBlocks > 0 {
		var availExpanded uint32
		for g := baseGroups; g < min(targetGroups, baseGroups+uint64(extentMaxEntriesInode)); g++ {
			gd := newGDT[g*groupDescSize:]
			availExpanded += uint32(binary.LittleEndian.Uint16(gd[gdOffFreeBlocksCount : gdOffFreeBlocksCount+2]))
		}
		if availExpanded >= targetJournalBlocks {
			it0LBA := uint64(binary.LittleEndian.Uint32(newGDT[gdOffInodeTableLo : gdOffInodeTableLo+4]))
			origIT0, ok := findMetaBlock(base.MetaBlocks, it0LBA)
			if !ok {
				return nil, fmt.Errorf("%w: missing group 0 inode table block at LBA %d", ErrInvalidFormat, it0LBA)
			}
			jInoOff := int(journalIno-1) * inodeSize
			oldJBlock := origIT0[jInoOff+inoOffBlock : jInoOff+inoOffBlock+inodeBlockBytes]
			oldEntries := int(binary.LittleEndian.Uint16(oldJBlock[2:4]))
			for i := range oldEntries {
				e := oldJBlock[extentHeaderSize+i*extentEntrySize:]
				length := uint32(binary.LittleEndian.Uint16(e[4:6]))
				physLBA := uint64(binary.LittleEndian.Uint32(e[8:12])) | (uint64(binary.LittleEndian.Uint16(e[6:8])) << 32)
				g := physLBA / uint64(blocksPerGroup)
				startOff := uint32(physLBA % uint64(blocksPerGroup))
				gd := newGDT[g*groupDescSize:]
				bbLBA := uint64(binary.LittleEndian.Uint32(gd[gdOffBlockBitmapLo : gdOffBlockBitmapLo+4]))
				bb, ok := overrides[bbLBA]
				if !ok {
					origBB, found := findMetaBlock(base.MetaBlocks, bbLBA)
					if !found {
						return nil, fmt.Errorf("%w: missing block bitmap at LBA %d", ErrInvalidFormat, bbLBA)
					}
					bb = bytes.Clone(origBB)
					overrides[bbLBA] = bb
				}
				for off := startOff; off < startOff+length; off++ {
					bb[off/8] &^= 1 << (off % 8)
				}
				freeBlks := binary.LittleEndian.Uint16(gd[gdOffFreeBlocksCount : gdOffFreeBlocksCount+2])
				binary.LittleEndian.PutUint16(gd[gdOffFreeBlocksCount:gdOffFreeBlocksCount+2], freeBlks+uint16(length))
				binary.LittleEndian.PutUint16(gd[gdOffChecksum:gdOffChecksum+2], groupDescChecksum(uuid, uint32(g), gd))
				totalFreeBlocks += length
			}

			newLeaves := make([]extentLeaf, 0, extentMaxEntriesInode)
			var logicalOff uint32
			for g := baseGroups; logicalOff < targetJournalBlocks; g++ {
				gd := newGDT[g*groupDescSize:]
				freeBlks := uint32(binary.LittleEndian.Uint16(gd[gdOffFreeBlocksCount : gdOffFreeBlocksCount+2]))
				firstDataOff := uint32(blocksPerGroup) - freeBlks
				take := min(targetJournalBlocks-logicalOff, freeBlks)
				bbLBA := uint64(binary.LittleEndian.Uint32(gd[gdOffBlockBitmapLo : gdOffBlockBitmapLo+4]))
				bb := make([]byte, BlockSize)
				for off := range firstDataOff + take {
					bb[off/8] |= 1 << (off % 8)
				}
				overrides[bbLBA] = bb

				binary.LittleEndian.PutUint16(gd[gdOffFreeBlocksCount:gdOffFreeBlocksCount+2], uint16(freeBlks-take))
				binary.LittleEndian.PutUint16(gd[gdOffFlags:gdOffFlags+2], bgFlagInodeUninit|bgFlagInodeZeroed)
				binary.LittleEndian.PutUint16(gd[gdOffChecksum:gdOffChecksum+2], groupDescChecksum(uuid, uint32(g), gd))
				totalFreeBlocks -= take

				newLeaves = append(newLeaves, extentLeaf{
					LogicalBlock:  logicalOff,
					Length:        uint16(take),
					PhysicalBlock: g*uint64(blocksPerGroup) + uint64(firstDataOff),
				})
				logicalOff += take
			}

			var newJRootBlock [inodeBlockBytes]byte
			encodeExtentLeafBlock(newJRootBlock[:], newLeaves, extentMaxEntriesInode)

			jSB := make([]byte, BlockSize)
			binary.BigEndian.PutUint32(jSB[0x00:0x04], jbd2Magic)
			binary.BigEndian.PutUint32(jSB[0x04:0x08], jbd2SuperblockV2)
			binary.BigEndian.PutUint32(jSB[0x0C:0x10], BlockSize)
			binary.BigEndian.PutUint32(jSB[0x10:0x14], targetJournalBlocks)
			binary.BigEndian.PutUint32(jSB[0x14:0x18], 1)
			binary.BigEndian.PutUint32(jSB[0x18:0x1C], 1)
			copy(jSB[0x30:0x40], uuid)
			binary.BigEndian.PutUint32(jSB[0x40:0x44], 1)
			overrides[newLeaves[0].PhysicalBlock] = jSB

			it0 := bytes.Clone(origIT0)
			encodeInode(it0[jInoOff:jInoOff+inodeSize], rawInode{
				Mode:       kindMode[KindRegular] | 0o600,
				LinksCount: 1,
				Size:       uint64(targetJournalBlocks) * BlockSize,
				Blocks512:  uint64(targetJournalBlocks) * (BlockSize / sectorSize),
				Flags:      inodeFlagExtents,
				Block:      newJRootBlock,
			})
			overrides[it0LBA] = it0

			copy(updatedSB[sbOffJnlBlocks:sbOffJnlBlocks+inodeBlockBytes], newJRootBlock[:])
			binary.LittleEndian.PutUint32(updatedSB[sbOffJnlBlocks+64:sbOffJnlBlocks+68], targetJournalBlocks*BlockSize)
		}
	}

	if featureCompat := binary.LittleEndian.Uint32(updatedSB[sbOffFeatureCompat : sbOffFeatureCompat+4]); featureCompat&featureCompatOrphanFile == 0 {
		for g := baseGroups; g < targetGroups; g++ {
			gd := newGDT[g*groupDescSize:]
			freeBlks := uint32(binary.LittleEndian.Uint16(gd[gdOffFreeBlocksCount : gdOffFreeBlocksCount+2]))
			if freeBlks < orphanFileBlocks {
				continue
			}

			orphanIno := uint32(g*uint64(inodesPerGroup) + 1)
			bbLBA := uint64(binary.LittleEndian.Uint32(gd[gdOffBlockBitmapLo : gdOffBlockBitmapLo+4]))
			ibLBA := uint64(binary.LittleEndian.Uint32(gd[gdOffInodeBitmapLo : gdOffInodeBitmapLo+4]))
			itLBA := uint64(binary.LittleEndian.Uint32(gd[gdOffInodeTableLo : gdOffInodeTableLo+4]))

			firstDataOff := uint32(blocksPerGroup) - freeBlks
			bb := make([]byte, BlockSize)
			for off := range firstDataOff + orphanFileBlocks {
				bb[off/8] |= 1 << (off % 8)
			}
			overrides[bbLBA] = bb

			ib := make([]byte, BlockSize)
			ib[0] = 1
			for b := inodesPerGroup / 8; b < BlockSize; b++ {
				ib[b] = 0xFF
			}
			overrides[ibLBA] = ib

			physStart := g*uint64(blocksPerGroup) + uint64(firstDataOff)
			orphanBlk := make([]byte, BlockSize)
			binary.LittleEndian.PutUint32(orphanBlk[BlockSize-8:BlockSize-4], orphanBlockMagic)
			for i := range orphanFileBlocks {
				overrides[physStart+uint64(i)] = orphanBlk
			}

			var orphanRootBlock [inodeBlockBytes]byte
			encodeExtentLeafBlock(orphanRootBlock[:], []extentLeaf{{
				LogicalBlock:  0,
				Length:        uint16(orphanFileBlocks),
				PhysicalBlock: physStart,
			}}, extentMaxEntriesInode)
			it := make([]byte, BlockSize)
			encodeInode(it[:inodeSize], rawInode{
				Mode:       kindMode[KindRegular] | 0o600,
				LinksCount: 1,
				Size:       uint64(orphanFileBlocks) * BlockSize,
				Blocks512:  uint64(orphanFileBlocks) * (BlockSize / sectorSize),
				Flags:      inodeFlagExtents,
				Block:      orphanRootBlock,
			})
			overrides[itLBA] = it

			binary.LittleEndian.PutUint16(gd[gdOffFreeBlocksCount:gdOffFreeBlocksCount+2], uint16(freeBlks-orphanFileBlocks))
			binary.LittleEndian.PutUint16(gd[gdOffFreeInodesCount:gdOffFreeInodesCount+2], uint16(inodesPerGroup-1))
			binary.LittleEndian.PutUint16(gd[gdOffFlags:gdOffFlags+2], bgFlagInodeZeroed)
			binary.LittleEndian.PutUint16(gd[gdOffItableUnused:gdOffItableUnused+2], uint16(inodesPerGroup-1))
			binary.LittleEndian.PutUint16(gd[gdOffChecksum:gdOffChecksum+2], groupDescChecksum(uuid, uint32(g), gd))

			totalFreeBlocks -= orphanFileBlocks
			totalFreeInodes--

			binary.LittleEndian.PutUint32(updatedSB[sbOffFeatureCompat:sbOffFeatureCompat+4], featureCompat|featureCompatOrphanFile)
			binary.LittleEndian.PutUint32(updatedSB[sbOffOrphanFileInum:sbOffOrphanFileInum+4], orphanIno)
			break
		}
	}

	binary.LittleEndian.PutUint32(updatedSB[sbOffInodesCount:sbOffInodesCount+4], uint32(targetGroups*uint64(inodesPerGroup)))
	binary.LittleEndian.PutUint32(updatedSB[sbOffBlocksCount:sbOffBlocksCount+4], uint32(targetGroups*uint64(blocksPerGroup)))
	binary.LittleEndian.PutUint32(updatedSB[sbOffFreeBlocksCount:sbOffFreeBlocksCount+4], totalFreeBlocks)
	binary.LittleEndian.PutUint32(updatedSB[sbOffFreeInodesCount:sbOffFreeInodesCount+4], totalFreeInodes)

	for g := range targetGroups {
		if !hasSuper(uint32(g)) {
			continue
		}
		startLBA := g * uint64(blocksPerGroup)
		blk := make([]byte, BlockSize)
		sbOff := 0
		if g == 0 {
			sbOff = superblockOffset
		}
		copy(blk[sbOff:sbOff+superblockSize], updatedSB)
		binary.LittleEndian.PutUint16(blk[sbOff+sbOffBlockGroupNr:sbOff+sbOffBlockGroupNr+2], uint16(g))
		overrides[startLBA] = blk
		for b := range targetGDTBlocks {
			overrides[startLBA+1+uint64(b)] = newGDT[int(b)*BlockSize : int(b+1)*BlockSize]
		}
	}

	return &ExpandedOverlay{
		DiskSizeBytes: aligned,
		MetaOverrides: overrides,
	}, nil
}

func findMetaBlock(blocks []MetaBlock, lba uint64) ([]byte, bool) {
	idx, ok := slices.BinarySearchFunc(blocks, lba, func(b MetaBlock, target uint64) int {
		return cmp.Compare(b.LBA, target)
	})
	if !ok {
		return nil, false
	}
	return blocks[idx].Data, true
}
