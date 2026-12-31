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
			origBB, ok := findMetaBlock(base.MetaBlocks, bbLBA)
			if !ok {
				return nil, fmt.Errorf("%w: missing block bitmap at LBA %d", ErrInvalidFormat, bbLBA)
			}
			bb := bytes.Clone(origBB)
			var deltaUsed uint32
			for off := 1 + baseGDTBlocks; off < 1+targetGDTBlocks; off++ {
				bit := byte(1 << (off % 8))
				if bb[off/8]&bit == 0 {
					bb[off/8] |= bit
					deltaUsed++
				}
			}
			if deltaUsed > 0 {
				freeBlks := binary.LittleEndian.Uint16(gd[gdOffFreeBlocksCount : gdOffFreeBlocksCount+2])
				binary.LittleEndian.PutUint16(gd[gdOffFreeBlocksCount:gdOffFreeBlocksCount+2], freeBlks-uint16(deltaUsed))
				totalFreeBlocks -= deltaUsed
				overrides[bbLBA] = bb
			}
		}
	}

	emptyInodeBitmap := make([]byte, BlockSize)
	for b := inodesPerGroup / 8; b < BlockSize; b++ {
		emptyInodeBitmap[b] = 0xFF
	}
	nonSuperFirstData := 2 + itableBlocks
	emptyNonSuperBB := make([]byte, BlockSize)
	for off := range nonSuperFirstData {
		emptyNonSuperBB[off/8] |= 1 << (off % 8)
	}
	superFirstData := 1 + targetGDTBlocks + 2 + itableBlocks
	emptySuperBB := make([]byte, BlockSize)
	for off := range superFirstData {
		emptySuperBB[off/8] |= 1 << (off % 8)
	}

	for g := baseGroups; g < targetGroups; g++ {
		startLBA := g * uint64(blocksPerGroup)
		var metaOff uint32
		bb := emptyNonSuperBB
		firstData := nonSuperFirstData
		if hasSuper(uint32(g)) {
			metaOff = 1 + targetGDTBlocks
			bb = emptySuperBB
			firstData = superFirstData
		}
		bbLBA := startLBA + uint64(metaOff)
		ibLBA := startLBA + uint64(metaOff+1)
		itLBA := startLBA + uint64(metaOff+2)
		freeBlks := uint16(blocksPerGroup - firstData)

		gd := newGDT[g*groupDescSize:]
		binary.LittleEndian.PutUint32(gd[gdOffBlockBitmapLo:gdOffBlockBitmapLo+4], uint32(bbLBA))
		binary.LittleEndian.PutUint32(gd[gdOffInodeBitmapLo:gdOffInodeBitmapLo+4], uint32(ibLBA))
		binary.LittleEndian.PutUint32(gd[gdOffInodeTableLo:gdOffInodeTableLo+4], uint32(itLBA))
		binary.LittleEndian.PutUint16(gd[gdOffFreeBlocksCount:gdOffFreeBlocksCount+2], freeBlks)
		binary.LittleEndian.PutUint16(gd[gdOffFreeInodesCount:gdOffFreeInodesCount+2], uint16(inodesPerGroup))

		overrides[bbLBA] = bb
		overrides[ibLBA] = emptyInodeBitmap
		totalFreeBlocks += uint32(freeBlks)
		totalFreeInodes += inodesPerGroup
	}

	updatedSB := bytes.Clone(baseSB)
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
