package ext4meta

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

type logicalRun struct {
	startBlk uint32
	endBlk   uint32
}

type blockMapping struct {
	logicalStart  uint32
	physicalStart uint64
	count         uint32
}

func (s *synthesizer) buildExtentTree(leaves []ExtentLeaf) ([inodeBlockBytes]byte, []uint64, error) {
	var root [inodeBlockBytes]byte
	split := splitExtentLeaves(leaves)

	if len(split) <= int(ExtentMaxEntriesInode) {
		if err := encodeExtentLeafBlock(root[:], split, ExtentMaxEntriesInode); err != nil {
			return root, nil, err
		}
		return root, nil, nil
	}

	indices, treeLBAs, err := s.writeExtentLeafBlocks(split)
	if err != nil {
		return root, nil, err
	}

	depth := uint16(1)
	for len(indices) > int(ExtentMaxEntriesInode) {
		if depth >= ExtentMaxDepth {
			return root, nil, fmt.Errorf("%w: extent tree exceeds max depth %d", ErrInvalidFormat, ExtentMaxDepth)
		}
		next, levelLBAs, err := s.packExtentIndexLevel(indices, depth)
		if err != nil {
			return root, nil, err
		}
		indices = next
		treeLBAs = append(treeLBAs, levelLBAs...)
		depth++
	}

	if err := encodeExtentIndexBlock(root[:], indices, ExtentMaxEntriesInode, depth); err != nil {
		return root, nil, err
	}
	return root, treeLBAs, nil
}

func splitExtentLeaves(leaves []ExtentLeaf) []ExtentLeaf {
	split := make([]ExtentLeaf, 0, len(leaves))
	for _, lf := range leaves {
		rem := uint32(lf.Length)
		lBlk := lf.LogicalBlock
		pBlk := lf.PhysicalBlock
		for rem > 0 {
			chunk := min(rem, ExtentMaxInitLen)
			split = append(split, ExtentLeaf{
				LogicalBlock:  lBlk,
				Length:        uint16(chunk),
				Unwritten:     lf.Unwritten,
				PhysicalBlock: pBlk,
			})
			lBlk += chunk
			pBlk += uint64(chunk)
			rem -= chunk
		}
	}
	return split
}

func (s *synthesizer) writeExtentLeafBlocks(leaves []ExtentLeaf) ([]ExtentIndex, []uint64, error) {
	var indices []ExtentIndex
	var lbas []uint64
	for start := 0; start < len(leaves); start += int(extentMaxEntriesBlock) {
		end := min(start+int(extentMaxEntriesBlock), len(leaves))
		chunk := leaves[start:end]
		lba, blk, err := s.allocSingleMetaBlock()
		if err != nil {
			return nil, nil, err
		}
		if err := encodeExtentLeafBlock(blk, chunk, extentMaxEntriesBlock); err != nil {
			return nil, nil, err
		}
		lbas = append(lbas, lba)
		indices = append(indices, ExtentIndex{
			LogicalBlock: chunk[0].LogicalBlock,
			LeafBlock:    lba,
		})
	}
	return indices, lbas, nil
}

func (s *synthesizer) packExtentIndexLevel(indices []ExtentIndex, depth uint16) ([]ExtentIndex, []uint64, error) {
	var next []ExtentIndex
	var lbas []uint64
	for start := 0; start < len(indices); start += int(extentMaxEntriesBlock) {
		end := min(start+int(extentMaxEntriesBlock), len(indices))
		chunk := indices[start:end]
		lba, blk, err := s.allocSingleMetaBlock()
		if err != nil {
			return nil, nil, err
		}
		if err := encodeExtentIndexBlock(blk, chunk, extentMaxEntriesBlock, depth); err != nil {
			return nil, nil, err
		}
		lbas = append(lbas, lba)
		next = append(next, ExtentIndex{
			LogicalBlock: chunk[0].LogicalBlock,
			LeafBlock:    lba,
		})
	}
	return next, lbas, nil
}

func encodeExtentLeafBlock(dst []byte, leaves []ExtentLeaf, maxEntries uint16) error {
	if err := EncodeExtentHeader(dst[0:ExtentHeaderSize], ExtentHeader{
		Magic:   ExtentMagic,
		Entries: uint16(len(leaves)),
		Max:     maxEntries,
		Depth:   0,
	}); err != nil {
		return err
	}
	for i, lf := range leaves {
		off := ExtentHeaderSize + i*ExtentEntrySize
		if err := EncodeExtentLeaf(dst[off:off+ExtentEntrySize], lf); err != nil {
			return err
		}
	}
	return nil
}

func encodeExtentIndexBlock(dst []byte, indices []ExtentIndex, maxEntries, depth uint16) error {
	if err := EncodeExtentHeader(dst[0:ExtentHeaderSize], ExtentHeader{
		Magic:   ExtentMagic,
		Entries: uint16(len(indices)),
		Max:     maxEntries,
		Depth:   depth,
	}); err != nil {
		return err
	}
	for i, idx := range indices {
		off := ExtentHeaderSize + i*ExtentEntrySize
		if err := encodeExtentIndex(dst[off:off+ExtentEntrySize], idx); err != nil {
			return err
		}
	}
	return nil
}

func mergeLogicalBlockRuns(extents []fstree.FileExtent) []logicalRun {
	if len(extents) == 0 {
		return nil
	}
	sorted := slices.Clone(extents)
	slices.SortFunc(sorted, func(a, b fstree.FileExtent) int {
		return cmp.Compare(a.FileOffset, b.FileOffset)
	})
	var runs []logicalRun
	for _, ext := range sorted {
		if ext.Length <= 0 || ext.FileOffset < 0 {
			continue
		}
		sBlk := uint32(ext.FileOffset / BlockSize)
		eBlk := uint32((ext.FileOffset + ext.Length + BlockSize - 1) / BlockSize)
		if len(runs) > 0 && sBlk <= runs[len(runs)-1].endBlk {
			runs[len(runs)-1].endBlk = max(runs[len(runs)-1].endBlk, eBlk)
		} else {
			runs = append(runs, logicalRun{startBlk: sBlk, endBlk: eBlk})
		}
	}
	return runs
}

func mapExtentsToDataRuns(extents []fstree.FileExtent, mappings []blockMapping) []DataRun {
	if len(extents) == 0 || len(mappings) == 0 {
		return nil
	}
	sorted := slices.Clone(extents)
	slices.SortFunc(sorted, func(a, b fstree.FileExtent) int {
		return cmp.Compare(a.FileOffset, b.FileOffset)
	})

	blockTouchCount := make(map[uint32]int)
	for _, ext := range sorted {
		if ext.Length <= 0 || ext.FileOffset < 0 {
			continue
		}
		firstBlk := uint32(ext.FileOffset / BlockSize)
		lastBlk := uint32((ext.FileOffset + ext.Length - 1) / BlockSize)
		blockTouchCount[firstBlk]++
		if lastBlk != firstBlk {
			blockTouchCount[lastBlk]++
		}
	}

	var out []DataRun
	for _, ext := range sorted {
		if ext.Length <= 0 || ext.FileOffset < 0 {
			continue
		}
		curFileOff := ext.FileOffset
		endFileOff := ext.FileOffset + ext.Length
		curObjOff := ext.ObjectOffset

		for curFileOff < endFileOff {
			curBlk := uint32(curFileOff / BlockSize)
			inBlkOff := curFileOff % BlockSize
			m, ok := findBlockMapping(mappings, curBlk)
			if !ok {
				break
			}
			physLBA := m.physicalStart + uint64(curBlk-m.logicalStart)
			mEndBlk := m.logicalStart + m.count

			if inBlkOff != 0 || blockTouchCount[curBlk] > 1 {
				segEnd := min(endFileOff, int64(curBlk+1)*BlockSize)
				segLen := segEnd - curFileOff
				out = append(out, DataRun{
					StartLBA:   physLBA,
					BlockCount: 1,
					Extent: fstree.FileExtent{
						FileOffset:   curFileOff,
						Length:       segLen,
						Key:          ext.Key,
						ObjectOffset: curObjOff,
					},
					ValidBytes:  uint64(segLen),
					BlockOffset: uint32(inBlkOff),
				})
				curFileOff += segLen
				curObjOff += segLen
				continue
			}

			extEndBlk := uint32((endFileOff + BlockSize - 1) / BlockSize)
			maxContigEndBlk := min(mEndBlk, extEndBlk)

			runEndBlk := curBlk + 1
			for runEndBlk < maxContigEndBlk && blockTouchCount[runEndBlk] <= 1 {
				runEndBlk++
			}

			segEnd := min(endFileOff, int64(runEndBlk)*BlockSize)
			segLen := segEnd - curFileOff
			blkCount := uint64((segLen + BlockSize - 1) / BlockSize)
			out = append(out, DataRun{
				StartLBA:   physLBA,
				BlockCount: blkCount,
				Extent: fstree.FileExtent{
					FileOffset:   curFileOff,
					Length:       segLen,
					Key:          ext.Key,
					ObjectOffset: curObjOff,
				},
				ValidBytes:  uint64(segLen),
				BlockOffset: 0,
			})
			curFileOff += segLen
			curObjOff += segLen
		}
	}
	return out
}

func findBlockMapping(mappings []blockMapping, logicalBlk uint32) (blockMapping, bool) {
	idx, ok := slices.BinarySearchFunc(mappings, logicalBlk, func(m blockMapping, target uint32) int {
		if uint64(m.logicalStart)+uint64(m.count) <= uint64(target) {
			return -1
		}
		if m.logicalStart > target {
			return 1
		}
		return 0
	})
	if !ok {
		return blockMapping{}, false
	}
	return mappings[idx], true
}
