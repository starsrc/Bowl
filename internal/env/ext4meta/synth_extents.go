package ext4meta

import (
	"cmp"
	"encoding/binary"
	"slices"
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

func (s *synthesizer) buildExtentTree(leaves []extentLeaf) ([inodeBlockBytes]byte, uint64, error) {
	var root [inodeBlockBytes]byte
	if len(leaves) <= int(extentMaxEntriesInode) {
		encodeExtentLeafBlock(root[:], leaves, extentMaxEntriesInode)
		return root, 0, nil
	}

	var indices []extentIndex
	var treeBlocks uint64
	for start := 0; start < len(leaves); start += int(extentMaxEntriesBlock) {
		chunk := leaves[start:min(start+int(extentMaxEntriesBlock), len(leaves))]
		lba, blk, err := s.allocSingleMetaBlock()
		if err != nil {
			return root, 0, err
		}
		encodeExtentLeafBlock(blk, chunk, extentMaxEntriesBlock)
		treeBlocks++
		indices = append(indices, extentIndex{LogicalBlock: chunk[0].LogicalBlock, LeafBlock: lba})
	}

	depth := uint16(1)
	for len(indices) > int(extentMaxEntriesInode) {
		var next []extentIndex
		for start := 0; start < len(indices); start += int(extentMaxEntriesBlock) {
			chunk := indices[start:min(start+int(extentMaxEntriesBlock), len(indices))]
			lba, blk, err := s.allocSingleMetaBlock()
			if err != nil {
				return root, 0, err
			}
			encodeExtentIndexBlock(blk, chunk, extentMaxEntriesBlock, depth)
			treeBlocks++
			next = append(next, extentIndex{LogicalBlock: chunk[0].LogicalBlock, LeafBlock: lba})
		}
		indices = next
		depth++
	}

	encodeExtentIndexBlock(root[:], indices, extentMaxEntriesInode, depth)
	return root, treeBlocks, nil
}

func encodeExtentLeafBlock(dst []byte, leaves []extentLeaf, maxEntries uint16) {
	encodeExtentHeader(dst[0:extentHeaderSize], uint16(len(leaves)), maxEntries, 0)
	for i, lf := range leaves {
		e := dst[extentHeaderSize+i*extentEntrySize:]
		binary.LittleEndian.PutUint32(e[0:4], lf.LogicalBlock)
		binary.LittleEndian.PutUint16(e[4:6], lf.Length)
		binary.LittleEndian.PutUint16(e[6:8], uint16((lf.PhysicalBlock>>32)&0xFFFF))
		binary.LittleEndian.PutUint32(e[8:12], uint32(lf.PhysicalBlock&0xFFFFFFFF))
	}
}

func encodeExtentIndexBlock(dst []byte, indices []extentIndex, maxEntries, depth uint16) {
	encodeExtentHeader(dst[0:extentHeaderSize], uint16(len(indices)), maxEntries, depth)
	for i, idx := range indices {
		e := dst[extentHeaderSize+i*extentEntrySize:]
		binary.LittleEndian.PutUint32(e[0:4], idx.LogicalBlock)
		binary.LittleEndian.PutUint32(e[4:8], uint32(idx.LeafBlock&0xFFFFFFFF))
		binary.LittleEndian.PutUint16(e[8:10], uint16((idx.LeafBlock>>32)&0xFFFF))
	}
}

func mergeLogicalBlockRuns(extents []FileExtent) []logicalRun {
	if len(extents) == 0 {
		return nil
	}
	sorted := slices.Clone(extents)
	slices.SortFunc(sorted, func(a, b FileExtent) int {
		return cmp.Compare(a.FileOffset, b.FileOffset)
	})
	var runs []logicalRun
	for _, ext := range sorted {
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

func mapExtentsToDataRuns(extents []FileExtent, mappings []blockMapping) []DataRun {
	if len(extents) == 0 || len(mappings) == 0 {
		return nil
	}
	sorted := slices.Clone(extents)
	slices.SortFunc(sorted, func(a, b FileExtent) int {
		return cmp.Compare(a.FileOffset, b.FileOffset)
	})

	blockTouchCount := make(map[uint32]int)
	for _, ext := range sorted {
		firstBlk := uint32(ext.FileOffset / BlockSize)
		lastBlk := uint32((ext.FileOffset + ext.Length - 1) / BlockSize)
		blockTouchCount[firstBlk]++
		if lastBlk != firstBlk {
			blockTouchCount[lastBlk]++
		}
	}

	var out []DataRun
	for _, ext := range sorted {
		curFileOff := ext.FileOffset
		endFileOff := ext.FileOffset + ext.Length
		curObjOff := ext.ObjectOffset

		for curFileOff < endFileOff {
			curBlk := uint32(curFileOff / BlockSize)
			inBlkOff := curFileOff % BlockSize
			mIdx, _ := slices.BinarySearchFunc(mappings, curBlk, func(m blockMapping, target uint32) int {
				if uint64(m.logicalStart)+uint64(m.count) <= uint64(target) {
					return -1
				}
				if m.logicalStart > target {
					return 1
				}
				return 0
			})
			m := mappings[mIdx]
			physLBA := m.physicalStart + uint64(curBlk-m.logicalStart)
			mEndBlk := m.logicalStart + m.count

			if inBlkOff != 0 || blockTouchCount[curBlk] > 1 {
				segLen := min(endFileOff, int64(curBlk+1)*BlockSize) - curFileOff
				out = append(out, DataRun{
					StartLBA:   physLBA,
					BlockCount: 1,
					Extent: FileExtent{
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

			segLen := min(endFileOff, int64(runEndBlk)*BlockSize) - curFileOff
			out = append(out, DataRun{
				StartLBA:   physLBA,
				BlockCount: uint64((segLen + BlockSize - 1) / BlockSize),
				Extent: FileExtent{
					FileOffset:   curFileOff,
					Length:       segLen,
					Key:          ext.Key,
					ObjectOffset: curObjOff,
				},
				ValidBytes: uint64(segLen),
			})
			curFileOff += segLen
			curObjOff += segLen
		}
	}
	return out
}
