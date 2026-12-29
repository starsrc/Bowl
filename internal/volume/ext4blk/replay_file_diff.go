package ext4blk

import (
	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type byteRange struct {
	off int64
	end int64
}

func appendMergedRange(runs []byteRange, off, end int64) []byteRange {
	if off >= end {
		return runs
	}
	if n := len(runs); n > 0 && runs[n-1].end >= off {
		if end > runs[n-1].end {
			runs[n-1].end = end
		}
		return runs
	}
	return append(runs, byteRange{off: off, end: end})
}

type extentCursor struct {
	leaves []ext4meta.ExtentLeaf
	idx    int
}

func (c *extentCursor) stateAt(logicalBlock, limit uint64) (written bool, phys, segEnd uint64) {
	for c.idx < len(c.leaves) {
		lf := c.leaves[c.idx]
		if lf.Length != 0 && uint64(lf.LogicalBlock)+uint64(lf.Length) > logicalBlock {
			break
		}
		c.idx++
	}
	if c.idx < len(c.leaves) && uint64(c.leaves[c.idx].LogicalBlock) <= logicalBlock {
		lf := c.leaves[c.idx]
		return !lf.Unwritten,
			lf.PhysicalBlock + (logicalBlock - uint64(lf.LogicalBlock)),
			min(uint64(lf.LogicalBlock)+uint64(lf.Length), limit)
	}
	if c.idx < len(c.leaves) {
		return false, 0, min(uint64(c.leaves[c.idx].LogicalBlock), limit)
	}
	return false, 0, limit
}

type fileWritePlanner struct {
	curFS        *ParsedFS
	snap         *FrozenSnapshot
	dirtyRunsBuf []LBARun
}

func (p *fileWritePlanner) appendRegularFileWrites(
	dst []fstree.FileDataWrite,
	layerIno fstree.Ino,
	isNew bool,
	curIno *ParsedInode,
	prev *ext4meta.ManifestEntry,
) ([]fstree.FileDataWrite, bool) {
	if isNew || prev == nil {
		return p.appendNewFileWrites(dst, layerIno, isNew, curIno)
	}
	return p.appendIncrementalFileWrites(dst, layerIno, curIno, prev)
}

func (p *fileWritePlanner) appendNewFileWrites(
	dst []fstree.FileDataWrite,
	layerIno fstree.Ino,
	isNew bool,
	curIno *ParsedInode,
) ([]fstree.FileDataWrite, bool) {
	startLen := len(dst)
	if curIno.Size <= 0 {
		if !isNew {
			dst = append(dst, fstree.FileDataWrite{
				Ino:     layerIno,
				Offset:  0,
				Size:    0,
				Replace: true,
			})
			return dst, true
		}
		return dst, false
	}

	blockSize := int64(p.curFS.BlockSize())
	var written []byteRange
	for _, lf := range curIno.Leaves {
		if lf.Unwritten || lf.Length == 0 {
			continue
		}
		start := int64(lf.LogicalBlock) * blockSize
		if start >= curIno.Size {
			break
		}
		end := min(int64(uint64(lf.LogicalBlock)+uint64(lf.Length))*blockSize, curIno.Size)
		written = appendMergedRange(written, start, end)
	}

	if len(written) == 1 && written[0].off == 0 && written[0].end == curIno.Size {
		dst = append(dst, fstree.FileDataWrite{
			Ino:     layerIno,
			Offset:  0,
			Size:    curIno.Size,
			Reader:  p.curFS.OpenFile(curIno),
			Replace: true,
		})
		return dst, true
	}

	var maxEnd int64
	for _, r := range written {
		dst = append(dst, fstree.FileDataWrite{
			Ino:    layerIno,
			Offset: r.off,
			Size:   r.end - r.off,
			Reader: p.curFS.OpenFileRange(curIno, r.off, r.end-r.off),
		})
		if r.end > maxEnd {
			maxEnd = r.end
		}
	}
	if maxEnd < curIno.Size {
		dst = append(dst, fstree.FileDataWrite{
			Ino:      layerIno,
			Offset:   curIno.Size,
			Truncate: true,
		})
	}
	return dst, len(dst) > startLen
}

func (p *fileWritePlanner) appendIncrementalFileWrites(
	dst []fstree.FileDataWrite,
	layerIno fstree.Ino,
	curIno *ParsedInode,
	prev *ext4meta.ManifestEntry,
) ([]fstree.FileDataWrite, bool) {
	startLen := len(dst)
	prevSize := max(prev.Attr.Size, 0)
	curSize := curIno.Size
	if curSize <= 0 {
		if prevSize > 0 {
			dst = append(dst, fstree.FileDataWrite{
				Ino:     layerIno,
				Offset:  0,
				Size:    0,
				Replace: true,
			})
			return dst, true
		}
		return dst, false
	}

	blockSizeU64 := p.curFS.BlockSize()
	blockSize := int64(blockSizeU64)
	totalCurBlocks := divCeil(uint64(curSize), blockSizeU64)
	prevFullBlocks := uint64(prevSize) / blockSizeU64
	prevTotalBlocks := divCeil(uint64(prevSize), blockSizeU64)

	curCursor := extentCursor{leaves: curIno.Leaves}
	prevCursor := extentCursor{leaves: prev.Ext4Leaves}

	var (
		dirtyData  []byteRange
		punchHoles []byteRange
	)

	for logicalBlock := uint64(0); logicalBlock < totalCurBlocks; {
		curWritten, curPhys, curSegEnd := curCursor.stateAt(logicalBlock, totalCurBlocks)
		prevWritten, prevPhys, prevSegEnd := prevCursor.stateAt(logicalBlock, totalCurBlocks)

		runEnd := min(curSegEnd, prevSegEnd)
		if logicalBlock < prevFullBlocks && prevFullBlocks < runEnd {
			runEnd = prevFullBlocks
		}
		if logicalBlock < prevTotalBlocks && prevTotalBlocks < runEnd {
			runEnd = prevTotalBlocks
		}

		step := runEnd - logicalBlock
		byteStart := int64(logicalBlock) * blockSize
		byteEnd := min(int64(runEnd)*blockSize, curSize)

		prevHasData := logicalBlock < prevTotalBlocks
		prevCoversCur := false
		if runEnd <= prevFullBlocks {
			prevCoversCur = true
		} else if prevHasData {
			prevValid := prevSize - byteStart
			curValid := byteEnd - byteStart
			prevCoversCur = curValid <= prevValid
		}

		if !curWritten {
			if prevHasData && prevWritten {
				punchHoles = appendMergedRange(punchHoles, byteStart, byteEnd)
			}
		} else if !prevCoversCur || !prevWritten || prevPhys != curPhys {
			dirtyData = appendMergedRange(dirtyData, byteStart, byteEnd)
		} else if p.snap.IsRangeDirty(curPhys, step) {
			runs := p.snap.AppendDirtyRuns(p.dirtyRunsBuf[:0], curPhys, step)
			p.dirtyRunsBuf = runs
			for _, dr := range runs {
				relStart := dr.StartLBA - curPhys
				dStart := int64(logicalBlock+relStart) * blockSize
				dEnd := min(int64(logicalBlock+relStart+dr.Count)*blockSize, curSize)
				dirtyData = appendMergedRange(dirtyData, dStart, dEnd)
			}
		}

		logicalBlock = runEnd
	}

	if len(punchHoles) == 0 && len(dirtyData) == 1 && dirtyData[0].off == 0 && dirtyData[0].end == curSize {
		dst = append(dst, fstree.FileDataWrite{
			Ino:     layerIno,
			Offset:  0,
			Size:    curSize,
			Reader:  p.curFS.OpenFile(curIno),
			Replace: true,
		})
		return dst, true
	}

	for _, ph := range punchHoles {
		dst = append(dst, fstree.FileDataWrite{
			Ino:       layerIno,
			Offset:    ph.off,
			Size:      ph.end - ph.off,
			PunchHole: true,
		})
	}

	var maxWriteEnd int64
	for _, dr := range dirtyData {
		dst = append(dst, fstree.FileDataWrite{
			Ino:    layerIno,
			Offset: dr.off,
			Size:   dr.end - dr.off,
			Reader: p.curFS.OpenFileRange(curIno, dr.off, dr.end-dr.off),
		})
		if dr.end > maxWriteEnd {
			maxWriteEnd = dr.end
		}
	}

	projectedSize := max(prevSize, maxWriteEnd)
	if projectedSize != curSize {
		dst = append(dst, fstree.FileDataWrite{
			Ino:      layerIno,
			Offset:   curSize,
			Truncate: true,
		})
	}

	return dst, len(dst) > startLen
}
