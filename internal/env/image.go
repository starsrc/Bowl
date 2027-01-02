package env

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"slices"
	"sort"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/objectstore"
)

var _ io.ReaderAt = (*Image)(nil)

type Image struct {
	version       string
	diskSize      int64
	blockSize     uint32
	metaOverrides map[uint64][]byte
	metaBlocks    []ext4meta.MetaBlock
	dataRuns      []ext4meta.DataRun
	diskDelta     []DiskDeltaRun
	objects       *objectstore.Store
}

func (img *Image) Version() string   { return img.version }
func (img *Image) Size() int64       { return img.diskSize }
func (img *Image) BlockSize() uint32 { return img.blockSize }

func (img *Image) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", ErrInvalidInput, off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= img.diskSize {
		return 0, io.EOF
	}

	var eofErr error
	req := p
	if int64(len(req)) > img.diskSize-off {
		req = p[:img.diskSize-off]
		eofErr = io.EOF
	}

	blockSize := int64(img.blockSize)
	uBlockSize := uint64(img.blockSize)
	ctx := context.Background()
	done := 0
	for done < len(req) {
		curOff := off + int64(done)
		lba := uint64(curOff / blockSize)
		inBlkOff := curOff % blockSize
		take := min(int64(len(req)-done), blockSize-inBlkOff)

		if run, ok := img.findDiskDeltaRun(lba); ok {
			runEnd := int64((run.StartLBA + run.BlockCount) * uBlockSize)
			span := min(int64(len(req)-done), runEnd-curOff)
			if run.Zeroed {
				clear(req[done : done+int(span)])
			} else {
				relOff := curOff - int64(run.StartLBA*uBlockSize)
				if _, err := objectstore.ReadExact(ctx, img.objects, run.Key, req[done:done+int(span)], run.ObjectOffset+relOff); err != nil {
					return 0, fmt.Errorf("read disk delta %s at offset %d: %w", run.Key, run.ObjectOffset+relOff, err)
				}
			}
			done += int(span)
			continue
		}

		if blk, ok := img.findMetaBlock(lba); ok {
			copy(req[done:done+int(take)], blk[inBlkOff:inBlkOff+take])
			done += int(take)
			continue
		}

		segStartOff := done
		segEndOff := done + int(take)
		for segEndOff < len(req) {
			nextOff := off + int64(segEndOff)
			nextLBA := uint64(nextOff / blockSize)
			if _, ok := img.findDiskDeltaRun(nextLBA); ok {
				break
			}
			if _, ok := img.findMetaBlock(nextLBA); ok {
				break
			}
			segEndOff += int(min(int64(len(req)-segEndOff), blockSize-(nextOff%blockSize)))
		}

		segStart := uint64(curOff)
		segEnd := uint64(off + int64(segEndOff))
		segDst := req[segStartOff:segEndOff]
		startLBA := segStart / uBlockSize
		endLBA := (segEnd - 1) / uBlockSize
		idx := sort.Search(len(img.dataRuns), func(i int) bool {
			return img.dataRuns[i].StartLBA+img.dataRuns[i].BlockCount > startLBA
		})

		var covered uint64
		for i := idx; i < len(img.dataRuns); i++ {
			r := img.dataRuns[i]
			if r.StartLBA > endLBA {
				break
			}
			diskValidStart := r.StartLBA*uBlockSize + uint64(r.BlockOffset)
			diskValidEnd := diskValidStart + r.ValidBytes
			overlapStart := max(segStart, diskValidStart)
			overlapEnd := min(segEnd, diskValidEnd)
			if overlapStart >= overlapEnd {
				continue
			}
			dstStart := overlapStart - segStart
			dstEnd := overlapEnd - segStart
			if dstStart > covered {
				clear(segDst[covered:dstStart])
			}
			if dstEnd > covered {
				covered = dstEnd
			}
			relOff := int64(overlapStart - diskValidStart)
			if _, err := objectstore.ReadExact(ctx, img.objects, r.Extent.Key, segDst[dstStart:dstEnd], r.Extent.ObjectOffset+relOff); err != nil {
				return 0, fmt.Errorf("read extent %s at offset %d: %w", r.Extent.Key, relOff, err)
			}
		}
		if covered < uint64(len(segDst)) {
			clear(segDst[covered:])
		}
		done = segEndOff
	}
	return len(req), eofErr
}

func (img *Image) findDiskDeltaRun(lba uint64) (DiskDeltaRun, bool) {
	idx := sort.Search(len(img.diskDelta), func(i int) bool {
		return img.diskDelta[i].StartLBA+img.diskDelta[i].BlockCount > lba
	})
	if idx < len(img.diskDelta) && img.diskDelta[idx].StartLBA <= lba {
		return img.diskDelta[idx], true
	}
	return DiskDeltaRun{}, false
}

func (img *Image) findMetaBlock(lba uint64) ([]byte, bool) {
	if blk, ok := img.metaOverrides[lba]; ok {
		return blk, true
	}
	if idx, ok := slices.BinarySearchFunc(img.metaBlocks, lba, func(b ext4meta.MetaBlock, target uint64) int {
		return cmp.Compare(b.LBA, target)
	}); ok {
		return img.metaBlocks[idx].Data, true
	}
	return nil, false
}
