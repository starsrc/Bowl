package env

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/objectstore"
)

type extentReadReq struct {
	ext    ext4meta.FileExtent
	relOff int64
	dst    []byte
}

var _ io.ReaderAt = (*ReadOnlyImage)(nil)

type ReadOnlyImage struct {
	cache   *ImageCache
	entry   *cachedImage
	objects objectstore.Reader

	mu       sync.RWMutex
	released bool
}

func (img *ReadOnlyImage) Size() int64 {
	return img.entry.diskSize
}

func (img *ReadOnlyImage) BlockSize() uint32 {
	return img.entry.blockSize
}

func (img *ReadOnlyImage) Release() error {
	if img == nil || img.entry == nil {
		return nil
	}
	img.mu.Lock()
	if img.released {
		img.mu.Unlock()
		return nil
	}
	img.released = true
	img.mu.Unlock()
	if img.cache == nil {
		return img.entry.destroy()
	}
	return img.cache.releaseEntry(img.entry)
}

func (img *ReadOnlyImage) ReadAt(p []byte, off int64) (int, error) {
	img.mu.RLock()
	defer img.mu.RUnlock()

	if img.released {
		return 0, ErrClosed
	}
	if off < 0 {
		return 0, ErrOutOfRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= img.entry.diskSize {
		return 0, io.EOF
	}

	var eofErr error
	req := p
	if int64(len(req)) > img.entry.diskSize-off {
		req = p[:img.entry.diskSize-off]
		eofErr = io.EOF
	}

	blockSize := int64(img.entry.blockSize)
	var reqs []extentReadReq
	done := 0
	for done < len(req) {
		curOff := off + int64(done)
		lba := uint64(curOff / blockSize)
		inBlkOff := curOff % blockSize
		take := min(int64(len(req)-done), blockSize-inBlkOff)

		if fileOff, ok := findMetaBlock(img.entry.metaIndex, lba); ok {
			dst := req[done : done+int(take)]
			n, err := img.entry.metaFile.ReadAt(dst, fileOff+inBlkOff)
			if err != nil {
				return done + n, err
			}
			done += int(take)
			continue
		}

		segStart := done
		segEnd := done + int(take)
		for segEnd < len(req) {
			nextOff := off + int64(segEnd)
			nextLBA := uint64(nextOff / blockSize)
			if _, ok := findMetaBlock(img.entry.metaIndex, nextLBA); ok {
				break
			}
			nextTake := min(int64(len(req)-segEnd), blockSize-(nextOff%blockSize))
			segEnd += int(nextTake)
		}

		img.collectDataRunRequests(uint64(curOff), uint64(off+int64(segEnd)), req[segStart:segEnd], &reqs)
		done = segEnd
	}

	if err := img.executeExtentReads(reqs); err != nil {
		return 0, err
	}
	return len(req), eofErr
}

func (img *ReadOnlyImage) collectDataRunRequests(segStart, segEnd uint64, segDst []byte, reqs *[]extentReadReq) {
	if segStart >= segEnd {
		return
	}
	runs := img.entry.dataRuns
	if len(runs) == 0 {
		clear(segDst)
		return
	}
	blockSize := uint64(img.entry.blockSize)
	startLBA := segStart / blockSize
	endLBA := (segEnd - 1) / blockSize
	idx := findFirstDataRun(runs, startLBA)

	var covered uint64
	for i := idx; i < len(runs); i++ {
		r := runs[i]
		if r.StartLBA > endLBA {
			break
		}
		if r.ValidBytes == 0 {
			continue
		}

		diskValidStart := r.StartLBA*blockSize + uint64(r.BlockOffset)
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

		*reqs = append(*reqs, extentReadReq{
			ext:    r.Extent,
			relOff: relOff,
			dst:    segDst[dstStart:dstEnd],
		})
	}
	if covered < uint64(len(segDst)) {
		clear(segDst[covered:])
	}
}

func (img *ReadOnlyImage) executeExtentReads(reqs []extentReadReq) error {
	if len(reqs) == 0 {
		return nil
	}
	if img.objects == nil {
		return fmt.Errorf("%w: objectstore reader is nil", ErrInvalidInput)
	}
	ctx := context.Background()

	for _, req := range reqs {
		if _, err := objectstore.ReadExact(ctx, img.objects, req.ext.Key, req.dst, req.ext.ObjectOffset+req.relOff); err != nil {
			return fmt.Errorf("read extent %s at offset %d: %w", req.ext.Key, req.relOff, err)
		}
	}
	return nil
}

func findMetaBlock(index []metaIndexEntry, lba uint64) (int64, bool) {
	i, ok := slices.BinarySearchFunc(index, lba, func(entry metaIndexEntry, target uint64) int {
		return cmp.Compare(entry.lba, target)
	})
	if !ok {
		return 0, false
	}
	return index[i].fileOff, true
}

func findFirstDataRun(runs []ext4meta.DataRun, lba uint64) int {
	return sort.Search(len(runs), func(i int) bool {
		return runs[i].StartLBA+runs[i].BlockCount > lba
	})
}
