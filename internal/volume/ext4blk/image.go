package ext4blk

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type ExtentReader interface {
	ReadExtent(ctx context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error)
}

type BatchExtentReader interface {
	ReadExtentBatch(ctx context.Context, reqs []layer.ExtentReadRequest) ([]layer.ExtentReadResult, error)
}

var _ io.ReaderAt = (*SharedImage)(nil)

type SharedImage struct {
	cache  *ImageCache
	entry  *cachedImage
	reader ExtentReader

	mu       sync.RWMutex
	released bool
}

func (s *SharedImage) ioStats() *ioStats {
	if s == nil || s.cache == nil {
		return nil
	}
	return &s.cache.ioStats
}

func (s *SharedImage) LoadBaseManifest() (*ext4meta.BaseManifest, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.released {
		return nil, ErrClosed
	}
	sr := io.NewSectionReader(s.entry.metaFile, s.entry.manifestOff, s.entry.manifestLen)
	m, err := ext4meta.DecodeBaseManifest(sr)
	if err != nil {
		return nil, fmt.Errorf("%w: decode base manifest: %w", ErrInvalidFormat, err)
	}
	return m, nil
}

func (s *SharedImage) Size() int64 {
	return s.entry.diskSize
}

func (s *SharedImage) BlockSize() uint32 {
	return s.entry.blockSize
}

func (s *SharedImage) Release() error {
	if s == nil || s.entry == nil {
		return nil
	}
	s.mu.Lock()
	if s.released {
		s.mu.Unlock()
		return nil
	}
	s.released = true
	s.mu.Unlock()
	if s.cache == nil {
		return s.entry.destroy()
	}
	return s.cache.releaseEntry(s.entry)
}

func (s *SharedImage) ReadAt(p []byte, off int64) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.released {
		return 0, ErrClosed
	}
	if off < 0 {
		return 0, ErrOutOfRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= s.entry.diskSize {
		return 0, io.EOF
	}

	var eofErr error
	req := p
	if int64(len(req)) > s.entry.diskSize-off {
		req = p[:s.entry.diskSize-off]
		eofErr = io.EOF
	}

	blockSize := int64(s.entry.blockSize)
	stats := s.ioStats()
	var batch []layer.ExtentReadRequest
	done := 0
	for done < len(req) {
		curOff := off + int64(done)
		lba := uint64(curOff / blockSize)
		inBlkOff := curOff % blockSize
		take := min(int64(len(req)-done), blockSize-inBlkOff)

		if fileOff, ok := findMetaBlock(s.entry.metaIndex, lba); ok {
			dst := req[done : done+int(take)]
			n, err := s.entry.metaFile.ReadAt(dst, fileOff+inBlkOff)
			if err != nil {
				return done + n, err
			}
			stats.addMetaCacheHit()
			done += int(take)
			continue
		}

		segStart := done
		segEnd := done + int(take)
		for segEnd < len(req) {
			nextOff := off + int64(segEnd)
			nextLBA := uint64(nextOff / blockSize)
			if _, ok := findMetaBlock(s.entry.metaIndex, nextLBA); ok {
				break
			}
			nextTake := min(int64(len(req)-segEnd), blockSize-(nextOff%blockSize))
			segEnd += int(nextTake)
		}

		s.collectDataRunRequests(uint64(curOff), uint64(off+int64(segEnd)), req[segStart:segEnd], &batch)
		done = segEnd
	}

	if err := s.executeExtentBatch(batch); err != nil {
		return 0, err
	}
	stats.addObjectStoreMiss(int64(len(batch)))
	return len(req), eofErr
}

func (s *SharedImage) collectDataRunRequests(segStart, segEnd uint64, segDst []byte, batch *[]layer.ExtentReadRequest) {
	if segStart >= segEnd {
		return
	}
	runs := s.entry.dataRuns
	if len(runs) == 0 {
		clear(segDst)
		return
	}
	blockSize := uint64(s.entry.blockSize)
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

		*batch = append(*batch, layer.ExtentReadRequest{
			Extent: r.Extent,
			RelOff: relOff,
			Dst:    segDst[dstStart:dstEnd],
		})
	}
	if covered < uint64(len(segDst)) {
		clear(segDst[covered:])
	}
}

func (s *SharedImage) executeExtentBatch(batch []layer.ExtentReadRequest) error {
	if len(batch) == 0 {
		return nil
	}
	if s.reader == nil {
		return fmt.Errorf("%w: extent reader is nil", ErrInvalidInput)
	}
	ctx := context.Background()

	if len(batch) > 1 {
		if br, ok := s.reader.(BatchExtentReader); ok {
			results, err := br.ReadExtentBatch(ctx, batch)
			if err != nil {
				return err
			}
			if len(results) != len(batch) {
				return fmt.Errorf("read extent batch: got %d/%d results: %w", len(results), len(batch), io.ErrUnexpectedEOF)
			}
			for i, res := range results {
				if res.Err != nil && !errors.Is(res.Err, io.EOF) {
					return res.Err
				}
				if res.N < len(batch[i].Dst) {
					return fmt.Errorf("read extent %s at offset %d: got %d/%d bytes: %w", batch[i].Extent.Key, batch[i].RelOff, res.N, len(batch[i].Dst), io.ErrUnexpectedEOF)
				}
			}
			return nil
		}
	}

	for _, req := range batch {
		n, err := s.reader.ReadExtent(ctx, req.Extent, req.Dst, req.RelOff)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if n < len(req.Dst) {
			return fmt.Errorf("read extent %s at offset %d: got %d/%d bytes: %w", req.Extent.Key, req.RelOff, n, len(req.Dst), io.ErrUnexpectedEOF)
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
