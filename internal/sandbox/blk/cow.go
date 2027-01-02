package blk

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"

	"github.com/starsrc/bowl/internal/env"
)

const (
	BlockSize     = 4096
	cowRMWStripes = 64
	allDirtyWord  = uint32(0x55555555)
)

type BlockState uint8

const (
	BlockClean  BlockState = 0
	BlockDirty  BlockState = 1
	BlockZeroed BlockState = 2
)

type COWDisk struct {
	base      io.ReaderAt
	deltaFile *os.File
	sizeBytes int64
	states    []atomic.Uint32
	rmwMu     [cowRMWStripes]sync.Mutex
}

func alignSlice(raw []byte, n int) []byte {
	off := (BlockSize - int(uintptr(unsafe.Pointer(&raw[0]))&(BlockSize-1))) & (BlockSize - 1)
	return raw[off : off+n]
}

func OpenCOWDisk(base *env.Image, deltaPath string) (*COWDisk, error) {
	if base == nil {
		return nil, errors.New("blk: nil base image")
	}
	return openCOWDisk(base, base.Size(), deltaPath)
}

func OpenReadOnlyDisk(base *env.Image) (*COWDisk, error) {
	if base == nil {
		return nil, errors.New("blk: nil base image")
	}
	sizeBytes := base.Size()
	if sizeBytes <= 0 || sizeBytes%BlockSize != 0 {
		return nil, fmt.Errorf("blk: invalid disk size %d", sizeBytes)
	}
	return &COWDisk{
		base:      base,
		sizeBytes: sizeBytes,
	}, nil
}

func openCOWDisk(base io.ReaderAt, sizeBytes int64, deltaPath string) (*COWDisk, error) {
	if sizeBytes <= 0 || sizeBytes%BlockSize != 0 {
		return nil, fmt.Errorf("blk: invalid cow disk size %d", sizeBytes)
	}
	f, err := os.OpenFile(deltaPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC|deltaDirectFlag, 0o600)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(sizeBytes); err != nil {
		f.Close()
		return nil, err
	}
	numBlocks := sizeBytes / BlockSize
	return &COWDisk{
		base:      base,
		deltaFile: f,
		sizeBytes: sizeBytes,
		states:    make([]atomic.Uint32, (numBlocks+15)/16),
	}, nil
}

func (d *COWDisk) Size() int64    { return d.sizeBytes }
func (d *COWDisk) ReadOnly() bool { return d.deltaFile == nil }

func (d *COWDisk) deltaFD() int {
	if d.deltaFile == nil {
		return -1
	}
	return int(d.deltaFile.Fd())
}

func (d *COWDisk) allDirty(off int64, length int) bool {
	if d.deltaFile == nil || length <= 0 {
		return false
	}
	blk := off / BlockSize
	end := (off + int64(length)) / BlockSize
	for blk < end {
		wordEnd := min((blk|15)+1, end)
		cnt := uint(wordEnd - blk)
		mask := ^uint32(0)
		if cnt < 16 {
			mask = ((uint32(1) << (2 * cnt)) - 1) << (2 * uint(blk&15))
		}
		if d.states[blk>>4].Load()&mask != allDirtyWord&mask {
			return false
		}
		blk = wordEnd
	}
	return true
}

func (d *COWDisk) markDirty(off int64, length int) {
	blk := off / BlockSize
	end := (off + int64(length)) / BlockSize
	for blk < end {
		wordEnd := min((blk|15)+1, end)
		cnt := uint(wordEnd - blk)
		w := &d.states[blk>>4]
		if cnt == 16 {
			w.Store(allDirtyWord)
		} else {
			mask := ((uint32(1) << (2 * cnt)) - 1) << (2 * uint(blk&15))
			val := allDirtyWord & mask
			for {
				old := w.Load()
				next := (old &^ mask) | val
				if next == old || w.CompareAndSwap(old, next) {
					break
				}
			}
		}
		blk = wordEnd
	}
}

func (d *COWDisk) blockState(blk int64) BlockState {
	return BlockState((d.states[blk>>4].Load() >> uint((blk&15)*2)) & 3)
}

func (d *COWDisk) swapBlockState(blk int64, st BlockState) BlockState {
	w := &d.states[blk>>4]
	shift := uint((blk & 15) * 2)
	for {
		old := w.Load()
		next := (old &^ (3 << shift)) | (uint32(st) << shift)
		if next == old || w.CompareAndSwap(old, next) {
			return BlockState((old >> shift) & 3)
		}
	}
}

func (d *COWDisk) ReadAt(dst []byte, off int64) error {
	if d.deltaFile == nil {
		_, err := d.base.ReadAt(dst, off)
		return err
	}

	done := 0
	for done < len(dst) {
		curOff := off + int64(done)
		st := d.blockState(curOff / BlockSize)
		segEnd := done + int(min(int64(len(dst)-done), BlockSize-(curOff%BlockSize)))
		for segEnd < len(dst) {
			nextOff := off + int64(segEnd)
			if d.blockState(nextOff/BlockSize) != st {
				break
			}
			segEnd += int(min(int64(len(dst)-segEnd), BlockSize-(nextOff%BlockSize)))
		}
		seg := dst[done:segEnd]
		switch st {
		case BlockDirty:
			if curOff%BlockSize == 0 && len(seg)%BlockSize == 0 && uintptr(unsafe.Pointer(&seg[0]))&(BlockSize-1) == 0 {
				if _, err := d.deltaFile.ReadAt(seg, curOff); err != nil {
					return err
				}
			} else {
				var raw [2 * BlockSize]byte
				buf := alignSlice(raw[:], BlockSize)
				for offInSeg := 0; offInSeg < len(seg); {
					absOff := curOff + int64(offInSeg)
					inBlk := int(absOff % BlockSize)
					take := min(len(seg)-offInSeg, BlockSize-inBlk)
					if _, err := d.deltaFile.ReadAt(buf, absOff-int64(inBlk)); err != nil {
						return err
					}
					copy(seg[offInSeg:offInSeg+take], buf[inBlk:inBlk+take])
					offInSeg += take
				}
			}
		case BlockZeroed:
			clear(seg)
		default:
			if _, err := d.base.ReadAt(seg, curOff); err != nil {
				return err
			}
		}
		done = segEnd
	}
	return nil
}

func (d *COWDisk) WriteAt(src []byte, off int64) error {
	if d.deltaFile == nil {
		return syscall.EROFS
	}

	for pos := 0; pos < len(src); {
		curOff := off + int64(pos)
		rem := len(src) - pos
		if curOff%BlockSize == 0 && rem >= BlockSize {
			fullLen := (rem / BlockSize) * BlockSize
			chunk := src[pos : pos+fullLen]
			if uintptr(unsafe.Pointer(&chunk[0]))&(BlockSize-1) == 0 {
				if _, err := d.deltaFile.WriteAt(chunk, curOff); err != nil {
					return err
				}
			} else {
				var raw [2 * BlockSize]byte
				buf := alignSlice(raw[:], BlockSize)
				for offInChunk := 0; offInChunk < fullLen; offInChunk += BlockSize {
					copy(buf, chunk[offInChunk:offInChunk+BlockSize])
					if _, err := d.deltaFile.WriteAt(buf, curOff+int64(offInChunk)); err != nil {
						return err
					}
				}
			}
			d.markDirty(curOff, fullLen)
			pos += fullLen
			continue
		}

		blk := curOff / BlockSize
		inBlk := curOff % BlockSize
		take := min(rem, int(BlockSize-inBlk))
		mu := &d.rmwMu[blk&(cowRMWStripes-1)]
		mu.Lock()
		var raw [2 * BlockSize]byte
		buf := alignSlice(raw[:], BlockSize)
		blkOff := blk * BlockSize
		var err error
		switch d.blockState(blk) {
		case BlockDirty:
			_, err = d.deltaFile.ReadAt(buf, blkOff)
		case BlockClean:
			_, err = d.base.ReadAt(buf, blkOff)
		}
		if err == nil {
			copy(buf[inBlk:], src[pos:pos+take])
			if _, err = d.deltaFile.WriteAt(buf, blkOff); err == nil {
				d.swapBlockState(blk, BlockDirty)
			}
		}
		mu.Unlock()
		if err != nil {
			return err
		}
		pos += take
	}
	return nil
}

func (d *COWDisk) Discard(off, length int64) error {
	if d.deltaFile == nil {
		return syscall.EROFS
	}
	firstBlk := (off + BlockSize - 1) / BlockSize
	endBlk := (off + length) / BlockSize

	dirtyStart := int64(-1)
	for blk := firstBlk; blk <= endBlk; blk++ {
		if blk < endBlk && d.swapBlockState(blk, BlockZeroed) == BlockDirty {
			if dirtyStart < 0 {
				dirtyStart = blk
			}
			continue
		}
		if dirtyStart >= 0 {
			if err := punchHole(d.deltaFile, dirtyStart*BlockSize, (blk-dirtyStart)*BlockSize); err != nil {
				return err
			}
			dirtyStart = -1
		}
	}
	return nil
}

func (d *COWDisk) Flush() error {
	if d.deltaFile == nil {
		return nil
	}
	return syncDelta(d.deltaFile)
}

func (d *COWDisk) DeltaUsageBytes() (int64, error) {
	fi, err := d.deltaFile.Stat()
	if err != nil {
		return 0, err
	}
	return fi.Sys().(*syscall.Stat_t).Blocks * 512, nil
}

func (d *COWDisk) Close() error {
	if d.deltaFile == nil {
		return nil
	}
	return d.deltaFile.Close()
}
