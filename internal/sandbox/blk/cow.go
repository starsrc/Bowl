package blk

import (
	"encoding/binary"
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
	BlockSize       = 4096
	cowRMWStripes   = 64
	cowStateMagic   = "BCOW"
	cowStateVersion = uint32(1)
	cowStateHdrSize = 16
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

func ReopenCOWDisk(base *env.Image, deltaPath, statePath string) (*COWDisk, error) {
	if base == nil {
		return nil, errors.New("blk: nil base image")
	}
	return reopenCOWDisk(base, base.Size(), deltaPath, statePath)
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

func reopenCOWDisk(base io.ReaderAt, sizeBytes int64, deltaPath, statePath string) (*COWDisk, error) {
	if sizeBytes <= 0 || sizeBytes%BlockSize != 0 {
		return nil, fmt.Errorf("blk: invalid cow disk size %d", sizeBytes)
	}
	raw, err := os.ReadFile(statePath)
	if err != nil {
		return nil, fmt.Errorf("blk: read cow state: %w", err)
	}
	numBlocks := sizeBytes / BlockSize
	wordCount := int((numBlocks + 15) / 16)
	if len(raw) != cowStateHdrSize+wordCount*4 ||
		string(raw[0:4]) != cowStateMagic ||
		binary.LittleEndian.Uint32(raw[4:8]) != cowStateVersion ||
		binary.LittleEndian.Uint64(raw[8:16]) != uint64(sizeBytes) {
		return nil, errors.New("blk: corrupt or incompatible cow state bitmap")
	}
	f, err := os.OpenFile(deltaPath, os.O_RDWR|deltaDirectFlag, 0)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if fi.Size() != sizeBytes {
		_ = f.Close()
		return nil, fmt.Errorf("blk: delta file size %d != expected %d", fi.Size(), sizeBytes)
	}
	states := make([]atomic.Uint32, wordCount)
	for i := range wordCount {
		states[i].Store(binary.LittleEndian.Uint32(raw[cowStateHdrSize+i*4:]))
	}
	return &COWDisk{
		base:      base,
		deltaFile: f,
		sizeBytes: sizeBytes,
		states:    states,
	}, nil
}

func (d *COWDisk) SaveState(path string) error {
	if d.deltaFile == nil {
		return syscall.EROFS
	}
	buf := make([]byte, cowStateHdrSize+len(d.states)*4)
	copy(buf[0:4], cowStateMagic)
	binary.LittleEndian.PutUint32(buf[4:8], cowStateVersion)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(d.sizeBytes))
	for i := range d.states {
		binary.LittleEndian.PutUint32(buf[cowStateHdrSize+i*4:], d.states[i].Load())
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(buf)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func (d *COWDisk) Size() int64    { return d.sizeBytes }
func (d *COWDisk) ReadOnly() bool { return d.deltaFile == nil }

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
			firstBlk := curOff / BlockSize
			for blk := firstBlk; blk < firstBlk+int64(fullLen/BlockSize); blk++ {
				d.swapBlockState(blk, BlockDirty)
			}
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

type DeltaRun struct {
	StartLBA   uint64
	BlockCount uint64
	Zeroed     bool
}

func (d *COWDisk) ExportDelta(w io.Writer) ([]DeltaRun, error) {
	if d.deltaFile == nil {
		return nil, syscall.EROFS
	}
	const chunkBlocks = 16
	raw := make([]byte, (chunkBlocks+1)*BlockSize)
	buf := alignSlice(raw, chunkBlocks*BlockSize)
	numBlocks := d.sizeBytes / BlockSize
	var runs []DeltaRun

	for blk := int64(0); blk < numBlocks; {
		if blk&15 == 0 && d.states[blk>>4].Load() == 0 {
			blk += 16
			continue
		}
		st := d.blockState(blk)
		if st == BlockClean {
			blk++
			continue
		}
		start := blk
		blk++
		for blk < numBlocks && d.blockState(blk) == st {
			blk++
		}
		count := blk - start
		if st == BlockZeroed {
			runs = append(runs, DeltaRun{
				StartLBA:   uint64(start),
				BlockCount: uint64(count),
				Zeroed:     true,
			})
			continue
		}
		for pos := int64(0); pos < count; {
			take := min(count-pos, chunkBlocks)
			slice := buf[:take*BlockSize]
			if _, err := d.deltaFile.ReadAt(slice, (start+pos)*BlockSize); err != nil {
				return nil, err
			}
			if _, err := w.Write(slice); err != nil {
				return nil, err
			}
			pos += take
		}
		runs = append(runs, DeltaRun{
			StartLBA:   uint64(start),
			BlockCount: uint64(count),
		})
	}
	return runs, nil
}
