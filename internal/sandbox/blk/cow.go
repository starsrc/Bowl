package blk

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"

	"github.com/starsrc/bowl/internal/env"
)

const BlockSize = 4096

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
	states    []uint8
	mu        sync.RWMutex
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
	f, err := os.OpenFile(deltaPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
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
		states:    make([]uint8, (numBlocks+3)/4),
	}, nil
}

func (d *COWDisk) Size() int64    { return d.sizeBytes }
func (d *COWDisk) ReadOnly() bool { return d.deltaFile == nil }

func (d *COWDisk) blockState(blk int64) BlockState {
	return BlockState((d.states[blk>>2] >> uint((blk&3)*2)) & 3)
}

func (d *COWDisk) setBlockState(blk int64, st BlockState) {
	shift := uint((blk & 3) * 2)
	d.states[blk>>2] = (d.states[blk>>2] &^ (3 << shift)) | (uint8(st) << shift)
}

func (d *COWDisk) ReadAt(dst []byte, off int64) error {
	if d.deltaFile == nil {
		_, err := d.base.ReadAt(dst, off)
		return err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()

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
			if _, err := d.deltaFile.ReadAt(seg, curOff); err != nil {
				return err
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
	if len(src) == 0 {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	pos := 0
	if headOff := off % BlockSize; headOff != 0 || len(src) < BlockSize {
		blk := off / BlockSize
		take := min(len(src), int(BlockSize-headOff))
		if d.blockState(blk) == BlockDirty {
			if _, err := d.deltaFile.WriteAt(src[:take], off); err != nil {
				return err
			}
		} else {
			var buf [BlockSize]byte
			blkOff := blk * BlockSize
			if d.blockState(blk) == BlockClean {
				if _, err := d.base.ReadAt(buf[:], blkOff); err != nil {
					return err
				}
			}
			copy(buf[headOff:], src[:take])
			if _, err := d.deltaFile.WriteAt(buf[:], blkOff); err != nil {
				return err
			}
			d.setBlockState(blk, BlockDirty)
		}
		pos += take
	}

	if rem := len(src) - pos; rem >= BlockSize {
		fullLen := (rem / BlockSize) * BlockSize
		curOff := off + int64(pos)
		if _, err := d.deltaFile.WriteAt(src[pos:pos+fullLen], curOff); err != nil {
			return err
		}
		firstBlk := curOff / BlockSize
		lastBlk := firstBlk + int64(fullLen/BlockSize)
		for blk := firstBlk; blk < lastBlk; blk++ {
			d.setBlockState(blk, BlockDirty)
		}
		pos += fullLen
	}

	if pos < len(src) {
		curOff := off + int64(pos)
		blk := curOff / BlockSize
		tail := src[pos:]
		if d.blockState(blk) == BlockDirty {
			if _, err := d.deltaFile.WriteAt(tail, curOff); err != nil {
				return err
			}
		} else {
			var buf [BlockSize]byte
			if d.blockState(blk) == BlockClean {
				if _, err := d.base.ReadAt(buf[:], curOff); err != nil {
					return err
				}
			}
			copy(buf[:], tail)
			if _, err := d.deltaFile.WriteAt(buf[:], curOff); err != nil {
				return err
			}
			d.setBlockState(blk, BlockDirty)
		}
	}
	return nil
}

func (d *COWDisk) Discard(off, length int64) error {
	if d.deltaFile == nil {
		return syscall.EROFS
	}
	firstBlk := (off + BlockSize - 1) / BlockSize
	endBlk := (off + length) / BlockSize
	if firstBlk >= endBlk {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	if err := punchHole(d.deltaFile, firstBlk*BlockSize, (endBlk-firstBlk)*BlockSize); err != nil {
		return err
	}
	for blk := firstBlk; blk < endBlk; blk++ {
		d.setBlockState(blk, BlockZeroed)
	}
	return nil
}

func (d *COWDisk) Flush() error {
	if d.deltaFile == nil {
		return nil
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.deltaFile.Sync()
}

func (d *COWDisk) DeltaUsageBytes() (int64, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	var st syscall.Stat_t
	if err := syscall.Fstat(int(d.deltaFile.Fd()), &st); err != nil {
		return 0, err
	}
	return st.Blocks * 512, nil
}

func (d *COWDisk) Close() error {
	if d.deltaFile == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.deltaFile.Close()
}
