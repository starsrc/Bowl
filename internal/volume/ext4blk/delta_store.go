package ext4blk

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"slices"
)

const (
	slotDiscarded  = -1
	slotNotPresent = -2
)

type deltaMergeMode uint8

const (
	mergeKeepExisting deltaMergeMode = iota
	mergeOverwrite
)

type deltaStore struct {
	workDir   string
	prefix    string
	directIO  bool
	blockSize int64

	path     string
	file     *os.File
	slots    map[uint64]int64
	nextSlot int64
}

func newTempDeltaStore(workDir, prefix string, blockSize int64, directIO bool) *deltaStore {
	return &deltaStore{
		workDir:   workDir,
		prefix:    prefix,
		directIO:  directIO,
		blockSize: blockSize,
		slots:     make(map[uint64]int64),
	}
}

func (ds *deltaStore) ensureFile() error {
	if ds.file != nil {
		return nil
	}
	f, err := createTempDeltaFile(ds.workDir, ds.prefix, ds.directIO)
	if err != nil {
		return err
	}
	ds.file = f
	ds.path = f.Name()
	return nil
}

func (ds *deltaStore) discardBlock(lba uint64) {
	ds.slots[lba] = slotDiscarded
}

func (ds *deltaStore) hasBlock(lba uint64) bool {
	_, ok := ds.slots[lba]
	return ok
}

func (ds *deltaStore) closeAndDelete() error {
	var errs []error
	if ds.file != nil {
		if err := ds.file.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close delta file %s: %w", ds.path, err))
		}
		ds.file = nil
	}
	if ds.path != "" {
		if err := os.Remove(ds.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove delta file %s: %w", ds.path, err))
		}
		ds.path = ""
	}
	ds.slots = nil
	return errors.Join(errs...)
}

type deltaCopyItem struct {
	lba     uint64
	srcSlot int64
}

type deltaOverwrite struct {
	dstSlot int64
	srcIdx  int
}

func mergeDeltaStore(dst, src *deltaStore, mode deltaMergeMode) error {
	if src == nil || len(src.slots) == 0 {
		return nil
	}
	items := collectMergeItems(dst, src, mode)
	if len(items) == 0 {
		return nil
	}
	if src.file == nil {
		return fmt.Errorf("%w: delta store missing backing file", ErrInvalidFormat)
	}
	if err := dst.ensureFile(); err != nil {
		return err
	}

	slices.SortFunc(items, func(a, b deltaCopyItem) int {
		return cmp.Compare(a.srcSlot, b.srcSlot)
	})

	blockSize := dst.blockSize
	maxBatchBlocks := max(1, int(directIOBounceSize/blockSize))
	batchBytes := maxBatchBlocks * int(blockSize)
	readBuf := allocAligned4K(batchBytes)
	var stageBuf []byte

	for i := 0; i < len(items); {
		runEnd := i + 1
		for runEnd < len(items) &&
			runEnd-i < maxBatchBlocks &&
			items[runEnd].srcSlot == items[runEnd-1].srcSlot+1 {
			runEnd++
		}
		if err := mergeRunIntoDelta(dst, src, items[i:runEnd], readBuf, &stageBuf, batchBytes); err != nil {
			return err
		}
		i = runEnd
	}
	return nil
}

func collectMergeItems(dst, src *deltaStore, mode deltaMergeMode) []deltaCopyItem {
	items := make([]deltaCopyItem, 0, len(src.slots))
	for lba, slot := range src.slots {
		if mode == mergeKeepExisting && dst.hasBlock(lba) {
			continue
		}
		if slot < 0 {
			dst.discardBlock(lba)
			continue
		}
		items = append(items, deltaCopyItem{lba: lba, srcSlot: slot})
	}
	return items
}

func mergeRunIntoDelta(
	dst, src *deltaStore,
	run []deltaCopyItem,
	readBuf []byte,
	stageBuf *[]byte,
	batchBytes int,
) error {
	blockSize := dst.blockSize
	blockLen := int(blockSize)
	runBytes := len(run) * blockLen

	if err := readDeltaRange(src.file, readBuf[:runBytes], run[0].srcSlot*blockSize, src.directIO); err != nil {
		return err
	}

	allNew := true
	for _, it := range run {
		if oldSlot, ok := dst.slots[it.lba]; ok && oldSlot >= 0 {
			allNew = false
			break
		}
	}
	if allNew {
		dstStart := dst.nextSlot
		if err := writeDeltaRange(dst.file, readBuf[:runBytes], dstStart*blockSize, dst.directIO); err != nil {
			return err
		}
		dst.nextSlot += int64(len(run))
		for k, it := range run {
			dst.slots[it.lba] = dstStart + int64(k)
		}
		return nil
	}

	if *stageBuf == nil {
		*stageBuf = allocAligned4K(batchBytes)
	}
	stage := *stageBuf

	appendLBAs := make([]uint64, 0, len(run))
	var existing []deltaOverwrite
	for k, it := range run {
		if oldSlot, ok := dst.slots[it.lba]; ok && oldSlot >= 0 {
			existing = append(existing, deltaOverwrite{dstSlot: oldSlot, srcIdx: k})
			continue
		}
		dstOff := len(appendLBAs) * blockLen
		copy(stage[dstOff:dstOff+blockLen], readBuf[k*blockLen:(k+1)*blockLen])
		appendLBAs = append(appendLBAs, it.lba)
	}

	if len(appendLBAs) > 0 {
		dstStart := dst.nextSlot
		if err := writeDeltaRange(dst.file, stage[:len(appendLBAs)*blockLen], dstStart*blockSize, dst.directIO); err != nil {
			return err
		}
		dst.nextSlot += int64(len(appendLBAs))
		for k, lba := range appendLBAs {
			dst.slots[lba] = dstStart + int64(k)
		}
	}

	if len(existing) > 0 {
		return writeExistingRunBlocks(dst, existing, readBuf, stage)
	}
	return nil
}

func writeExistingRunBlocks(dst *deltaStore, existing []deltaOverwrite, readBuf, stageBuf []byte) error {
	blockSize := dst.blockSize
	blockLen := int(blockSize)
	maxBatchBlocks := max(1, len(stageBuf)/blockLen)

	slices.SortFunc(existing, func(a, b deltaOverwrite) int {
		return cmp.Compare(a.dstSlot, b.dstSlot)
	})
	for j := 0; j < len(existing); {
		runEnd := j + 1
		for runEnd < len(existing) &&
			runEnd-j < maxBatchBlocks &&
			existing[runEnd].dstSlot == existing[runEnd-1].dstSlot+1 {
			runEnd++
		}
		runLen := runEnd - j
		for k := range runLen {
			srcOff := existing[j+k].srcIdx * blockLen
			dstOff := k * blockLen
			copy(stageBuf[dstOff:dstOff+blockLen], readBuf[srcOff:srcOff+blockLen])
		}
		if err := writeDeltaRange(dst.file, stageBuf[:runLen*blockLen], existing[j].dstSlot*blockSize, dst.directIO); err != nil {
			return err
		}
		j = runEnd
	}
	return nil
}
