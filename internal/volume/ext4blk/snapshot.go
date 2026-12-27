package ext4blk

import (
	"fmt"
	"io"
	"math"
	"slices"
)

var _ io.ReaderAt = (*FrozenSnapshot)(nil)

type LBARun struct {
	StartLBA uint64
	Count    uint64
}

type FrozenSnapshot struct {
	dev    *CoWDevice
	target *deltaStore
}

func (d *CoWDevice) Snapshot() (*FrozenSnapshot, error) {
	if d.readOnly {
		return nil, ErrReadOnly
	}
	d.lifecycleMu.RLock()
	defer d.lifecycleMu.RUnlock()

	sr := stripeRange{all: true}
	sr.lock(d)
	defer sr.unlock(d)

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, ErrClosed
	}
	snapTarget := d.ensureActiveLocked()
	d.frozen = append(d.frozen, snapTarget)
	d.active = d.newTempDelta("active")
	return &FrozenSnapshot{
		dev:    d,
		target: snapTarget,
	}, nil
}

func (d *CoWDevice) findFrozenIdxLocked(target *deltaStore) int {
	for i, ds := range d.frozen {
		if ds == target {
			return i
		}
	}
	return -1
}

func (d *CoWDevice) CommitSnapshot(snap *FrozenSnapshot) error {
	if snap == nil || snap.dev != d || snap.target == nil {
		return fmt.Errorf("%w: invalid snapshot", ErrInvalidInput)
	}
	d.lifecycleMu.Lock()
	defer d.lifecycleMu.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	idx := d.findFrozenIdxLocked(snap.target)
	if idx < 0 {
		return fmt.Errorf("%w: snapshot not active", ErrInvalidInput)
	}

	target := d.committed
	adoptedIdx := -1
	var oldEmptyCommitted *deltaStore
	for i := 0; i <= idx; i++ {
		layerDelta := d.frozen[i]
		if len(layerDelta.slots) == 0 {
			continue
		}
		if target == nil || len(target.slots) == 0 {
			if target != nil {
				oldEmptyCommitted = target
			}
			target = layerDelta
			adoptedIdx = i
			continue
		}
		if err := mergeDeltaStore(target, layerDelta, mergeOverwrite); err != nil {
			return err
		}
	}

	d.committed = target
	if oldEmptyCommitted != nil {
		if err := oldEmptyCommitted.closeAndDelete(); err != nil {
			d.logger.Warn("ext4blk.cleanup_delta", "device_id", d.id, "error", err)
		}
	}
	for i := 0; i <= idx; i++ {
		if i == adoptedIdx {
			continue
		}
		if err := d.frozen[i].closeAndDelete(); err != nil {
			d.logger.Warn("ext4blk.cleanup_delta", "device_id", d.id, "error", err)
		}
	}
	d.frozen = slices.Delete(d.frozen, 0, idx+1)
	return nil
}

func (d *CoWDevice) AbortSnapshot(snap *FrozenSnapshot) error {
	if snap == nil || snap.dev != d || snap.target == nil {
		return fmt.Errorf("%w: invalid snapshot", ErrInvalidInput)
	}
	d.lifecycleMu.Lock()
	defer d.lifecycleMu.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	idx := d.findFrozenIdxLocked(snap.target)
	if idx < 0 {
		return fmt.Errorf("%w: snapshot not active", ErrInvalidInput)
	}

	var receiver *deltaStore
	if idx+1 < len(d.frozen) {
		receiver = d.frozen[idx+1]
	} else {
		receiver = d.ensureActiveLocked()
	}

	if err := mergeDeltaStore(receiver, snap.target, mergeKeepExisting); err != nil {
		return err
	}

	if err := snap.target.closeAndDelete(); err != nil {
		d.logger.Warn("ext4blk.cleanup_delta", "device_id", d.id, "error", err)
	}
	d.frozen = slices.Delete(d.frozen, idx, idx+1)
	return nil
}

func (s *FrozenSnapshot) ReadAt(p []byte, off int64) (int, error) {
	if s == nil || s.dev == nil || s.target == nil {
		return 0, ErrInvalidInput
	}
	return s.dev.readStriped(p, off, false, s.target)
}

func (s *FrozenSnapshot) dirtyLayerRangeLocked() (idx int, totalSlots uint64, ok bool) {
	if s.dev.closed {
		return -1, 0, false
	}
	idx = s.dev.findFrozenIdxLocked(s.target)
	if idx < 0 {
		return -1, 0, false
	}
	for i := 0; i <= idx; i++ {
		totalSlots += uint64(len(s.dev.frozen[i].slots))
	}
	if totalSlots == 0 {
		return idx, 0, false
	}
	return idx, totalSlots, true
}

func (s *FrozenSnapshot) IsRangeDirty(startLBA, count uint64) bool {
	if s == nil || s.dev == nil || s.target == nil || count == 0 {
		return false
	}
	s.dev.lifecycleMu.RLock()
	defer s.dev.lifecycleMu.RUnlock()
	s.dev.mu.RLock()
	defer s.dev.mu.RUnlock()

	idx, totalSlots, ok := s.dirtyLayerRangeLocked()
	if !ok {
		return false
	}
	if count <= totalSlots {
		for i := range count {
			lba := startLBA + i
			for layerIdx := idx; layerIdx >= 0; layerIdx-- {
				if s.dev.frozen[layerIdx].hasBlock(lba) {
					return true
				}
			}
			if lba == math.MaxUint64 {
				break
			}
		}
		return false
	}
	for i := 0; i <= idx; i++ {
		for lba := range s.dev.frozen[i].slots {
			if lba >= startLBA && lba-startLBA < count {
				return true
			}
		}
	}
	return false
}

func (s *FrozenSnapshot) AppendDirtyRuns(dst []LBARun, startLBA, count uint64) []LBARun {
	if s == nil || s.dev == nil || s.target == nil || count == 0 {
		return dst
	}
	s.dev.lifecycleMu.RLock()
	defer s.dev.lifecycleMu.RUnlock()
	s.dev.mu.RLock()
	defer s.dev.mu.RUnlock()

	idx, totalSlots, ok := s.dirtyLayerRangeLocked()
	if !ok {
		return dst
	}
	if totalSlots < count {
		return s.appendSparseDirtyRunsLocked(dst, idx, startLBA, count)
	}
	return s.appendDenseDirtyRunsLocked(dst, idx, startLBA, count)
}

func (s *FrozenSnapshot) appendSparseDirtyRunsLocked(dst []LBARun, idx int, startLBA, count uint64) []LBARun {
	var stackBuf [32]uint64
	dirtyLBAs := stackBuf[:0]
	for i := 0; i <= idx; i++ {
		for lba := range s.dev.frozen[i].slots {
			if lba >= startLBA && lba-startLBA < count {
				dirtyLBAs = append(dirtyLBAs, lba)
			}
		}
	}
	if len(dirtyLBAs) == 0 {
		return dst
	}
	slices.Sort(dirtyLBAs)
	cur := LBARun{StartLBA: dirtyLBAs[0], Count: 1}
	for _, lba := range dirtyLBAs[1:] {
		last := cur.StartLBA + cur.Count - 1
		if lba == last {
			continue
		}
		if lba == last+1 {
			cur.Count++
			continue
		}
		dst = append(dst, cur)
		cur = LBARun{StartLBA: lba, Count: 1}
	}
	return append(dst, cur)
}

func (s *FrozenSnapshot) appendDenseDirtyRunsLocked(dst []LBARun, idx int, startLBA, count uint64) []LBARun {
	var cur LBARun
	inRun := false
	for i := range count {
		lba := startLBA + i
		dirty := false
		for layerIdx := idx; layerIdx >= 0; layerIdx-- {
			if s.dev.frozen[layerIdx].hasBlock(lba) {
				dirty = true
				break
			}
		}
		if dirty {
			if !inRun {
				cur = LBARun{StartLBA: lba, Count: 1}
				inRun = true
			} else {
				cur.Count++
			}
		} else if inRun {
			dst = append(dst, cur)
			inRun = false
		}
		if lba == math.MaxUint64 {
			break
		}
	}
	if inRun {
		dst = append(dst, cur)
	}
	return dst
}
