package vhostblk

import (
	"fmt"
	"slices"
	"sync"
)

type memoryRegion struct {
	guestPhysAddr uint64
	memorySize    uint64
	userspaceAddr uint64
	raw           []byte
	data          []byte
}

type memoryTable struct {
	mu      sync.RWMutex
	regions []memoryRegion
}

func (m *memoryTable) rlock() {
	m.mu.RLock()
}

func (m *memoryTable) runlock() {
	m.mu.RUnlock()
}

func (m *memoryTable) count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.regions)
}

func validateRegionSpec(spec vhostUserMemoryRegion) error {
	if spec.MemorySize == 0 {
		return fmt.Errorf("%w: region size is zero", ErrInvalidMemory)
	}
	if spec.GuestPhysAddr+spec.MemorySize < spec.GuestPhysAddr {
		return fmt.Errorf("%w: guest physical address overflow", ErrInvalidMemory)
	}
	if spec.UserspaceAddr+spec.MemorySize < spec.UserspaceAddr {
		return fmt.Errorf("%w: userspace address overflow", ErrInvalidMemory)
	}
	if spec.MmapOffset+spec.MemorySize < spec.MmapOffset {
		return fmt.Errorf("%w: mmap offset overflow", ErrInvalidMemory)
	}
	return nil
}

func regionsOverlapGPA(aStart, aSize, bStart, bSize uint64) bool {
	aEnd := aStart + aSize
	bEnd := bStart + bSize
	return aStart < bEnd && bStart < aEnd
}

func (m *memoryTable) setRegions(specs []vhostUserMemoryRegion, fds []int) error {
	defer closeFDs(fds)
	if len(specs) != len(fds) {
		return fmt.Errorf("%w: region count %d does not match fd count %d", ErrProtocol, len(specs), len(fds))
	}
	if uint64(len(specs)) > MaxMemSlots {
		return fmt.Errorf("%w: too many memory regions %d", ErrInvalidMemory, len(specs))
	}
	for i, spec := range specs {
		if err := validateRegionSpec(spec); err != nil {
			return err
		}
		for j := range i {
			if regionsOverlapGPA(spec.GuestPhysAddr, spec.MemorySize, specs[j].GuestPhysAddr, specs[j].MemorySize) {
				return fmt.Errorf("%w: overlapping guest physical memory regions", ErrInvalidMemory)
			}
		}
	}

	mapped := make([]memoryRegion, 0, len(specs))
	for i, spec := range specs {
		raw, data, err := mmapRegion(fds[i], spec.MmapOffset, spec.MemorySize)
		if err != nil {
			unmapAll(mapped)
			return err
		}
		mapped = append(mapped, memoryRegion{
			guestPhysAddr: spec.GuestPhysAddr,
			memorySize:    spec.MemorySize,
			userspaceAddr: spec.UserspaceAddr,
			raw:           raw,
			data:          data,
		})
	}

	old := m.swapRegions(mapped)
	unmapAll(old)
	return nil
}

func (m *memoryTable) swapRegions(next []memoryRegion) []memoryRegion {
	m.mu.Lock()
	defer m.mu.Unlock()
	old := m.regions
	m.regions = next
	return old
}

func (m *memoryTable) addRegion(spec vhostUserMemoryRegion, fd int) error {
	defer closeFD(fd)
	if err := validateRegionSpec(spec); err != nil {
		return err
	}
	raw, data, err := mmapRegion(fd, spec.MmapOffset, spec.MemorySize)
	if err != nil {
		return err
	}
	mapped := false
	defer func() {
		if !mapped {
			_ = munmapRegion(raw)
		}
	}()

	err = m.appendRegion(memoryRegion{
		guestPhysAddr: spec.GuestPhysAddr,
		memorySize:    spec.MemorySize,
		userspaceAddr: spec.UserspaceAddr,
		raw:           raw,
		data:          data,
	})
	if err != nil {
		return err
	}
	mapped = true
	return nil
}

func (m *memoryTable) appendRegion(reg memoryRegion) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if uint64(len(m.regions)) >= MaxMemSlots {
		return fmt.Errorf("%w: max memory slots reached", ErrInvalidMemory)
	}
	for _, existing := range m.regions {
		if regionsOverlapGPA(reg.guestPhysAddr, reg.memorySize, existing.guestPhysAddr, existing.memorySize) {
			return fmt.Errorf("%w: overlapping guest physical memory region", ErrInvalidMemory)
		}
	}
	m.regions = append(m.regions, reg)
	return nil
}

func (m *memoryTable) removeRegion(spec vhostUserMemoryRegion) error {
	removed, ok := m.detachRegion(spec)
	if !ok {
		return fmt.Errorf("%w: region not found", ErrInvalidMemory)
	}
	return munmapRegion(removed.raw)
}

func (m *memoryTable) detachRegion(spec vhostUserMemoryRegion) (memoryRegion, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, r := range m.regions {
		if r.guestPhysAddr == spec.GuestPhysAddr && r.memorySize == spec.MemorySize &&
			(spec.UserspaceAddr == 0 || r.userspaceAddr == spec.UserspaceAddr) {
			m.regions = slices.Delete(m.regions, i, i+1)
			return r, true
		}
	}
	return memoryRegion{}, false
}

func (m *memoryTable) clear() {
	old := m.swapRegions(nil)
	unmapAll(old)
}

func (m *memoryTable) sliceHVALocked(hva, size uint64) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	end := hva + size
	if end < hva {
		return nil, fmt.Errorf("%w: HVA overflow", ErrInvalidMemory)
	}
	for i := range m.regions {
		r := &m.regions[i]
		rEnd := r.userspaceAddr + r.memorySize
		if hva >= r.userspaceAddr && end <= rEnd {
			off := hva - r.userspaceAddr
			return r.data[off : off+size], nil
		}
	}
	return nil, fmt.Errorf("%w: HVA 0x%x len %d unmapped", ErrInvalidMemory, hva, size)
}

func (m *memoryTable) findSingleGPALocked(gpa, end uint64) ([]byte, bool) {
	for i := range m.regions {
		r := &m.regions[i]
		if gpa >= r.guestPhysAddr && end <= r.guestPhysAddr+r.memorySize {
			off := gpa - r.guestPhysAddr
			return r.data[off : off+(end-gpa)], true
		}
	}
	return nil, false
}

func (m *memoryTable) mapGPALocked(gpa, size uint64) ([][]byte, error) {
	if size == 0 {
		return nil, nil
	}
	end := gpa + size
	if end < gpa {
		return nil, fmt.Errorf("%w: GPA overflow", ErrInvalidMemory)
	}
	if single, ok := m.findSingleGPALocked(gpa, end); ok {
		return [][]byte{single}, nil
	}
	var chunks [][]byte
	cur := gpa
	rem := size
	for rem > 0 {
		found := false
		for i := range m.regions {
			r := &m.regions[i]
			rEnd := r.guestPhysAddr + r.memorySize
			if cur >= r.guestPhysAddr && cur < rEnd {
				avail := rEnd - cur
				take := min(avail, rem)
				off := cur - r.guestPhysAddr
				chunks = append(chunks, r.data[off:off+take])
				cur += take
				rem -= take
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("%w: GPA 0x%x len %d unmapped", ErrInvalidMemory, gpa, size)
		}
	}
	return chunks, nil
}

func (m *memoryTable) readGPALocked(gpa uint64, dst []byte) error {
	chunks, err := m.mapGPALocked(gpa, uint64(len(dst)))
	if err != nil {
		return err
	}
	off := 0
	for _, c := range chunks {
		off += copy(dst[off:], c)
	}
	return nil
}

func unmapAll(regions []memoryRegion) {
	for i := range regions {
		_ = munmapRegion(regions[i].raw)
	}
}
