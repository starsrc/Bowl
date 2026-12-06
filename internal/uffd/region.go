package uffd

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"slices"
)

type MemoryRegion struct {
	BaseHostVirtAddr uint64 `json:"base_host_virt_addr"`
	Size             uint64 `json:"size"`
	Offset           uint64 `json:"offset"`
	PageSizeKiB      uint64 `json:"page_size_kib"`
}

func (r MemoryRegion) PageSize() uint64 {
	if r.PageSizeKiB == 0 {
		return DefaultPageSize
	}
	if r.PageSizeKiB > math.MaxUint64/1024 {
		return 0
	}
	return r.PageSizeKiB * 1024
}

type RegionTable struct {
	byHostAddr []MemoryRegion
	byOffset   []MemoryRegion
}

func NewRegionTable(regions []MemoryRegion) (*RegionTable, error) {
	if len(regions) == 0 {
		return nil, fmt.Errorf("%w: empty memory region list", ErrInvalidRegion)
	}

	normalized := make([]MemoryRegion, len(regions))
	for i, r := range regions {
		pageSize := r.PageSize()
		if !isValidPageSize(pageSize) {
			return nil, fmt.Errorf("%w: region %d invalid page_size_kib=%d", ErrInvalidRegion, i, r.PageSizeKiB)
		}
		if r.BaseHostVirtAddr == 0 || r.Size == 0 {
			return nil, fmt.Errorf("%w: region %d requires non-zero base_host_virt_addr and size", ErrInvalidRegion, i)
		}
		if r.BaseHostVirtAddr > math.MaxUint64-r.Size {
			return nil, fmt.Errorf("%w: region %d host virtual address range overflows uint64", ErrInvalidRegion, i)
		}
		if r.Offset > math.MaxUint64-r.Size {
			return nil, fmt.Errorf("%w: region %d file offset range overflows uint64", ErrInvalidRegion, i)
		}
		if r.BaseHostVirtAddr%pageSize != 0 || r.Size%pageSize != 0 || r.Offset%pageSize != 0 {
			return nil, fmt.Errorf("%w: region %d is not aligned to page size %d", ErrInvalidRegion, i, pageSize)
		}
		r.PageSizeKiB = pageSize / 1024
		normalized[i] = r
	}

	byHost := slices.Clone(normalized)
	slices.SortFunc(byHost, func(a, b MemoryRegion) int {
		return cmp.Compare(a.BaseHostVirtAddr, b.BaseHostVirtAddr)
	})
	for i := 1; i < len(byHost); i++ {
		prevEnd := byHost[i-1].BaseHostVirtAddr + byHost[i-1].Size
		if byHost[i].BaseHostVirtAddr < prevEnd {
			return nil, fmt.Errorf(
				"%w: overlapping host virtual address regions [0x%x, 0x%x) and [0x%x, 0x%x)",
				ErrInvalidRegion,
				byHost[i-1].BaseHostVirtAddr,
				prevEnd,
				byHost[i].BaseHostVirtAddr,
				byHost[i].BaseHostVirtAddr+byHost[i].Size,
			)
		}
	}

	byOffset := slices.Clone(normalized)
	slices.SortFunc(byOffset, func(a, b MemoryRegion) int {
		return cmp.Compare(a.Offset, b.Offset)
	})
	for i := 1; i < len(byOffset); i++ {
		prevEnd := byOffset[i-1].Offset + byOffset[i-1].Size
		if byOffset[i].Offset < prevEnd {
			return nil, fmt.Errorf(
				"%w: overlapping snapshot file offsets [%d, %d) and [%d, %d)",
				ErrInvalidRegion,
				byOffset[i-1].Offset,
				prevEnd,
				byOffset[i].Offset,
				byOffset[i].Offset+byOffset[i].Size,
			)
		}
	}

	return &RegionTable{
		byHostAddr: byHost,
		byOffset:   byOffset,
	}, nil
}

func ParseMemoryRegions(raw []byte) (*RegionTable, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("%w: empty memory region json", ErrInvalidRegion)
	}
	var regions []MemoryRegion
	if err := json.Unmarshal(trimmed, &regions); err != nil {
		return nil, fmt.Errorf("%w: decode memory regions json: %w", ErrInvalidRegion, err)
	}
	return NewRegionTable(regions)
}

func (t *RegionTable) ResolveFault(faultAddr uint64) (fileOffset, pageSize uint64, err error) {
	if t == nil || len(t.byHostAddr) == 0 {
		return 0, 0, ErrFaultOutOfBounds
	}
	idx, found := slices.BinarySearchFunc(t.byHostAddr, faultAddr, func(r MemoryRegion, target uint64) int {
		if target < r.BaseHostVirtAddr {
			return 1
		}
		if target >= r.BaseHostVirtAddr+r.Size {
			return -1
		}
		return 0
	})
	if !found {
		return 0, 0, fmt.Errorf("%w: addr=0x%x", ErrFaultOutOfBounds, faultAddr)
	}
	region := t.byHostAddr[idx]
	pageSize = region.PageSize()
	delta := faultAddr - region.BaseHostVirtAddr
	if delta%pageSize != 0 {
		return 0, 0, fmt.Errorf("%w: addr=0x%x page_size=%d", ErrUnalignedFault, faultAddr, pageSize)
	}
	return region.Offset + delta, pageSize, nil
}

func (t *RegionTable) HostAddrForFileOffset(fileOffset uint64) (hostAddr, pageSize uint64, ok bool) {
	if t == nil || len(t.byOffset) == 0 {
		return 0, 0, false
	}
	idx, found := slices.BinarySearchFunc(t.byOffset, fileOffset, func(r MemoryRegion, target uint64) int {
		if target < r.Offset {
			return 1
		}
		if target >= r.Offset+r.Size {
			return -1
		}
		return 0
	})
	if !found {
		return 0, 0, false
	}
	region := t.byOffset[idx]
	pageSize = region.PageSize()
	delta := fileOffset - region.Offset
	if delta%pageSize != 0 {
		return 0, 0, false
	}
	return region.BaseHostVirtAddr + delta, pageSize, true
}

func (t *RegionTable) Regions() []MemoryRegion {
	if t == nil {
		return nil
	}
	return slices.Clone(t.byHostAddr)
}
