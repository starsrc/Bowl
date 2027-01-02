package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
)

type memPageSource interface {
	ReadMemPage(ctx context.Context, dst []byte, off int64) (bool, error)
}

var zeroMemPage [4096]byte

type fileMemSource struct {
	file *os.File
}

func openFileMemSource(path string) (*fileMemSource, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("sandbox: open paused mem: %w", err)
	}
	return &fileMemSource{file: f}, nil
}

func (s *fileMemSource) ReadMemPage(_ context.Context, dst []byte, off int64) (bool, error) {
	if _, err := s.file.ReadAt(dst, off); err != nil {
		return false, err
	}
	return len(dst) != len(zeroMemPage) || !bytes.Equal(dst, zeroMemPage[:]), nil
}

func (s *fileMemSource) Close() error {
	return s.file.Close()
}

type uffdRegion struct {
	BaseHostVirtAddr uint64 `json:"base_host_virt_addr"`
	Size             uint64 `json:"size"`
	Offset           uint64 `json:"offset"`
	PageSize         uint64 `json:"page_size"`
	PageSizeLegacy   uint64 `json:"page_size_kib"`
}

func parseUFFDRegions(raw []byte) ([]uffdRegion, error) {
	var regions []uffdRegion
	if err := json.Unmarshal(raw, &regions); err != nil {
		return nil, err
	}
	for i := range regions {
		if regions[i].PageSize == 0 {
			regions[i].PageSize = regions[i].PageSizeLegacy
		}
	}
	return regions, nil
}

func resolveUFFDFault(regions []uffdRegion, faultAddr uint64) (uint64, int64, uint64, error) {
	for _, r := range regions {
		if faultAddr >= r.BaseHostVirtAddr && faultAddr < r.BaseHostVirtAddr+r.Size {
			pageAddr := faultAddr &^ (r.PageSize - 1)
			return pageAddr, int64(r.Offset + (pageAddr - r.BaseHostVirtAddr)), r.PageSize, nil
		}
	}
	return 0, 0, 0, fmt.Errorf("sandbox: uffd fault 0x%x out of bounds", faultAddr)
}
