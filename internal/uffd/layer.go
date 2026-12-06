package uffd

import (
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
)

type LayerKind uint8

const (
	LayerKindFull LayerKind = iota
	LayerKindDiff
)

type Layer interface {
	ReadPage(offset uint64, buf []byte) (present bool, err error)
	Close() error
}

type LayerChain struct {
	layers []Layer
}

func NewLayerChain(layers ...Layer) (*LayerChain, error) {
	if len(layers) == 0 {
		return nil, fmt.Errorf("%w: at least one snapshot layer is required", ErrInvalidConfig)
	}
	cloned := make([]Layer, len(layers))
	for i, l := range layers {
		if l == nil {
			return nil, fmt.Errorf("%w: snapshot layer %d is nil", ErrInvalidConfig, i)
		}
		cloned[i] = l
	}
	return &LayerChain{layers: cloned}, nil
}

func (c *LayerChain) ReadPage(offset uint64, buf []byte) (bool, error) {
	if c == nil || len(c.layers) == 0 {
		return false, fmt.Errorf("%w: empty layer chain", ErrInvalidConfig)
	}
	if len(buf) == 0 {
		return false, fmt.Errorf("%w: empty page buffer", ErrInvalidConfig)
	}
	for _, layer := range c.layers {
		present, err := layer.ReadPage(offset, buf)
		if err != nil {
			return false, err
		}
		if present {
			return isAllZero(buf), nil
		}
	}
	clear(buf)
	return true, nil
}

func (c *LayerChain) Close() error {
	if c == nil {
		return nil
	}
	var errs []error
	for _, layer := range c.layers {
		if err := layer.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

type FileLayer struct {
	file   *os.File
	size   uint64
	kind   LayerKind
	seekMu sync.Mutex
}

func OpenFileLayer(path string, kind LayerKind, policy FileSecurityPolicy) (*FileLayer, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return nil, fmt.Errorf("%w: empty or invalid path", ErrInvalidSnapshotFile)
	}
	f, size, err := openValidatedSnapshotFile(trimmed, policy)
	if err != nil {
		return nil, err
	}
	return &FileLayer{
		file: f,
		size: size,
		kind: kind,
	}, nil
}

func (l *FileLayer) ReadPage(offset uint64, buf []byte) (bool, error) {
	if l == nil || l.file == nil {
		return false, fmt.Errorf("%w: closed file layer", ErrInvalidSnapshotFile)
	}
	if offset >= l.size {
		return false, nil
	}

	l.seekMu.Lock()
	holeState, seekErr := checkSparseHole(l.file, offset, uint64(len(buf)))
	l.seekMu.Unlock()
	if seekErr != nil {
		return false, seekErr
	}
	if holeState == sparseHoleConfirmed {
		return false, nil
	}

	clear(buf)
	n, err := l.file.ReadAt(buf, int64(offset))
	if err != nil && !errors.Is(err, io.EOF) {
		return false, fmt.Errorf("read snapshot file at offset %d: %w", offset, err)
	}
	if n == 0 && errors.Is(err, io.EOF) {
		return false, nil
	}
	if holeState == sparseSeekUnsupported && l.kind == LayerKindDiff && isAllZero(buf) {
		return false, nil
	}
	return true, nil
}

func (l *FileLayer) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}

type sparseHoleState uint8

const (
	sparseDataPresent sparseHoleState = iota
	sparseHoleConfirmed
	sparseSeekUnsupported
)

type MemoryLayer struct {
	kind     LayerKind
	full     []byte
	diff     map[uint64][]byte
	pageSize uint64
}

func NewFullMemoryLayer(data []byte) *MemoryLayer {
	return &MemoryLayer{
		kind: LayerKindFull,
		full: slices.Clone(data),
	}
}

func NewDiffMemoryLayer(pages map[uint64][]byte, pageSize uint64) *MemoryLayer {
	copied := make(map[uint64][]byte, len(pages))
	for off, page := range pages {
		copied[off] = slices.Clone(page)
	}
	return &MemoryLayer{
		kind:     LayerKindDiff,
		diff:     copied,
		pageSize: pageSize,
	}
}

func (l *MemoryLayer) ReadPage(offset uint64, buf []byte) (bool, error) {
	if l == nil {
		return false, nil
	}
	if l.kind == LayerKindDiff {
		page, ok := l.diff[offset]
		if !ok {
			return false, nil
		}
		clear(buf)
		copy(buf, page)
		return true, nil
	}
	if offset >= uint64(len(l.full)) {
		return false, nil
	}
	clear(buf)
	copy(buf, l.full[offset:])
	return true, nil
}

func (l *MemoryLayer) Close() error {
	return nil
}

func isAllZero(buf []byte) bool {
	for _, b := range buf {
		if b != 0 {
			return false
		}
	}
	return true
}
