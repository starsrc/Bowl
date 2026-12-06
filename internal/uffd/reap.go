package uffd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
)

const (
	reapVersion        uint16 = 1
	reapHeaderSize            = 24
	maxREAPHardEntries uint32 = 1 << 20
)

var reapMagic = [8]byte{'B', 'O', 'W', 'L', 'R', 'E', 'A', 'P'}

type REAPRecorder struct {
	mu       sync.Mutex
	pageSize uint64
	maxPages int
	seeded   int
	seen     map[uint64]struct{}
	offsets  []uint64
}

func NewREAPRecorder(pageSize, maxBytes uint64) (*REAPRecorder, error) {
	if pageSize == 0 {
		pageSize = DefaultPageSize
	}
	if !isValidPageSize(pageSize) {
		return nil, fmt.Errorf("%w: invalid reap page size %d", ErrInvalidConfig, pageSize)
	}
	if maxBytes == 0 {
		maxBytes = DefaultPerVMREAPMaxBytes
	}
	if maxBytes < pageSize {
		return nil, fmt.Errorf("%w: reap max bytes %d smaller than page size %d", ErrInvalidConfig, maxBytes, pageSize)
	}
	maxPages := min(maxBytes/pageSize, uint64(maxREAPHardEntries))
	return &REAPRecorder{
		pageSize: pageSize,
		maxPages: int(maxPages),
		seen:     make(map[uint64]struct{}),
	}, nil
}

func (r *REAPRecorder) Record(fileOffset uint64) bool {
	if r == nil || fileOffset%r.pageSize != 0 {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.offsets) >= r.maxPages {
		return false
	}
	if _, exists := r.seen[fileOffset]; exists {
		return false
	}
	r.seen[fileOffset] = struct{}{}
	r.offsets = append(r.offsets, fileOffset)
	return true
}

func (r *REAPRecorder) SeedOffsets(offsets []uint64) int {
	if r == nil || len(offsets) == 0 {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	added := 0
	for _, fileOffset := range offsets {
		if len(r.offsets) >= r.maxPages {
			break
		}
		if fileOffset%r.pageSize != 0 {
			continue
		}
		if _, exists := r.seen[fileOffset]; exists {
			continue
		}
		r.seen[fileOffset] = struct{}{}
		r.offsets = append(r.offsets, fileOffset)
		added++
	}
	r.seeded += added
	return added
}

func (r *REAPRecorder) SeededCount() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.seeded
}

func (r *REAPRecorder) Offsets() []uint64 {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.offsets)
}

func (r *REAPRecorder) Bytes() uint64 {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return uint64(len(r.offsets)) * r.pageSize
}

func (r *REAPRecorder) PageSize() uint64 {
	if r == nil {
		return DefaultPageSize
	}
	return r.pageSize
}

func (r *REAPRecorder) WriteTo(w io.Writer) (int64, error) {
	if r == nil {
		return 0, fmt.Errorf("%w: nil reap recorder", ErrInvalidREAPFile)
	}
	offsets := r.Offsets()
	return EncodeREAP(w, r.pageSize, offsets)
}

func EncodeREAP(w io.Writer, pageSize uint64, offsets []uint64) (int64, error) {
	if !isValidPageSize(pageSize) || pageSize > uint64(^uint32(0)) {
		return 0, fmt.Errorf("%w: invalid page size %d", ErrInvalidREAPFile, pageSize)
	}
	if len(offsets) > int(maxREAPHardEntries) {
		return 0, fmt.Errorf("%w: entry count %d exceeds hard cap %d", ErrInvalidREAPFile, len(offsets), maxREAPHardEntries)
	}

	body := make([]byte, len(offsets)*8)
	for i, off := range offsets {
		if off%pageSize != 0 {
			return 0, fmt.Errorf("%w: unaligned offset %d for page size %d", ErrInvalidREAPFile, off, pageSize)
		}
		binary.LittleEndian.PutUint64(body[i*8:(i+1)*8], off)
	}

	var header [reapHeaderSize]byte
	copy(header[0:8], reapMagic[:])
	binary.LittleEndian.PutUint16(header[8:10], reapVersion)
	binary.LittleEndian.PutUint16(header[10:12], 0)
	binary.LittleEndian.PutUint32(header[12:16], uint32(pageSize))
	binary.LittleEndian.PutUint32(header[16:20], uint32(len(offsets)))
	binary.LittleEndian.PutUint32(header[20:24], crc32.ChecksumIEEE(body))

	var written int64
	nh, err := w.Write(header[:])
	written += int64(nh)
	if err != nil {
		return written, fmt.Errorf("write reap header: %w", err)
	}
	if len(body) > 0 {
		nb, writeErr := w.Write(body)
		written += int64(nb)
		if writeErr != nil {
			return written, fmt.Errorf("write reap body: %w", writeErr)
		}
	}
	return written, nil
}

func (r *REAPRecorder) SaveFile(path string) error {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return fmt.Errorf("%w: invalid reap output path", ErrInvalidREAPFile)
	}
	dir := filepath.Dir(trimmed)
	tmp, err := os.CreateTemp(dir, ".reap-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp reap file: %w", err)
	}
	tmpPath := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = os.Remove(tmpPath)
		}
	}()

	if err = tmp.Chmod(DefaultSnapshotFileMode); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp reap file: %w", err)
	}
	if _, err = r.WriteTo(tmp); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp reap file: %w", err)
	}
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("close temp reap file: %w", err)
	}
	if err = os.Rename(tmpPath, trimmed); err != nil {
		return fmt.Errorf("rename temp reap file: %w", err)
	}
	success = true
	return nil
}

func DecodeREAP(r io.Reader, maxBytes uint64) (pageSize uint64, offsets []uint64, err error) {
	var header [reapHeaderSize]byte
	if _, err = io.ReadFull(r, header[:]); err != nil {
		return 0, nil, fmt.Errorf("%w: read header: %w", ErrInvalidREAPFile, err)
	}
	if !bytes.Equal(header[0:8], reapMagic[:]) {
		return 0, nil, fmt.Errorf("%w: invalid magic", ErrInvalidREAPFile)
	}
	version := binary.LittleEndian.Uint16(header[8:10])
	if version != reapVersion {
		return 0, nil, fmt.Errorf("%w: unsupported version %d", ErrInvalidREAPFile, version)
	}
	flags := binary.LittleEndian.Uint16(header[10:12])
	if flags != 0 {
		return 0, nil, fmt.Errorf("%w: unsupported flags 0x%x", ErrInvalidREAPFile, flags)
	}
	pageSize = uint64(binary.LittleEndian.Uint32(header[12:16]))
	if !isValidPageSize(pageSize) {
		return 0, nil, fmt.Errorf("%w: invalid page size %d", ErrInvalidREAPFile, pageSize)
	}
	count := binary.LittleEndian.Uint32(header[16:20])
	if count > maxREAPHardEntries {
		return 0, nil, fmt.Errorf("%w: entry count %d exceeds hard cap %d", ErrInvalidREAPFile, count, maxREAPHardEntries)
	}
	if maxBytes > 0 && uint64(count)*pageSize > maxBytes {
		return 0, nil, fmt.Errorf("%w: entry bytes %d exceed max %d", ErrInvalidREAPFile, uint64(count)*pageSize, maxBytes)
	}
	expectedCRC := binary.LittleEndian.Uint32(header[20:24])

	body := make([]byte, int(count)*8)
	if _, err = io.ReadFull(r, body); err != nil {
		return 0, nil, fmt.Errorf("%w: read body: %w", ErrInvalidREAPFile, err)
	}
	var extra [1]byte
	var n int
	n, err = r.Read(extra[:])
	if n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
		return 0, nil, fmt.Errorf("%w: unexpected trailing data", ErrInvalidREAPFile)
	}

	if gotCRC := crc32.ChecksumIEEE(body); gotCRC != expectedCRC {
		return 0, nil, fmt.Errorf("%w: checksum mismatch got=0x%x want=0x%x", ErrInvalidREAPFile, gotCRC, expectedCRC)
	}

	offsets = make([]uint64, 0, count)
	seen := make(map[uint64]struct{}, count)
	for i := range int(count) {
		off := binary.LittleEndian.Uint64(body[i*8 : (i+1)*8])
		if off%pageSize != 0 {
			return 0, nil, fmt.Errorf("%w: entry %d offset %d unaligned for page size %d", ErrInvalidREAPFile, i, off, pageSize)
		}
		if _, dup := seen[off]; dup {
			continue
		}
		seen[off] = struct{}{}
		offsets = append(offsets, off)
	}
	return pageSize, offsets, nil
}

func LoadREAPFile(path string, maxBytes uint64) (pageSize uint64, offsets []uint64, err error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return 0, nil, fmt.Errorf("%w: empty reap file path", ErrInvalidREAPFile)
	}
	f, err := os.Open(trimmed)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: open %q: %w", ErrInvalidREAPFile, trimmed, err)
	}
	defer func() { _ = f.Close() }()
	return DecodeREAP(f, maxBytes)
}
