package layer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"sync"
	"testing"

	"github.com/starsrc/bowl/internal/objectstore"
)

type memObjectStore struct {
	mu                  sync.RWMutex
	objects             map[objectstore.ObjectKey][]byte
	nextID              int
	maxObjectSize       int64
	maxReadChunk        int
	returnEOFAtExactEnd bool
	forceZeroRead       bool
	forceErr            error
	batchErr            error
	truncateBatchResult bool
	zeroReadKeys        map[objectstore.ObjectKey]bool
}

func newMemObjectStore() *memObjectStore {
	return &memObjectStore{
		objects: make(map[objectstore.ObjectKey][]byte),
	}
}

func (m *memObjectStore) putDirect(key objectstore.ObjectKey, data []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	m.objects[key] = cp
}

func (m *memObjectStore) Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error) {
	if ctx == nil {
		return nil, objectstore.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(payload)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return []objectstore.Extent{}, nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	chunkSize := m.maxObjectSize
	if chunkSize <= 0 {
		chunkSize = int64(len(raw))
	}

	var exts []objectstore.Extent
	for off := 0; off < len(raw); off += int(chunkSize) {
		end := min(off+int(chunkSize), len(raw))
		m.nextID++
		key := objectstore.ObjectKey(fmt.Sprintf("obj-%06d", m.nextID))
		cp := make([]byte, end-off)
		copy(cp, raw[off:end])
		m.objects[key] = cp
		exts = append(exts, objectstore.Extent{
			Key:    key,
			Offset: 0,
			Length: int64(len(cp)),
		})
	}
	return exts, nil
}

func (m *memObjectStore) ReadAt(ctx context.Context, key objectstore.ObjectKey, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, objectstore.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, objectstore.ErrOutOfRange
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.forceErr != nil {
		return 0, m.forceErr
	}
	if m.forceZeroRead || m.zeroReadKeys[key] {
		return 0, nil
	}
	data, ok := m.objects[key]
	if !ok {
		return 0, objectstore.ErrNotFound
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= int64(len(data)) {
		return 0, io.EOF
	}

	avail := int64(len(data)) - off
	want := int64(len(dst))
	hitEOF := false
	if want > avail {
		want = avail
		hitEOF = true
	}
	if m.maxReadChunk > 0 && want > int64(m.maxReadChunk) {
		want = int64(m.maxReadChunk)
		hitEOF = false
	}

	n := copy(dst[:want], data[off:off+want])
	if hitEOF || (m.returnEOFAtExactEnd && off+int64(n) == int64(len(data))) {
		return n, io.EOF
	}
	return n, nil
}

func (m *memObjectStore) ReadBatch(ctx context.Context, reqs []objectstore.ReadRequest) ([]objectstore.ReadResult, error) {
	if ctx == nil {
		return nil, objectstore.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(reqs) == 0 {
		return nil, nil
	}
	if m.batchErr != nil {
		return nil, m.batchErr
	}
	results := make([]objectstore.ReadResult, len(reqs))
	for i, req := range reqs {
		n, err := m.ReadAt(ctx, req.Key, req.Dst, req.Offset)
		results[i] = objectstore.ReadResult{N: n, Err: err}
	}
	if m.truncateBatchResult && len(results) > 0 {
		return results[:len(results)-1], nil
	}
	return results, nil
}

func (m *memObjectStore) Delete(ctx context.Context, key objectstore.ObjectKey) error {
	if ctx == nil {
		return objectstore.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}

func TestFileExtentJSON(t *testing.T) {
	orig := []FileExtent{
		{FileOffset: 10, Length: 20, Key: "k1", ObjectOffset: 30},
		{FileOffset: 100, Length: 5, Key: "k2", ObjectOffset: 0},
	}
	raw, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	const wantJSON = `[{"o":10,"l":20,"k":"k1","oo":30},{"o":100,"l":5,"k":"k2","oo":0}]`
	if string(raw) != wantJSON {
		t.Fatalf("json.Marshal() = %s, want %s", string(raw), wantJSON)
	}

	var decoded []FileExtent
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal() error = %v", err)
	}
	if !reflect.DeepEqual(decoded, orig) {
		t.Fatalf("round-trip decoded = %+v, want %+v", decoded, orig)
	}

	empty := mergeAdjacentExtents(nil)
	emptyJSON, err := json.Marshal(empty)
	if err != nil {
		t.Fatalf("json.Marshal(empty) error = %v", err)
	}
	if string(emptyJSON) != "[]" {
		t.Fatalf("json.Marshal(empty) = %s, want []", string(emptyJSON))
	}
}

func TestValidateFileExtents(t *testing.T) {
	validCases := []struct {
		name     string
		extents  []FileExtent
		fileSize int64
	}{
		{name: "empty_zero_size", extents: nil, fileSize: 0},
		{name: "empty_sparse", extents: []FileExtent{}, fileSize: 4096},
		{
			name: "contiguous_and_holes",
			extents: []FileExtent{
				{FileOffset: 10, Length: 20, Key: "k1", ObjectOffset: 0},
				{FileOffset: 30, Length: 10, Key: "k2", ObjectOffset: 5},
				{FileOffset: 100, Length: 50, Key: "k1", ObjectOffset: 20},
			},
			fileSize: 200,
		},
		{
			name: "exact_file_size",
			extents: []FileExtent{
				{FileOffset: 0, Length: 50, Key: "k1", ObjectOffset: 0},
			},
			fileSize: 50,
		},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := validateFileExtents(tc.extents, tc.fileSize); err != nil {
				t.Fatalf("validateFileExtents() = %v, want nil", err)
			}
		})
	}

	invalidCases := []struct {
		name     string
		extents  []FileExtent
		fileSize int64
	}{
		{name: "negative_file_size", extents: nil, fileSize: -1},
		{
			name:     "empty_key",
			extents:  []FileExtent{{FileOffset: 0, Length: 10, Key: "", ObjectOffset: 0}},
			fileSize: 10,
		},
		{
			name:     "invalid_key_slash",
			extents:  []FileExtent{{FileOffset: 0, Length: 10, Key: "a/b", ObjectOffset: 0}},
			fileSize: 10,
		},
		{
			name:     "negative_file_offset",
			extents:  []FileExtent{{FileOffset: -1, Length: 10, Key: "k1", ObjectOffset: 0}},
			fileSize: 10,
		},
		{
			name:     "zero_length",
			extents:  []FileExtent{{FileOffset: 0, Length: 0, Key: "k1", ObjectOffset: 0}},
			fileSize: 10,
		},
		{
			name:     "negative_length",
			extents:  []FileExtent{{FileOffset: 0, Length: -5, Key: "k1", ObjectOffset: 0}},
			fileSize: 10,
		},
		{
			name:     "negative_object_offset",
			extents:  []FileExtent{{FileOffset: 0, Length: 10, Key: "k1", ObjectOffset: -1}},
			fileSize: 10,
		},
		{
			name:     "file_range_overflow",
			extents:  []FileExtent{{FileOffset: math.MaxInt64 - 5, Length: 10, Key: "k1", ObjectOffset: 0}},
			fileSize: math.MaxInt64,
		},
		{
			name:     "object_range_overflow",
			extents:  []FileExtent{{FileOffset: 0, Length: 10, Key: "k1", ObjectOffset: math.MaxInt64 - 5}},
			fileSize: 100,
		},
		{
			name: "unsorted",
			extents: []FileExtent{
				{FileOffset: 20, Length: 10, Key: "k1", ObjectOffset: 0},
				{FileOffset: 0, Length: 10, Key: "k2", ObjectOffset: 0},
			},
			fileSize: 100,
		},
		{
			name: "overlapping",
			extents: []FileExtent{
				{FileOffset: 0, Length: 15, Key: "k1", ObjectOffset: 0},
				{FileOffset: 10, Length: 10, Key: "k2", ObjectOffset: 0},
			},
			fileSize: 100,
		},
		{
			name: "exceeds_file_size",
			extents: []FileExtent{
				{FileOffset: 0, Length: 11, Key: "k1", ObjectOffset: 0},
			},
			fileSize: 10,
		},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := validateFileExtents(tc.extents, tc.fileSize)
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("validateFileExtents() error = %v, want ErrInvalidInput", err)
			}
		})
	}
}

func TestMergeAdjacentExtents(t *testing.T) {
	in := []FileExtent{
		{FileOffset: 0, Length: 10, Key: "k1", ObjectOffset: 0},
		{FileOffset: 10, Length: 20, Key: "k1", ObjectOffset: 10},
		{FileOffset: 30, Length: 5, Key: "k1", ObjectOffset: 30},
		{FileOffset: 35, Length: 5, Key: "k1", ObjectOffset: 50},
		{FileOffset: 40, Length: 5, Key: "k2", ObjectOffset: 55},
		{FileOffset: 50, Length: 5, Key: "k2", ObjectOffset: 60},
	}
	origCopy := append([]FileExtent(nil), in...)

	got := mergeAdjacentExtents(in)
	want := []FileExtent{
		{FileOffset: 0, Length: 35, Key: "k1", ObjectOffset: 0},
		{FileOffset: 35, Length: 5, Key: "k1", ObjectOffset: 50},
		{FileOffset: 40, Length: 5, Key: "k2", ObjectOffset: 55},
		{FileOffset: 50, Length: 5, Key: "k2", ObjectOffset: 60},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("mergeAdjacentExtents() = %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(in, origCopy) {
		t.Fatalf("mergeAdjacentExtents mutated input slice")
	}
}

func TestApplyWriteExtents(t *testing.T) {
	t.Run("write_empty_file_at_start", func(t *testing.T) {
		got, end, err := applyWriteExtents(nil, 0, []objectstore.Extent{
			{Key: "k1", Offset: 0, Length: 100},
		})
		if err != nil {
			t.Fatalf("applyWriteExtents() error = %v", err)
		}
		if end != 100 {
			t.Fatalf("writeEnd = %d, want 100", end)
		}
		want := []FileExtent{{FileOffset: 0, Length: 100, Key: "k1", ObjectOffset: 0}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("write_empty_new_extents", func(t *testing.T) {
		existing := []FileExtent{{FileOffset: 0, Length: 10, Key: "k1", ObjectOffset: 0}}
		got, end, err := applyWriteExtents(existing, 25, nil)
		if err != nil {
			t.Fatalf("applyWriteExtents() error = %v", err)
		}
		if end != 25 {
			t.Fatalf("writeEnd = %d, want 25", end)
		}
		if !reflect.DeepEqual(got, existing) {
			t.Fatalf("got = %+v, want %+v", got, existing)
		}

		got2, end2, err := applyWriteExtents(existing, 5, []objectstore.Extent{{Key: "k2", Offset: 0, Length: 0}})
		if err != nil {
			t.Fatalf("applyWriteExtents(zero-len) error = %v", err)
		}
		if end2 != 5 || !reflect.DeepEqual(got2, existing) {
			t.Fatalf("got = %+v, end = %d; want %+v, 5", got2, end2, existing)
		}
	})

	t.Run("write_middle_splits_one_extent_into_three", func(t *testing.T) {
		existing := []FileExtent{{FileOffset: 10, Length: 100, Key: "k1", ObjectOffset: 50}}
		got, end, err := applyWriteExtents(existing, 40, []objectstore.Extent{
			{Key: "k2", Offset: 0, Length: 20},
		})
		if err != nil {
			t.Fatalf("applyWriteExtents() error = %v", err)
		}
		if end != 60 {
			t.Fatalf("writeEnd = %d, want 60", end)
		}
		want := []FileExtent{
			{FileOffset: 10, Length: 30, Key: "k1", ObjectOffset: 50},
			{FileOffset: 40, Length: 20, Key: "k2", ObjectOffset: 0},
			{FileOffset: 60, Length: 50, Key: "k1", ObjectOffset: 100},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("write_start_trims_prefix", func(t *testing.T) {
		existing := []FileExtent{{FileOffset: 0, Length: 50, Key: "k1", ObjectOffset: 10}}
		got, end, err := applyWriteExtents(existing, 0, []objectstore.Extent{
			{Key: "k2", Offset: 0, Length: 20},
		})
		if err != nil {
			t.Fatalf("applyWriteExtents() error = %v", err)
		}
		if end != 20 {
			t.Fatalf("writeEnd = %d, want 20", end)
		}
		want := []FileExtent{
			{FileOffset: 0, Length: 20, Key: "k2", ObjectOffset: 0},
			{FileOffset: 20, Length: 30, Key: "k1", ObjectOffset: 30},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("write_end_and_adjacent_merge", func(t *testing.T) {
		existing := []FileExtent{{FileOffset: 0, Length: 20, Key: "k1", ObjectOffset: 0}}
		got, end, err := applyWriteExtents(existing, 20, []objectstore.Extent{
			{Key: "k1", Offset: 20, Length: 15},
			{Key: "k2", Offset: 0, Length: 10},
		})
		if err != nil {
			t.Fatalf("applyWriteExtents() error = %v", err)
		}
		if end != 45 {
			t.Fatalf("writeEnd = %d, want 45", end)
		}
		want := []FileExtent{
			{FileOffset: 0, Length: 35, Key: "k1", ObjectOffset: 0},
			{FileOffset: 35, Length: 10, Key: "k2", ObjectOffset: 0},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("write_beyond_eof_creates_hole", func(t *testing.T) {
		existing := []FileExtent{{FileOffset: 0, Length: 10, Key: "k1", ObjectOffset: 0}}
		got, end, err := applyWriteExtents(existing, 100, []objectstore.Extent{
			{Key: "k2", Offset: 5, Length: 25},
		})
		if err != nil {
			t.Fatalf("applyWriteExtents() error = %v", err)
		}
		if end != 125 {
			t.Fatalf("writeEnd = %d, want 125", end)
		}
		want := []FileExtent{
			{FileOffset: 0, Length: 10, Key: "k1", ObjectOffset: 0},
			{FileOffset: 100, Length: 25, Key: "k2", ObjectOffset: 5},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("write_overlapping_multiple_extents_and_holes", func(t *testing.T) {
		existing := []FileExtent{
			{FileOffset: 0, Length: 10, Key: "k1", ObjectOffset: 0},
			{FileOffset: 10, Length: 20, Key: "k2", ObjectOffset: 0},
			{FileOffset: 40, Length: 15, Key: "k3", ObjectOffset: 5},
			{FileOffset: 60, Length: 30, Key: "k4", ObjectOffset: 10},
			{FileOffset: 100, Length: 10, Key: "k5", ObjectOffset: 0},
		}
		got, end, err := applyWriteExtents(existing, 15, []objectstore.Extent{
			{Key: "kw1", Offset: 0, Length: 25},
			{Key: "kw2", Offset: 3, Length: 35},
		})
		if err != nil {
			t.Fatalf("applyWriteExtents() error = %v", err)
		}
		if end != 75 {
			t.Fatalf("writeEnd = %d, want 75", end)
		}
		want := []FileExtent{
			{FileOffset: 0, Length: 10, Key: "k1", ObjectOffset: 0},
			{FileOffset: 10, Length: 5, Key: "k2", ObjectOffset: 0},
			{FileOffset: 15, Length: 25, Key: "kw1", ObjectOffset: 0},
			{FileOffset: 40, Length: 35, Key: "kw2", ObjectOffset: 3},
			{FileOffset: 75, Length: 15, Key: "k4", ObjectOffset: 25},
			{FileOffset: 100, Length: 10, Key: "k5", ObjectOffset: 0},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("invalid_inputs", func(t *testing.T) {
		if _, _, err := applyWriteExtents(nil, -1, nil); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("negative writeOff error = %v, want ErrOutOfRange", err)
		}
		if _, _, err := applyWriteExtents(nil, 0, []objectstore.Extent{{Key: "", Offset: 0, Length: 1}}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("empty key error = %v, want ErrInvalidInput", err)
		}
		if _, _, err := applyWriteExtents(nil, 0, []objectstore.Extent{{Key: "k1", Offset: -1, Length: 1}}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("negative offset error = %v, want ErrInvalidInput", err)
		}
		if _, _, err := applyWriteExtents(nil, 0, []objectstore.Extent{{Key: "k1", Offset: 0, Length: -1}}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("negative length error = %v, want ErrInvalidInput", err)
		}
		if _, _, err := applyWriteExtents(nil, math.MaxInt64-5, []objectstore.Extent{{Key: "k1", Offset: 0, Length: 10}}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("overflow writeEnd error = %v, want ErrInvalidInput", err)
		}
	})
}

func TestApplyTruncateExtents(t *testing.T) {
	existing := []FileExtent{
		{FileOffset: 0, Length: 20, Key: "k1", ObjectOffset: 0},
		{FileOffset: 30, Length: 20, Key: "k2", ObjectOffset: 10},
		{FileOffset: 50, Length: 30, Key: "k3", ObjectOffset: 0},
	}

	t.Run("truncate_to_zero", func(t *testing.T) {
		got, err := applyTruncateExtents(existing, 0)
		if err != nil {
			t.Fatalf("applyTruncateExtents(0) error = %v", err)
		}
		if got == nil || len(got) != 0 {
			t.Fatalf("got = %#v, want empty non-nil slice", got)
		}
	})

	t.Run("shrink_exact_boundary", func(t *testing.T) {
		got, err := applyTruncateExtents(existing, 50)
		if err != nil {
			t.Fatalf("applyTruncateExtents(50) error = %v", err)
		}
		want := existing[:2]
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("shrink_mid_extent", func(t *testing.T) {
		got, err := applyTruncateExtents(existing, 42)
		if err != nil {
			t.Fatalf("applyTruncateExtents(42) error = %v", err)
		}
		want := []FileExtent{
			{FileOffset: 0, Length: 20, Key: "k1", ObjectOffset: 0},
			{FileOffset: 30, Length: 12, Key: "k2", ObjectOffset: 10},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("shrink_into_hole", func(t *testing.T) {
		got, err := applyTruncateExtents(existing, 25)
		if err != nil {
			t.Fatalf("applyTruncateExtents(25) error = %v", err)
		}
		want := []FileExtent{
			{FileOffset: 0, Length: 20, Key: "k1", ObjectOffset: 0},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("expand_keeps_extents_sparse", func(t *testing.T) {
		got, err := applyTruncateExtents(existing, 200)
		if err != nil {
			t.Fatalf("applyTruncateExtents(200) error = %v", err)
		}
		if !reflect.DeepEqual(got, existing) {
			t.Fatalf("got = %+v, want %+v", got, existing)
		}
	})

	t.Run("negative_size", func(t *testing.T) {
		if _, err := applyTruncateExtents(existing, -1); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("applyTruncateExtents(-1) error = %v, want ErrInvalidInput", err)
		}
	})
}

func TestExtentPunchHole(t *testing.T) {
	t.Run("middle_split", func(t *testing.T) {
		existing := []FileExtent{{FileOffset: 10, Length: 100, Key: "k1", ObjectOffset: 50}}
		got, err := applyPunchHoleExtents(existing, 40, 20)
		if err != nil {
			t.Fatalf("applyPunchHoleExtents() error = %v", err)
		}
		want := []FileExtent{
			{FileOffset: 10, Length: 30, Key: "k1", ObjectOffset: 50},
			{FileOffset: 60, Length: 50, Key: "k1", ObjectOffset: 100},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("full_cover", func(t *testing.T) {
		existing := []FileExtent{
			{FileOffset: 0, Length: 20, Key: "k1", ObjectOffset: 0},
			{FileOffset: 30, Length: 20, Key: "k2", ObjectOffset: 10},
		}
		got, err := applyPunchHoleExtents(existing, 0, 50)
		if err != nil {
			t.Fatalf("applyPunchHoleExtents() error = %v", err)
		}
		if got == nil || len(got) != 0 {
			t.Fatalf("got = %#v, want empty non-nil slice", got)
		}
	})

	t.Run("partial_overlap_multiple_extents", func(t *testing.T) {
		existing := []FileExtent{
			{FileOffset: 0, Length: 10, Key: "k1", ObjectOffset: 0},
			{FileOffset: 10, Length: 20, Key: "k2", ObjectOffset: 5},
			{FileOffset: 40, Length: 15, Key: "k3", ObjectOffset: 2},
			{FileOffset: 60, Length: 30, Key: "k4", ObjectOffset: 10},
			{FileOffset: 100, Length: 10, Key: "k5", ObjectOffset: 0},
		}
		got, err := applyPunchHoleExtents(existing, 15, 60)
		if err != nil {
			t.Fatalf("applyPunchHoleExtents() error = %v", err)
		}
		want := []FileExtent{
			{FileOffset: 0, Length: 10, Key: "k1", ObjectOffset: 0},
			{FileOffset: 10, Length: 5, Key: "k2", ObjectOffset: 5},
			{FileOffset: 75, Length: 15, Key: "k4", ObjectOffset: 25},
			{FileOffset: 100, Length: 10, Key: "k5", ObjectOffset: 0},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got = %+v, want %+v", got, want)
		}
	})

	t.Run("adjacent_holes", func(t *testing.T) {
		existing := []FileExtent{{FileOffset: 0, Length: 100, Key: "k1", ObjectOffset: 0}}
		afterFirst, err := applyPunchHoleExtents(existing, 20, 20)
		if err != nil {
			t.Fatalf("first punch error = %v", err)
		}
		afterSecond, err := applyPunchHoleExtents(afterFirst, 40, 20)
		if err != nil {
			t.Fatalf("second punch error = %v", err)
		}
		want := []FileExtent{
			{FileOffset: 0, Length: 20, Key: "k1", ObjectOffset: 0},
			{FileOffset: 60, Length: 40, Key: "k1", ObjectOffset: 60},
		}
		if !reflect.DeepEqual(afterSecond, want) {
			t.Fatalf("got = %+v, want %+v", afterSecond, want)
		}
	})

	t.Run("zero_length_and_no_overlap", func(t *testing.T) {
		existing := []FileExtent{{FileOffset: 10, Length: 20, Key: "k1", ObjectOffset: 0}}
		gotZero, err := applyPunchHoleExtents(existing, 15, 0)
		if err != nil {
			t.Fatalf("zero-len punch error = %v", err)
		}
		if !reflect.DeepEqual(gotZero, existing) {
			t.Fatalf("gotZero = %+v, want %+v", gotZero, existing)
		}
		gotOutside, err := applyPunchHoleExtents(existing, 30, 50)
		if err != nil {
			t.Fatalf("outside punch error = %v", err)
		}
		if !reflect.DeepEqual(gotOutside, existing) {
			t.Fatalf("gotOutside = %+v, want %+v", gotOutside, existing)
		}
	})

	t.Run("invalid_inputs", func(t *testing.T) {
		if _, err := applyPunchHoleExtents(nil, -1, 10); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("negative holeOff error = %v, want ErrOutOfRange", err)
		}
		if _, err := applyPunchHoleExtents(nil, 0, -1); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("negative holeLen error = %v, want ErrInvalidInput", err)
		}
		if _, err := applyPunchHoleExtents(nil, math.MaxInt64-5, 10); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("overflow holeEnd error = %v, want ErrOutOfRange", err)
		}
		badExisting := []FileExtent{{FileOffset: 0, Length: 0, Key: "k1", ObjectOffset: 0}}
		if _, err := applyPunchHoleExtents(badExisting, 0, 5); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("invalid existing error = %v, want ErrInvalidInput", err)
		}
	})
}

func TestReadFileExtents(t *testing.T) {
	ctx := context.Background()
	store := newMemObjectStore()
	store.putDirect("obj1", []byte("0123456789abcdefghij"))
	store.putDirect("obj2", []byte("XYZ_HELLO_WORLD!"))

	extents := []FileExtent{
		{FileOffset: 3, Length: 7, Key: "obj1", ObjectOffset: 2},
		{FileOffset: 15, Length: 8, Key: "obj2", ObjectOffset: 4},
	}
	const fileSize int64 = 30
	wantFull := make([]byte, fileSize)
	copy(wantFull[3:10], "2345678")
	copy(wantFull[15:23], "HELLO_WO")

	t.Run("full_read_exact_eof_zero_fills_dirty_buffer", func(t *testing.T) {
		dst := bytes.Repeat([]byte{0xFF}, int(fileSize))
		n, err := readFileExtents(ctx, store, extents, fileSize, dst, 0)
		if err != nil {
			t.Fatalf("readFileExtents() error = %v, want nil", err)
		}
		if n != int(fileSize) {
			t.Fatalf("n = %d, want %d", n, fileSize)
		}
		if !bytes.Equal(dst, wantFull) {
			t.Fatalf("dst = %q, want %q", dst, wantFull)
		}
	})

	t.Run("partial_eof_read", func(t *testing.T) {
		dst := bytes.Repeat([]byte{0xAA}, 25)
		n, err := readFileExtents(ctx, store, extents, fileSize, dst, 12)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("err = %v, want io.EOF", err)
		}
		if n != 18 {
			t.Fatalf("n = %d, want 18", n)
		}
		if !bytes.Equal(dst[:n], wantFull[12:]) {
			t.Fatalf("dst[:n] = %q, want %q", dst[:n], wantFull[12:])
		}
	})

	t.Run("all_subranges_with_chunked_store", func(t *testing.T) {
		chunked := newMemObjectStore()
		chunked.putDirect("obj1", []byte("0123456789abcdefghij"))
		chunked.putDirect("obj2", []byte("XYZ_HELLO_WORLD!"))
		chunked.maxReadChunk = 3
		chunked.returnEOFAtExactEnd = true

		for off := int64(0); off <= fileSize+2; off++ {
			for length := 0; length <= int(fileSize)+5; length++ {
				dst := bytes.Repeat([]byte{0xEE}, length)
				n, err := readFileExtents(ctx, chunked, extents, fileSize, dst, off)
				if length == 0 {
					if n != 0 || err != nil {
						t.Fatalf("off=%d len=0: got (%d, %v), want (0, nil)", off, n, err)
					}
					continue
				}
				if off >= fileSize {
					if n != 0 || !errors.Is(err, io.EOF) {
						t.Fatalf("off=%d len=%d: got (%d, %v), want (0, io.EOF)", off, length, n, err)
					}
					continue
				}
				avail := int(fileSize - off)
				wantN := min(length, avail)
				wantEOF := length > avail
				if n != wantN {
					t.Fatalf("off=%d len=%d: n = %d, want %d (err=%v)", off, length, n, wantN, err)
				}
				if wantEOF && !errors.Is(err, io.EOF) {
					t.Fatalf("off=%d len=%d: err = %v, want io.EOF", off, length, err)
				}
				if !wantEOF && err != nil {
					t.Fatalf("off=%d len=%d: err = %v, want nil", off, length, err)
				}
				if !bytes.Equal(dst[:n], wantFull[off:off+int64(n)]) {
					t.Fatalf("off=%d len=%d: data mismatch", off, length)
				}
			}
		}
	})

	t.Run("pure_sparse_file", func(t *testing.T) {
		dst := bytes.Repeat([]byte{0xFF}, 10)
		n, err := readFileExtents(ctx, store, nil, 100, dst, 50)
		if err != nil || n != 10 {
			t.Fatalf("got (%d, %v), want (10, nil)", n, err)
		}
		if !bytes.Equal(dst, make([]byte, 10)) {
			t.Fatalf("expected all zeros, got %v", dst)
		}
	})

	t.Run("error_cases", func(t *testing.T) {
		dst := make([]byte, 4)
		if _, err := readFileExtents(nil, store, extents, fileSize, dst, 0); !errors.Is(err, ErrNilContext) {
			t.Fatalf("nil ctx error = %v, want ErrNilContext", err)
		}
		if _, err := readFileExtents(ctx, nil, extents, fileSize, dst, 0); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("nil store error = %v, want ErrInvalidInput", err)
		}
		if _, err := readFileExtents(ctx, store, extents, fileSize, dst, -1); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("negative off error = %v, want ErrOutOfRange", err)
		}
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := readFileExtents(cctx, store, nil, 100, dst, 0); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled ctx error = %v, want context.Canceled", err)
		}

		shortStore := newMemObjectStore()
		shortStore.putDirect("short", []byte("ab"))
		shortExts := []FileExtent{{FileOffset: 0, Length: 5, Key: "short", ObjectOffset: 0}}
		n, err := readFileExtents(ctx, shortStore, shortExts, 5, make([]byte, 5), 0)
		if n != 2 || !errors.Is(err, ErrIntegrityMismatch) {
			t.Fatalf("truncated object got (%d, %v), want (2, ErrIntegrityMismatch)", n, err)
		}

		zeroStore := newMemObjectStore()
		zeroStore.putDirect("z", []byte("abcde"))
		zeroStore.forceZeroRead = true
		if _, err := readFileExtents(ctx, zeroStore, []FileExtent{{FileOffset: 0, Length: 5, Key: "z", ObjectOffset: 0}}, 5, make([]byte, 5), 0); !errors.Is(err, ErrIntegrityMismatch) {
			t.Fatalf("zero read error = %v, want ErrIntegrityMismatch", err)
		}

		if _, err := readFileExtents(ctx, store, []FileExtent{{FileOffset: 0, Length: 5, Key: "missing", ObjectOffset: 0}}, 5, make([]byte, 5), 0); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("missing object error = %v, want objectstore.ErrNotFound", err)
		}

		interleavedStore := newMemObjectStore()
		interleavedStore.putDirect("ok1", []byte("ABCDEFG"))
		interleavedStore.putDirect("short2", []byte("xyz"))
		interleavedExts := []FileExtent{
			{FileOffset: 3, Length: 7, Key: "ok1", ObjectOffset: 0},
			{FileOffset: 15, Length: 8, Key: "short2", ObjectOffset: 0},
		}
		dstInterleaved := bytes.Repeat([]byte{0xFF}, 30)
		n, err = readFileExtents(ctx, interleavedStore, interleavedExts, 30, dstInterleaved, 0)
		if n != 18 || !errors.Is(err, ErrIntegrityMismatch) || !errors.Is(err, objectstore.ErrIntegrityMismatch) {
			t.Fatalf("interleaved truncated got (%d, %v), want (18, ErrIntegrityMismatch)", n, err)
		}
		wantPrefix := append(append(append(make([]byte, 3), []byte("ABCDEFG")...), make([]byte, 5)...), []byte("xyz")...)
		if !bytes.Equal(dstInterleaved[:n], wantPrefix) {
			t.Fatalf("interleaved dst[:n] = %q, want %q", dstInterleaved[:n], wantPrefix)
		}

		mismatchStore := newMemObjectStore()
		mismatchStore.putDirect("obj1", []byte("0123456789"))
		mismatchStore.putDirect("obj2", []byte("abcdefghij"))
		mismatchStore.truncateBatchResult = true
		n, err = readFileExtents(ctx, mismatchStore, extents, fileSize, make([]byte, fileSize), 0)
		if n != 0 || !errors.Is(err, ErrIntegrityMismatch) {
			t.Fatalf("batch count mismatch got (%d, %v), want (0, ErrIntegrityMismatch)", n, err)
		}

		errBoom := errors.New("read batch failed")
		errBatchStore := newMemObjectStore()
		errBatchStore.putDirect("obj1", []byte("0123456789"))
		errBatchStore.putDirect("obj2", []byte("abcdefghij"))
		errBatchStore.batchErr = errBoom
		n, err = readFileExtents(ctx, errBatchStore, extents, fileSize, make([]byte, fileSize), 0)
		if n != 0 || !errors.Is(err, errBoom) {
			t.Fatalf("batch top-level error got (%d, %v), want (0, %v)", n, err, errBoom)
		}
	})
}

func TestReadExtentBatchUnit(t *testing.T) {
	ctx := context.Background()

	t.Run("single_request_with_retry_and_eof", func(t *testing.T) {
		objStore := newMemObjectStore()
		objStore.putDirect("k1", []byte("0123456789"))
		objStore.maxReadChunk = 3
		objStore.returnEOFAtExactEnd = true
		s := &pgStore{objects: objStore}

		dst := make([]byte, 10)
		res, err := s.ReadExtentBatch(ctx, []ExtentReadRequest{
			{
				Extent: FileExtent{FileOffset: 0, Length: 6, Key: "k1", ObjectOffset: 2},
				RelOff: 1,
				Dst:    dst,
			},
		})
		if err != nil || len(res) != 1 {
			t.Fatalf("ReadExtentBatch(single) = (%+v, %v)", res, err)
		}
		if res[0].N != 5 || !errors.Is(res[0].Err, io.EOF) || string(dst[:5]) != "34567" {
			t.Fatalf("res[0] = (%+v, %q), want (5, io.EOF, 34567)", res[0], dst[:5])
		}
	})

	t.Run("multi_request_per_item_errors_and_hit_eof", func(t *testing.T) {
		objStore := newMemObjectStore()
		objStore.putDirect("ok", []byte("0123456789"))
		objStore.putDirect("short", []byte("ab"))
		objStore.putDirect("zero", []byte("zzzz"))
		objStore.maxReadChunk = 2
		objStore.returnEOFAtExactEnd = true
		objStore.zeroReadKeys = map[objectstore.ObjectKey]bool{"zero": true}
		s := &pgStore{objects: objStore}

		bOK := make([]byte, 10)
		bShortEOF := make([]byte, 10)
		bZero := make([]byte, 4)
		bMissing := make([]byte, 4)
		reqs := []ExtentReadRequest{
			{Extent: FileExtent{FileOffset: 0, Length: 6, Key: "ok", ObjectOffset: 2}, RelOff: 1, Dst: bOK},
			{Extent: FileExtent{FileOffset: 0, Length: 5, Key: "short", ObjectOffset: 0}, RelOff: 0, Dst: bShortEOF},
			{Extent: FileExtent{FileOffset: 0, Length: 4, Key: "zero", ObjectOffset: 0}, RelOff: 0, Dst: bZero},
			{Extent: FileExtent{FileOffset: 0, Length: 4, Key: "missing", ObjectOffset: 0}, RelOff: 0, Dst: bMissing},
			{Extent: FileExtent{FileOffset: 0, Length: 4, Key: "ok", ObjectOffset: 0}, RelOff: -1, Dst: make([]byte, 4)},
		}

		res, err := s.ReadExtentBatch(ctx, reqs)
		if err != nil {
			t.Fatalf("ReadExtentBatch() top-level error = %v", err)
		}
		if len(res) != len(reqs) {
			t.Fatalf("len(res) = %d, want %d", len(res), len(reqs))
		}
		if res[0].N != 5 || !errors.Is(res[0].Err, io.EOF) || string(bOK[:5]) != "34567" {
			t.Fatalf("res[0] = (%+v, %q), want (5, io.EOF, 34567)", res[0], bOK[:5])
		}
		if res[1].N != 2 || !errors.Is(res[1].Err, ErrIntegrityMismatch) || !errors.Is(res[1].Err, objectstore.ErrIntegrityMismatch) || string(bShortEOF[:2]) != "ab" {
			t.Fatalf("res[1] = (%+v, %q), want (2, ErrIntegrityMismatch, ab)", res[1], bShortEOF[:2])
		}
		if res[2].N != 0 || !errors.Is(res[2].Err, ErrIntegrityMismatch) {
			t.Fatalf("res[2] = %+v, want (0, ErrIntegrityMismatch)", res[2])
		}
		if res[3].N != 0 || !errors.Is(res[3].Err, objectstore.ErrNotFound) {
			t.Fatalf("res[3] = %+v, want (0, objectstore.ErrNotFound)", res[3])
		}
		if !errors.Is(res[4].Err, ErrOutOfRange) {
			t.Fatalf("res[4] = %+v, want ErrOutOfRange", res[4])
		}
	})

	t.Run("top_level_count_mismatch_preserves_prevalidated_results", func(t *testing.T) {
		objStore := newMemObjectStore()
		objStore.putDirect("ok", []byte("0123456789"))
		objStore.truncateBatchResult = true
		s := &pgStore{objects: objStore}

		reqs := []ExtentReadRequest{
			{Extent: FileExtent{FileOffset: 0, Length: 4, Key: "ok", ObjectOffset: 0}, RelOff: -1, Dst: make([]byte, 4)},
			{Extent: FileExtent{FileOffset: 0, Length: 4, Key: "ok", ObjectOffset: 0}, RelOff: 0, Dst: make([]byte, 4)},
			{Extent: FileExtent{FileOffset: 0, Length: 4, Key: "ok", ObjectOffset: 4}, RelOff: 0, Dst: make([]byte, 4)},
		}
		res, err := s.ReadExtentBatch(ctx, reqs)
		if !errors.Is(err, ErrIntegrityMismatch) {
			t.Fatalf("ReadExtentBatch(count mismatch) error = %v, want ErrIntegrityMismatch", err)
		}
		if len(res) != len(reqs) || !errors.Is(res[0].Err, ErrOutOfRange) {
			t.Fatalf("ReadExtentBatch(count mismatch) res = %+v, want prevalidated ErrOutOfRange at index 0", res)
		}
	})
}

func TestWriteTruncateReadModel(t *testing.T) {
	ctx := context.Background()
	store := newMemObjectStore()
	store.maxObjectSize = 7

	var extents []FileExtent
	var model []byte

	writeAt := func(off int64, data []byte) {
		t.Helper()
		newExts, err := store.Put(ctx, bytes.NewReader(data))
		if err != nil {
			t.Fatalf("Put() error = %v", err)
		}
		var writeEnd int64
		extents, writeEnd, err = applyWriteExtents(extents, off, newExts)
		if err != nil {
			t.Fatalf("applyWriteExtents() error = %v", err)
		}
		if writeEnd > int64(len(model)) {
			grown := make([]byte, writeEnd)
			copy(grown, model)
			model = grown
		}
		copy(model[off:], data)
	}

	truncate := func(size int64) {
		t.Helper()
		var err error
		extents, err = applyTruncateExtents(extents, size)
		if err != nil {
			t.Fatalf("applyTruncateExtents(%d) error = %v", size, err)
		}
		if size < int64(len(model)) {
			model = model[:size]
		} else if size > int64(len(model)) {
			grown := make([]byte, size)
			copy(grown, model)
			model = grown
		}
	}

	verify := func(step string) {
		t.Helper()
		if err := validateFileExtents(extents, int64(len(model))); err != nil {
			t.Fatalf("%s: validateFileExtents() = %v", step, err)
		}
		got := bytes.Repeat([]byte{0xFF}, len(model))
		n, err := readFileExtents(ctx, store, extents, int64(len(model)), got, 0)
		if err != nil {
			t.Fatalf("%s: readFileExtents() error = %v", step, err)
		}
		if n != len(model) || !bytes.Equal(got, model) {
			t.Fatalf("%s: mismatch got=%q want=%q", step, got, model)
		}
	}

	writeAt(0, []byte("hello world from bowl"))
	verify("initial_write")
	writeAt(6, []byte("LAYER"))
	verify("overwrite_mid")
	writeAt(40, []byte("sparse_tail"))
	verify("write_beyond_eof")
	truncate(70)
	verify("truncate_expand")
	writeAt(15, []byte("0123456789abcdefghijklmnopqrstuvwxyz"))
	verify("overwrite_across_hole_and_extents")
	truncate(25)
	verify("truncate_shrink_mid")
	truncate(0)
	verify("truncate_zero")
}

func TestCollectObjectKeys(t *testing.T) {
	if got := collectObjectKeys(nil); got == nil || len(got) != 0 {
		t.Fatalf("collectObjectKeys(nil) = %#v, want empty non-nil slice", got)
	}
	extents := []FileExtent{
		{FileOffset: 0, Length: 5, Key: "k3", ObjectOffset: 0},
		{FileOffset: 5, Length: 5, Key: "k1", ObjectOffset: 0},
		{FileOffset: 10, Length: 5, Key: "k3", ObjectOffset: 5},
		{FileOffset: 15, Length: 5, Key: "k2", ObjectOffset: 0},
		{FileOffset: 20, Length: 5, Key: "k1", ObjectOffset: 5},
	}
	got := collectObjectKeys(extents)
	want := []string{"k1", "k2", "k3"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("collectObjectKeys() = %v, want %v", got, want)
	}
}

func TestDiffObjectKeys(t *testing.T) {
	oldKeys := []string{"k3", "k1", "k2", "k1"}
	newKeys := []string{"k4", "k2", "k5", "k2"}
	oldCopy := append([]string(nil), oldKeys...)
	newCopy := append([]string(nil), newKeys...)

	added, removed := diffObjectKeys(oldKeys, newKeys)
	if !reflect.DeepEqual(added, []string{"k4", "k5"}) {
		t.Fatalf("added = %v, want [k4 k5]", added)
	}
	if !reflect.DeepEqual(removed, []string{"k1", "k3"}) {
		t.Fatalf("removed = %v, want [k1 k3]", removed)
	}
	if !reflect.DeepEqual(oldKeys, oldCopy) || !reflect.DeepEqual(newKeys, newCopy) {
		t.Fatalf("diffObjectKeys mutated input slices")
	}

	a2, r2 := diffObjectKeys([]string{"a", "b"}, []string{"a", "b"})
	if a2 == nil || len(a2) != 0 || r2 == nil || len(r2) != 0 {
		t.Fatalf("identical diff = (%#v, %#v), want empty non-nil slices", a2, r2)
	}

	a3, r3 := diffObjectKeys(nil, []string{"x", "a"})
	if !reflect.DeepEqual(a3, []string{"a", "x"}) || len(r3) != 0 {
		t.Fatalf("empty old diff = (%v, %v), want ([a x], [])", a3, r3)
	}

	a4, r4 := diffObjectKeys([]string{"x", "a"}, nil)
	if len(a4) != 0 || !reflect.DeepEqual(r4, []string{"a", "x"}) {
		t.Fatalf("empty new diff = (%v, %v), want ([], [a x])", a4, r4)
	}
}

func TestMapPackedSegments(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		got, err := mapPackedSegments(nil, nil)
		if err != nil {
			t.Fatalf("mapPackedSegments(nil, nil) error = %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("got = %+v, want empty map", got)
		}
	})

	t.Run("straddle_multiple_packed_objects_and_merge_fragments", func(t *testing.T) {

		segments := []packSegment{
			{Ino: 2, FileOffset: 0, Length: 10, Key: "s1", ObjectOffset: 0},
			{Ino: 2, FileOffset: 10, Length: 15, Key: "s2", ObjectOffset: 0},
			{Ino: 2, FileOffset: 25, Length: 15, Key: "s3", ObjectOffset: 0},
			{Ino: 3, FileOffset: 100, Length: 20, Key: "s4", ObjectOffset: 0},
		}
		packed := []objectstore.Extent{
			{Key: "p1", Offset: 5, Length: 20},
			{Key: "p0", Offset: 0, Length: 0},
			{Key: "p2", Offset: 0, Length: 15},
			{Key: "p3", Offset: 2, Length: 25},
		}

		got, err := mapPackedSegments(segments, packed)
		if err != nil {
			t.Fatalf("mapPackedSegments() error = %v", err)
		}

		wantIno2 := []FileExtent{
			{FileOffset: 0, Length: 20, Key: "p1", ObjectOffset: 5},
			{FileOffset: 20, Length: 15, Key: "p2", ObjectOffset: 0},
			{FileOffset: 35, Length: 5, Key: "p3", ObjectOffset: 2},
		}
		wantIno3 := []FileExtent{
			{FileOffset: 100, Length: 20, Key: "p3", ObjectOffset: 7},
		}

		if !reflect.DeepEqual(got[2], wantIno2) {
			t.Fatalf("ino 2 extents = %+v, want %+v", got[2], wantIno2)
		}
		if !reflect.DeepEqual(got[3], wantIno3) {
			t.Fatalf("ino 3 extents = %+v, want %+v", got[3], wantIno3)
		}
	})

	t.Run("end_to_end_pack_and_read_back", func(t *testing.T) {
		ctx := context.Background()
		store := newMemObjectStore()
		store.maxObjectSize = 16

		fileData := map[Ino][]byte{
			10: []byte("file-ten-first-part-and-second-part"),
			11: []byte("eleven-short"),
			12: []byte("twelve-with-a-very-long-payload-spanning-multiple-chunks!"),
		}

		var segments []packSegment
		var stream bytes.Buffer
		for _, ino := range []Ino{10, 11, 12} {
			data := fileData[ino]
			for off := 0; off < len(data); off += 7 {
				end := min(off+7, len(data))
				chunk := data[off:end]
				key := objectstore.ObjectKey(fmt.Sprintf("frag-%d-%d", ino, off))
				store.putDirect(key, chunk)
				segments = append(segments, packSegment{
					Ino:          ino,
					FileOffset:   int64(off),
					Length:       int64(len(chunk)),
					Key:          key,
					ObjectOffset: 0,
				})
				stream.Write(chunk)
			}
		}

		packed, err := store.Put(ctx, bytes.NewReader(stream.Bytes()))
		if err != nil {
			t.Fatalf("store.Put() error = %v", err)
		}
		mapped, err := mapPackedSegments(segments, packed)
		if err != nil {
			t.Fatalf("mapPackedSegments() error = %v", err)
		}

		for ino, want := range fileData {
			got := make([]byte, len(want))
			n, err := readFileExtents(ctx, store, mapped[ino], int64(len(want)), got, 0)
			if err != nil || n != len(want) || !bytes.Equal(got, want) {
				t.Fatalf("ino %d read back = (%d, %v, %q), want (%d, nil, %q)", ino, n, err, got, len(want), want)
			}
		}
	})

	t.Run("error_cases", func(t *testing.T) {
		segs := []packSegment{{Ino: 2, FileOffset: 0, Length: 10, Key: "s1", ObjectOffset: 0}}
		if _, err := mapPackedSegments(segs, []objectstore.Extent{{Key: "p1", Offset: 0, Length: 9}}); !errors.Is(err, ErrIntegrityMismatch) {
			t.Fatalf("length mismatch error = %v, want ErrIntegrityMismatch", err)
		}
		if _, err := mapPackedSegments([]packSegment{{Ino: 0, FileOffset: 0, Length: 5}}, []objectstore.Extent{{Key: "p1", Offset: 0, Length: 5}}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("zero ino error = %v, want ErrInvalidInput", err)
		}
		if _, err := mapPackedSegments([]packSegment{{Ino: 2, FileOffset: 0, Length: 0}}, nil); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("zero length segment error = %v, want ErrInvalidInput", err)
		}
		if _, err := mapPackedSegments(segs, []objectstore.Extent{{Key: "", Offset: 0, Length: 10}}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("invalid packed key error = %v, want ErrInvalidInput", err)
		}

		overlapping := []packSegment{
			{Ino: 2, FileOffset: 0, Length: 10},
			{Ino: 2, FileOffset: 5, Length: 10},
		}
		if _, err := mapPackedSegments(overlapping, []objectstore.Extent{{Key: "p1", Offset: 0, Length: 20}}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("overlapping segments error = %v, want ErrInvalidInput", err)
		}
	})
}

func TestSplitExtentsAroundRange(t *testing.T) {
	t.Run("partial_and_full_overlaps", func(t *testing.T) {
		existing := []FileExtent{
			{FileOffset: 0, Length: 10, Key: "k0", ObjectOffset: 100},
			{FileOffset: 10, Length: 10, Key: "k1", ObjectOffset: 200},
			{FileOffset: 20, Length: 10, Key: "k2", ObjectOffset: 300},
			{FileOffset: 30, Length: 10, Key: "k3", ObjectOffset: 400},
			{FileOffset: 40, Length: 10, Key: "k4", ObjectOffset: 500},
		}

		before, after := splitExtentsAroundRange(existing, 15, 35)
		wantBefore := []FileExtent{
			{FileOffset: 0, Length: 10, Key: "k0", ObjectOffset: 100},
			{FileOffset: 10, Length: 5, Key: "k1", ObjectOffset: 200},
		}
		wantAfter := []FileExtent{
			{FileOffset: 35, Length: 5, Key: "k3", ObjectOffset: 405},
			{FileOffset: 40, Length: 10, Key: "k4", ObjectOffset: 500},
		}
		if !reflect.DeepEqual(before, wantBefore) {
			t.Fatalf("before = %+v, want %+v", before, wantBefore)
		}
		if !reflect.DeepEqual(after, wantAfter) {
			t.Fatalf("after = %+v, want %+v", after, wantAfter)
		}
	})

	t.Run("split_single_extent_in_middle", func(t *testing.T) {
		existing := []FileExtent{
			{FileOffset: 10, Length: 30, Key: "k1", ObjectOffset: 50},
		}

		before, after := splitExtentsAroundRange(existing, 18, 28)
		wantBefore := []FileExtent{
			{FileOffset: 10, Length: 8, Key: "k1", ObjectOffset: 50},
		}
		wantAfter := []FileExtent{
			{FileOffset: 28, Length: 12, Key: "k1", ObjectOffset: 68},
		}
		if !reflect.DeepEqual(before, wantBefore) {
			t.Fatalf("before = %+v, want %+v", before, wantBefore)
		}
		if !reflect.DeepEqual(after, wantAfter) {
			t.Fatalf("after = %+v, want %+v", after, wantAfter)
		}
	})

	t.Run("exact_boundaries", func(t *testing.T) {
		existing := []FileExtent{
			{FileOffset: 0, Length: 10, Key: "k0", ObjectOffset: 0},
			{FileOffset: 10, Length: 10, Key: "k1", ObjectOffset: 10},
			{FileOffset: 20, Length: 10, Key: "k2", ObjectOffset: 20},
		}

		before, after := splitExtentsAroundRange(existing, 10, 20)
		wantBefore := []FileExtent{
			{FileOffset: 0, Length: 10, Key: "k0", ObjectOffset: 0},
		}
		wantAfter := []FileExtent{
			{FileOffset: 20, Length: 10, Key: "k2", ObjectOffset: 20},
		}
		if !reflect.DeepEqual(before, wantBefore) {
			t.Fatalf("before = %+v, want %+v", before, wantBefore)
		}
		if !reflect.DeepEqual(after, wantAfter) {
			t.Fatalf("after = %+v, want %+v", after, wantAfter)
		}
	})
}
