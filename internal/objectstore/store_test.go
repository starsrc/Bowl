package objectstore_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/objectstore"
)

func makePattern(size int, seed byte) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((i*31 + int(seed)*17 + i/257 + 7) & 0xff)
	}
	return data
}

func assertObjectBytes(t *testing.T, ctx context.Context, st objectstore.Store, key objectstore.ObjectKey, want []byte) {
	t.Helper()
	got := make([]byte, len(want))
	n, err := st.ReadAt(ctx, key, got, 0)
	if err != nil || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("ReadAt(%s) = (%d, %v), match=%v, want %d bytes", key, n, err, bytes.Equal(got, want), len(want))
	}
}

func newTestStore(t *testing.T, opts objectstore.Options) objectstore.Store {
	t.Helper()
	if opts.DataDir == "" {
		opts.DataDir = t.TempDir()
	}
	st, err := objectstore.New(context.Background(), opts)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return st
}

func countObjectFiles(t *testing.T, dataDir string) int {
	t.Helper()
	count := 0
	err := filepath.WalkDir(filepath.Join(dataDir, "objects"), func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(objects) error = %v", err)
	}
	return count
}

type cancelAfterNReader struct {
	data   []byte
	offset int
	limit  int
	cancel context.CancelFunc
}

func (r *cancelAfterNReader) Read(p []byte) (int, error) {
	if r.offset >= len(r.data) {
		return 0, io.EOF
	}
	step := min(len(p), 8192)
	rem := len(r.data) - r.offset
	if step > rem {
		step = rem
	}
	n := copy(p[:step], r.data[r.offset:r.offset+step])
	r.offset += n
	if r.cancel != nil && r.offset >= r.limit {
		r.cancel()
		r.cancel = nil
	}
	return n, nil
}

type errAfterNReader struct {
	data   []byte
	offset int
	limit  int
	err    error
}

func (r *errAfterNReader) Read(p []byte) (int, error) {
	if r.offset >= r.limit {
		return 0, r.err
	}
	rem := min(r.limit-r.offset, len(p))
	n := copy(p[:rem], r.data[r.offset:r.offset+rem])
	r.offset += n
	return n, nil
}

type zeroProgressReader struct{}

func (zeroProgressReader) Read(p []byte) (int, error) {
	return 0, nil
}

type stubReadStore struct {
	objects         map[objectstore.ObjectKey][]byte
	zeroRead        bool
	readBatchCalled int
}

func statLocalObject(t *testing.T, dataDir string, key objectstore.ObjectKey) (os.FileInfo, error) {
	t.Helper()
	rel, err := objectstore.LocalObjectRelPath(key)
	if err != nil {
		t.Fatalf("LocalObjectRelPath(%q) error = %v", key, err)
	}
	return os.Stat(filepath.Join(dataDir, rel))
}

func readAllExtents(ctx context.Context, s objectstore.Store, extents []objectstore.Extent, dst []byte, off int64) (int, error) {
	r, err := objectstore.NewExtentReader(ctx, s, extents)
	if err != nil {
		return 0, err
	}
	return r.ReadAt(dst, off)
}

func (s *stubReadStore) Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error) {
	return nil, errors.New("not implemented")
}

func (s *stubReadStore) ReadAt(ctx context.Context, key objectstore.ObjectKey, dst []byte, off int64) (int, error) {
	if s.zeroRead {
		return 0, nil
	}
	data, ok := s.objects[key]
	if !ok {
		return 0, objectstore.ErrNotFound
	}
	if off < 0 {
		return 0, objectstore.ErrOutOfRange
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= int64(len(data)) {
		return 0, io.EOF
	}
	n := copy(dst, data[off:])
	if n < len(dst) {
		return n, io.EOF
	}
	return n, nil
}

func (s *stubReadStore) ReadBatch(ctx context.Context, reqs []objectstore.ReadRequest) ([]objectstore.ReadResult, error) {
	if ctx == nil {
		return nil, objectstore.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.readBatchCalled++
	results := make([]objectstore.ReadResult, len(reqs))
	for i, req := range reqs {
		n, err := s.ReadAt(ctx, req.Key, req.Dst, req.Offset)
		results[i] = objectstore.ReadResult{N: n, Err: err}
	}
	return results, nil
}

func (s *stubReadStore) Delete(ctx context.Context, key objectstore.ObjectKey) error {
	delete(s.objects, key)
	return nil
}

func TestOptionsNormalize(t *testing.T) {
	badCases := []struct {
		name string
		opts objectstore.Options
	}{
		{name: "empty_dir", opts: objectstore.Options{}},
		{name: "whitespace_dir", opts: objectstore.Options{DataDir: "   \t\n  "}},
		{name: "negative_max_size", opts: objectstore.Options{DataDir: "/tmp/store", MaxObjectSize: -1}},
		{name: "below_min_max_size", opts: objectstore.Options{DataDir: "/tmp/store", MaxObjectSize: objectstore.MinObjectSize - 1}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.opts.Normalize(); !errors.Is(err, objectstore.ErrInvalidInput) {
				t.Fatalf("Normalize() error = %v, want ErrInvalidInput", err)
			}
		})
	}

	norm, err := (objectstore.Options{
		DataDir: "/tmp/bowl//sub/../data/",
	}).Normalize()
	if err != nil {
		t.Fatalf("Normalize(defaults) error = %v", err)
	}
	if norm.DataDir != filepath.Clean("/tmp/bowl/data") {
		t.Fatalf("DataDir = %q, want %q", norm.DataDir, filepath.Clean("/tmp/bowl/data"))
	}
	if norm.MaxObjectSize != objectstore.DefaultMaxObjectSize {
		t.Fatalf("MaxObjectSize = %d, want %d", norm.MaxObjectSize, objectstore.DefaultMaxObjectSize)
	}

	minNorm, err := (objectstore.Options{
		DataDir:       "/tmp/bowl",
		MaxObjectSize: objectstore.MinObjectSize,
	}).Normalize()
	if err != nil {
		t.Fatalf("Normalize(min) error = %v", err)
	}
	if minNorm.MaxObjectSize != objectstore.MinObjectSize {
		t.Fatalf("Normalize(min) = %+v", minNorm)
	}
}

func TestNewInvalidInputsAndCanceledContext(t *testing.T) {
	if _, err := objectstore.New(nil, objectstore.Options{}); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("New(nil, empty) error = %v, want ErrNilContext", err)
	}
	if _, err := objectstore.New(context.Background(), objectstore.Options{}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("New(empty) error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.New(context.Background(), objectstore.Options{
		DataDir:       t.TempDir(),
		MaxObjectSize: 1024,
	}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("New(small MaxObjectSize) error = %v, want ErrInvalidInput", err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := objectstore.New(canceled, objectstore.Options{
		DataDir: t.TempDir(),
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("New(canceled ctx) error = %v, want context.Canceled", err)
	}
}

func TestAllEntryPointsNilContext(t *testing.T) {
	if _, err := objectstore.New(nil, objectstore.Options{}); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("New(nil) error = %v, want ErrNilContext", err)
	}
	stub := &stubReadStore{}
	if _, err := objectstore.NewExtentReader(nil, stub, nil); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("NewExtentReader(nil) error = %v, want ErrNilContext", err)
	}

	st := newTestStore(t, objectstore.Options{})
	if _, err := st.Put(nil, bytes.NewReader([]byte("a"))); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("Put(nil) error = %v, want ErrNilContext", err)
	}
	if _, err := st.ReadAt(nil, "any-key", make([]byte, 4), 0); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("ReadAt(nil) error = %v, want ErrNilContext", err)
	}
	if _, err := st.ReadBatch(nil, nil); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("ReadBatch(nil) error = %v, want ErrNilContext", err)
	}
	if err := st.Delete(nil, "any-key"); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("Delete(nil) error = %v, want ErrNilContext", err)
	}
}

func TestExtentsUnit(t *testing.T) {
	if sz, err := objectstore.ExtentsSize(nil); err != nil || sz != 0 {
		t.Fatalf("ExtentsSize(nil) = (%d, %v), want (0, nil)", sz, err)
	}
	if sz, err := objectstore.ExtentsSize([]objectstore.Extent{}); err != nil || sz != 0 {
		t.Fatalf("ExtentsSize(empty) = (%d, %v), want (0, nil)", sz, err)
	}

	valid := []objectstore.Extent{
		{Key: "obj-a", Offset: 0, Length: 0},
		{Key: "obj-a", Offset: 10, Length: 50},
		{Key: "obj-b", Offset: 0, Length: 25},
	}
	if sz, err := objectstore.ExtentsSize(valid); err != nil || sz != 75 {
		t.Fatalf("ExtentsSize(valid) = (%d, %v), want (75, nil)", sz, err)
	}

	badCases := []struct {
		name string
		exts []objectstore.Extent
	}{
		{name: "empty_key", exts: []objectstore.Extent{{Key: "", Offset: 0, Length: 1}}},
		{name: "invalid_key", exts: []objectstore.Extent{{Key: "bad/key", Offset: 0, Length: 1}}},
		{name: "negative_offset", exts: []objectstore.Extent{{Key: "obj-a", Offset: -1, Length: 1}}},
		{name: "negative_length", exts: []objectstore.Extent{{Key: "obj-a", Offset: 0, Length: -1}}},
		{name: "range_overflow", exts: []objectstore.Extent{{Key: "obj-a", Offset: math.MaxInt64 - 5, Length: 10}}},
		{name: "total_overflow", exts: []objectstore.Extent{
			{Key: "obj-a", Offset: 0, Length: math.MaxInt64/2 + 10},
			{Key: "obj-b", Offset: 0, Length: math.MaxInt64/2 + 10},
		}},
	}
	for _, tc := range badCases {
		if _, err := objectstore.ExtentsSize(tc.exts); !errors.Is(err, objectstore.ErrInvalidInput) {
			t.Fatalf("ExtentsSize(%s) error = %v, want ErrInvalidInput", tc.name, err)
		}
	}

	pA := makePattern(1000, 1)
	pB := makePattern(1500, 2)
	pC := makePattern(800, 3)
	stub := &stubReadStore{
		objects: map[objectstore.ObjectKey][]byte{
			"obj-a": pA,
			"obj-b": pB,
			"obj-c": pC,
		},
	}

	exts := []objectstore.Extent{
		{Key: "obj-a", Offset: 0, Length: 0},
		{Key: "obj-a", Offset: 100, Length: 400},
		{Key: "obj-b", Offset: 0, Length: 0},
		{Key: "obj-b", Offset: 200, Length: 600},
		{Key: "obj-c", Offset: 50, Length: 300},
	}
	want := append(append(append([]byte(nil), pA[100:500]...), pB[200:800]...), pC[50:350]...)
	ctx := context.Background()

	extsCopy := append([]objectstore.Extent(nil), exts...)
	reader, err := objectstore.NewExtentReader(ctx, stub, extsCopy)
	if err != nil {
		t.Fatalf("NewExtentReader() error = %v", err)
	}
	extsCopy[1].Length = 1
	if reader.Size() != int64(len(want)) {
		t.Fatalf("ExtentReader.Size() = %d, want %d", reader.Size(), len(want))
	}

	cases := []struct {
		name    string
		off     int64
		size    int
		wantN   int
		wantErr error
	}{
		{name: "full", off: 0, size: len(want), wantN: len(want)},
		{name: "cross_1", off: 350, size: 150, wantN: 150},
		{name: "cross_all", off: 200, size: 950, wantN: 950},
		{name: "past_eof", off: int64(len(want) - 50), size: 200, wantN: 50, wantErr: io.EOF},
		{name: "at_eof", off: int64(len(want)), size: 16, wantN: 0, wantErr: io.EOF},
		{name: "empty_dst", off: int64(len(want) + 10), size: 0, wantN: 0},
	}
	for _, tc := range cases {
		var buf []byte
		if tc.size > 0 {
			buf = make([]byte, tc.size)
		}
		n, err := reader.ReadAt(buf, tc.off)
		if n != tc.wantN || !errors.Is(err, tc.wantErr) {
			t.Fatalf("ExtentReader.ReadAt(%s) = (%d, %v), want (%d, %v)", tc.name, n, err, tc.wantN, tc.wantErr)
		}
		if tc.wantN > 0 && !bytes.Equal(buf[:n], want[tc.off:tc.off+int64(n)]) {
			t.Fatalf("ExtentReader.ReadAt(%s) mismatch", tc.name)
		}
	}
	if stub.readBatchCalled == 0 {
		t.Fatalf("expected multi-extent reads to delegate to ReadBatch")
	}

	sec := io.NewSectionReader(reader, 350, 700)
	secGot, err := io.ReadAll(sec)
	if err != nil || !bytes.Equal(secGot, want[350:1050]) {
		t.Fatalf("SectionReader = (len=%d, err=%v)", len(secGot), err)
	}

	if _, err := objectstore.NewExtentReader(nil, stub, nil); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("NewExtentReader(nil ctx) error = %v, want ErrNilContext", err)
	}

	emptyReader, err := objectstore.NewExtentReader(ctx, stub, nil)
	if err != nil || emptyReader.Size() != 0 {
		t.Fatalf("NewExtentReader(empty) = (%+v, %v)", emptyReader, err)
	}
	if n, err := emptyReader.ReadAt(make([]byte, 4), 0); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("emptyReader.ReadAt = (%d, %v), want (0, io.EOF)", n, err)
	}

	var nilReader *objectstore.ExtentReader
	if nilReader.Size() != 0 {
		t.Fatalf("nilReader.Size() = %d, want 0", nilReader.Size())
	}
	if _, err := nilReader.ReadAt(make([]byte, 4), 0); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("nilReader.ReadAt error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.NewExtentReader(ctx, nil, exts); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("NewExtentReader(nil store) error = %v, want ErrInvalidInput", err)
	}
	if _, err := reader.ReadAt(make([]byte, 4), -1); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("reader.ReadAt(off=-1) error = %v, want ErrOutOfRange", err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	canceledReader, err := objectstore.NewExtentReader(canceledCtx, stub, exts)
	if err != nil {
		t.Fatalf("NewExtentReader(canceled) error = %v", err)
	}
	if _, err := canceledReader.ReadAt(make([]byte, 4), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceledReader.ReadAt error = %v, want context.Canceled", err)
	}

	truncated := []objectstore.Extent{{Key: "obj-c", Offset: 0, Length: int64(len(pC) + 50)}}
	if _, err := readAllExtents(ctx, stub, truncated, make([]byte, len(pC)+50), 0); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("ExtentReader.ReadAt(truncated) error = %v, want ErrIntegrityMismatch", err)
	}

	zeroStub := &stubReadStore{objects: stub.objects, zeroRead: true}
	if _, err := readAllExtents(ctx, zeroStub, exts[:2], make([]byte, 16), 0); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("ExtentReader.ReadAt(zero read) error = %v, want ErrIntegrityMismatch", err)
	}
}

func TestNewSpecialCharsInDataDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bowl store #1")
	st := newTestStore(t, objectstore.Options{DataDir: dir})
	ctx := context.Background()

	payload := makePattern(4096, 7)
	exts, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if len(exts) != 1 || exts[0].Offset != 0 || exts[0].Length != int64(len(payload)) {
		t.Fatalf("Put() extents = %+v", exts)
	}
	got := make([]byte, len(payload))
	if n, err := readAllExtents(ctx, st, exts, got, 0); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("readAllExtents() = (%d, %v), match=%v", n, err, bytes.Equal(got, payload))
	}
}

func TestPutVariants(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	const maxObjSize int64 = 128 << 10
	st := newTestStore(t, objectstore.Options{
		DataDir:       dir,
		MaxObjectSize: maxObjSize,
	})

	if exts, err := st.Put(ctx, bytes.NewReader(nil)); err != nil || exts != nil {
		t.Fatalf("Put(empty) = (%+v, %v), want (nil, nil)", exts, err)
	}
	if got := countObjectFiles(t, dir); got != 0 {
		t.Fatalf("object file count after zero-byte Put = %d, want 0", got)
	}

	sizes := []int{1, 100, 4096, 32768, 70000}
	seenKeys := make(map[objectstore.ObjectKey]struct{}, len(sizes))
	for i, sz := range sizes {
		payload := makePattern(sz, byte(i+1))
		exts, err := st.Put(ctx, bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("Put(small %d) error = %v", i, err)
		}
		if len(exts) != 1 || exts[0].Offset != 0 || exts[0].Length != int64(sz) {
			t.Fatalf("Put(small %d) extents = %+v, want 1 extent [0, +%d)", i, exts, sz)
		}
		key := exts[0].Key
		parsed, err := uuid.Parse(string(key))
		if err != nil || parsed.Version() != 7 {
			t.Fatalf("key = %q (err=%v, ver=%v), want UUIDv7", key, err, parsed.Version())
		}
		if _, dup := seenKeys[key]; dup {
			t.Fatalf("Put(small %d) reused key %q", i, key)
		}
		seenKeys[key] = struct{}{}

		fi, err := statLocalObject(t, dir, key)
		if err != nil || fi.Size() != int64(sz) {
			t.Fatalf("statLocalObject(%d) = (%v, %v), want size=%d", i, fi, err, sz)
		}
		assertObjectBytes(t, ctx, st, key, payload)
	}
	if got := countObjectFiles(t, dir); got != len(sizes) {
		t.Fatalf("object file count after small Puts = %d, want %d", got, len(sizes))
	}

	exactPayload := makePattern(int(maxObjSize), 20)
	exactExts, err := st.Put(ctx, bytes.NewReader(exactPayload))
	if err != nil {
		t.Fatalf("Put(exact MaxObjectSize) error = %v", err)
	}
	if len(exactExts) != 1 || exactExts[0].Offset != 0 || exactExts[0].Length != maxObjSize {
		t.Fatalf("Put(exact) extents = %+v, want 1 extent [0, +%d)", exactExts, maxObjSize)
	}
	if got := countObjectFiles(t, dir); got != len(sizes)+1 {
		t.Fatalf("object file count after exact Put = %d, want %d", got, len(sizes)+1)
	}
	assertObjectBytes(t, ctx, st, exactExts[0].Key, exactPayload)

	oversized := makePattern(int(maxObjSize)*2+int(maxObjSize)/2, 21)
	overExts, err := st.Put(ctx, bytes.NewReader(oversized))
	if err != nil {
		t.Fatalf("Put(2.5x MaxObjectSize) error = %v", err)
	}
	wantLens := []int64{maxObjSize, maxObjSize, maxObjSize / 2}
	if len(overExts) != len(wantLens) {
		t.Fatalf("Put(2.5x) len(extents) = %d, want %d", len(overExts), len(wantLens))
	}
	for i, ext := range overExts {
		if ext.Offset != 0 || ext.Length != wantLens[i] {
			t.Fatalf("overExts[%d] = %+v, want offset=0 length=%d", i, ext, wantLens[i])
		}
		fi, err := statLocalObject(t, dir, ext.Key)
		if err != nil || fi.Size() != wantLens[i] {
			t.Fatalf("statLocalObject(overExts[%d]) = (%v, %v), want size=%d", i, fi, err, wantLens[i])
		}
		start := int64(i) * maxObjSize
		assertObjectBytes(t, ctx, st, ext.Key, oversized[start:start+wantLens[i]])
	}

	reader, err := objectstore.NewExtentReader(ctx, st, overExts)
	if err != nil {
		t.Fatalf("NewExtentReader(2.5x) error = %v", err)
	}
	if reader.Size() != int64(len(oversized)) {
		t.Fatalf("ExtentReader.Size() = %d, want %d", reader.Size(), len(oversized))
	}
	gotReader := make([]byte, len(oversized))
	if n, err := reader.ReadAt(gotReader, 0); err != nil || n != len(oversized) || !bytes.Equal(gotReader, oversized) {
		t.Fatalf("ExtentReader.ReadAt(2.5x) = (%d, %v), match=%v", n, err, bytes.Equal(gotReader, oversized))
	}

	totalExpected := len(sizes) + 1 + len(wantLens)
	if got := countObjectFiles(t, dir); got != totalExpected {
		t.Fatalf("total object files = %d, want %d", got, totalExpected)
	}
}

func TestHighConcurrencyPutContinuity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	const maxObjSize int64 = objectstore.MinObjectSize
	st := newTestStore(t, objectstore.Options{
		DataDir:       dir,
		MaxObjectSize: maxObjSize,
	})

	const workers = 16
	type workerResult struct {
		payload []byte
		extents []objectstore.Extent
		err     error
	}
	results := make([]workerResult, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := range workers {
		size := int(maxObjSize)*2 + (i+1)*1337
		payload := makePattern(size, byte(i+10))
		wg.Add(1)
		go func(idx int, data []byte) {
			defer wg.Done()
			<-start
			exts, err := st.Put(ctx, bytes.NewReader(data))
			results[idx] = workerResult{
				payload: data,
				extents: exts,
				err:     err,
			}
		}(i, payload)
	}
	close(start)
	wg.Wait()

	allKeys := make(map[objectstore.ObjectKey]struct{})
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("worker %d Put() error = %v", i, res.err)
		}
		wantChunks := int((int64(len(res.payload)) + maxObjSize - 1) / maxObjSize)
		if len(res.extents) != wantChunks {
			t.Fatalf("worker %d len(extents) = %d, want %d", i, len(res.extents), wantChunks)
		}
		rem := int64(len(res.payload))
		for j, ext := range res.extents {
			wantLen := min(rem, maxObjSize)
			if ext.Offset != 0 || ext.Length != wantLen {
				t.Fatalf("worker %d extent[%d] = %+v, want offset=0 len=%d", i, j, ext, wantLen)
			}
			if _, dup := allKeys[ext.Key]; dup {
				t.Fatalf("worker %d extent[%d] duplicated key %q", i, j, ext.Key)
			}
			allKeys[ext.Key] = struct{}{}
			rem -= wantLen
		}
		got := make([]byte, len(res.payload))
		if n, err := readAllExtents(ctx, st, res.extents, got, 0); err != nil || n != len(res.payload) || !bytes.Equal(got, res.payload) {
			t.Fatalf("worker %d readAllExtents() = (%d, %v), match=%v", i, n, err, bytes.Equal(got, res.payload))
		}
	}

	if got := countObjectFiles(t, dir); got != len(allKeys) {
		t.Fatalf("object files = %d, want %d", got, len(allKeys))
	}
}

func TestPutErrorsAndAtomicRollback(t *testing.T) {
	ctx := context.Background()
	const maxObjSize int64 = objectstore.MinObjectSize

	t.Run("input_and_pre_canceled", func(t *testing.T) {
		dir := t.TempDir()
		st := newTestStore(t, objectstore.Options{
			DataDir:       dir,
			MaxObjectSize: maxObjSize,
		})

		if _, err := st.Put(ctx, nil); !errors.Is(err, objectstore.ErrInvalidInput) {
			t.Fatalf("Put(nil) error = %v, want ErrInvalidInput", err)
		}
		if _, err := st.Put(ctx, zeroProgressReader{}); !errors.Is(err, io.ErrNoProgress) {
			t.Fatalf("Put(zeroProgressReader) error = %v, want io.ErrNoProgress", err)
		}

		preCanceled, cancelPre := context.WithCancel(ctx)
		cancelPre()
		if _, err := st.Put(preCanceled, bytes.NewReader([]byte("hello"))); !errors.Is(err, context.Canceled) {
			t.Fatalf("Put(preCanceled) error = %v, want context.Canceled", err)
		}
		if got := countObjectFiles(t, dir); got != 0 {
			t.Fatalf("files after invalid Puts = %d, want 0", got)
		}
	})

	t.Run("mid_stream_reader_error_rolls_back_committed_chunks", func(t *testing.T) {
		dir := t.TempDir()
		st := newTestStore(t, objectstore.Options{
			DataDir:       dir,
			MaxObjectSize: maxObjSize,
		})

		errBoom := errors.New("stream error in chunk 2")
		totalSize := int(maxObjSize)*2 + 16384
		failAt := int(maxObjSize) + 20000
		if _, err := st.Put(ctx, &errAfterNReader{
			data:  makePattern(totalSize, 41),
			limit: failAt,
			err:   errBoom,
		}); !errors.Is(err, errBoom) {
			t.Fatalf("Put(errAfterN) error = %v, want %v", err, errBoom)
		}
		if got := countObjectFiles(t, dir); got != 0 {
			t.Fatalf("leftover files after mid-stream error = %d, want 0", got)
		}

		okPayload := makePattern(8192, 42)
		exts, err := st.Put(ctx, bytes.NewReader(okPayload))
		if err != nil || len(exts) != 1 {
			t.Fatalf("Put(recovery) = (%+v, %v), want 1 extent", exts, err)
		}
		assertObjectBytes(t, ctx, st, exts[0].Key, okPayload)
	})

	t.Run("mid_stream_ctx_cancel_rolls_back_committed_chunks", func(t *testing.T) {
		dir := t.TempDir()
		st := newTestStore(t, objectstore.Options{
			DataDir:       dir,
			MaxObjectSize: maxObjSize,
		})

		midCtx, cancelMid := context.WithCancel(ctx)
		defer cancelMid()
		reader := &cancelAfterNReader{
			data:   makePattern(int(maxObjSize)*2+16384, 43),
			limit:  int(maxObjSize) + 24576,
			cancel: cancelMid,
		}
		if _, err := st.Put(midCtx, reader); !errors.Is(err, context.Canceled) {
			t.Fatalf("Put(midCanceled) error = %v, want context.Canceled", err)
		}
		if got := countObjectFiles(t, dir); got != 0 {
			t.Fatalf("leftover files after mid-stream cancel = %d, want 0", got)
		}
	})
}

func TestReadAtAndExtentsIntegration(t *testing.T) {
	dir := t.TempDir()
	st := newTestStore(t, objectstore.Options{
		DataDir:       dir,
		MaxObjectSize: objectstore.MinObjectSize,
	})
	ctx := context.Background()

	if _, err := st.ReadAt(ctx, "bad/key", make([]byte, 4), 0); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("ReadAt(invalid) error = %v, want ErrInvalidInput", err)
	}
	if _, err := st.ReadAt(ctx, "missing-object", make([]byte, 4), 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("ReadAt(missing) error = %v, want ErrNotFound", err)
	}
	if _, err := st.ReadAt(ctx, "missing-object", nil, 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("ReadAt(missing, nil dst) error = %v, want ErrNotFound", err)
	}

	payload := makePattern(int(objectstore.MinObjectSize)*2+1500, 51)
	exts, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if len(exts) != 3 {
		t.Fatalf("Put() extents = %+v, want 3", exts)
	}
	key := exts[0].Key
	keyLen := exts[0].Length

	if _, err := st.ReadAt(ctx, key, make([]byte, 4), -1); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("ReadAt(off=-1) error = %v, want ErrOutOfRange", err)
	}
	if n, err := st.ReadAt(ctx, key, nil, 0); n != 0 || err != nil {
		t.Fatalf("ReadAt(nil dst) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := st.ReadAt(ctx, key, []byte{}, keyLen+100); n != 0 || err != nil {
		t.Fatalf("ReadAt(empty dst past EOF) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := st.ReadAt(ctx, key, make([]byte, 8), keyLen); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(off==size) = (%d, %v), want (0, io.EOF)", n, err)
	}
	overBuf := make([]byte, 500)
	n, err := st.ReadAt(ctx, key, overBuf, keyLen-200)
	if n != 200 || !errors.Is(err, io.EOF) || !bytes.Equal(overBuf[:n], payload[keyLen-200:keyLen]) {
		t.Fatalf("ReadAt(past EOF) = (%d, %v)", n, err)
	}

	reader, err := objectstore.NewExtentReader(ctx, st, exts)
	if err != nil {
		t.Fatalf("NewExtentReader() error = %v", err)
	}
	gotAll := make([]byte, len(payload))
	if n, err := reader.ReadAt(gotAll, 0); err != nil || n != len(payload) || !bytes.Equal(gotAll, payload) {
		t.Fatalf("ExtentReader.ReadAt(full) = (%d, %v), match=%v", n, err, bytes.Equal(gotAll, payload))
	}

	truncated := []objectstore.Extent{{Key: exts[2].Key, Offset: 0, Length: exts[2].Length + 100}}
	if _, err := readAllExtents(ctx, st, truncated, make([]byte, int(exts[2].Length)+100), 0); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("ExtentReader.ReadAt(truncated) error = %v, want ErrIntegrityMismatch", err)
	}

	rel, err := objectstore.LocalObjectRelPath(exts[2].Key)
	if err != nil {
		t.Fatalf("LocalObjectRelPath() error = %v", err)
	}
	if err := os.Remove(filepath.Join(dir, rel)); err != nil {
		t.Fatalf("os.Remove() error = %v", err)
	}
	if _, err := st.ReadAt(ctx, exts[2].Key, make([]byte, 16), 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("ReadAt(missing local file) error = %v, want ErrNotFound", err)
	}
}

func TestReadBatch(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t, objectstore.Options{})

	if res, err := st.ReadBatch(ctx, nil); err != nil || res != nil {
		t.Fatalf("ReadBatch(nil) = (%+v, %v), want (nil, nil)", res, err)
	}
	if res, err := st.ReadBatch(ctx, []objectstore.ReadRequest{}); err != nil || res != nil {
		t.Fatalf("ReadBatch(empty) = (%+v, %v), want (nil, nil)", res, err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := st.ReadBatch(canceled, []objectstore.ReadRequest{{Key: "k1", Dst: make([]byte, 4)}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadBatch(canceled) error = %v, want context.Canceled", err)
	}

	p1 := makePattern(8192, 71)
	p2 := makePattern(4096, 72)
	e1, err := st.Put(ctx, bytes.NewReader(p1))
	if err != nil {
		t.Fatalf("Put(p1) error = %v", err)
	}
	e2, err := st.Put(ctx, bytes.NewReader(p2))
	if err != nil {
		t.Fatalf("Put(p2) error = %v", err)
	}
	k1, k2 := e1[0].Key, e2[0].Key

	b0 := make([]byte, 512)
	b1 := make([]byte, 1024)
	b2 := make([]byte, 256)
	b3 := make([]byte, 200)
	b4 := make([]byte, 16)
	b5 := make([]byte, 16)
	b6 := make([]byte, 16)

	reqs := []objectstore.ReadRequest{
		{Key: k1, Offset: 4096, Dst: b0},
		{Key: k2, Offset: 500, Dst: b1},
		{Key: k1, Offset: 100, Dst: b2},
		{Key: k2, Offset: 4000, Dst: b3},
		{Key: "bad/key", Offset: 0, Dst: b4},
		{Key: k1, Offset: -5, Dst: b5},
		{Key: "missing-key", Offset: 0, Dst: b6},
		{Key: k1, Offset: 99999, Dst: nil},
		{Key: "missing-key", Offset: 0, Dst: nil},
	}

	results, err := st.ReadBatch(ctx, reqs)
	if err != nil {
		t.Fatalf("ReadBatch() error = %v", err)
	}
	if len(results) != len(reqs) {
		t.Fatalf("len(results) = %d, want %d", len(results), len(reqs))
	}

	if results[0].Err != nil || results[0].N != 512 || !bytes.Equal(b0, p1[4096:4608]) {
		t.Fatalf("results[0] = %+v, match=%v", results[0], bytes.Equal(b0, p1[4096:4608]))
	}
	if results[1].Err != nil || results[1].N != 1024 || !bytes.Equal(b1, p2[500:1524]) {
		t.Fatalf("results[1] = %+v, match=%v", results[1], bytes.Equal(b1, p2[500:1524]))
	}
	if results[2].Err != nil || results[2].N != 256 || !bytes.Equal(b2, p1[100:356]) {
		t.Fatalf("results[2] = %+v, match=%v", results[2], bytes.Equal(b2, p1[100:356]))
	}
	if !errors.Is(results[3].Err, io.EOF) || results[3].N != 96 || !bytes.Equal(b3[:96], p2[4000:]) {
		t.Fatalf("results[3] = %+v, match=%v", results[3], bytes.Equal(b3[:96], p2[4000:]))
	}
	if !errors.Is(results[4].Err, objectstore.ErrInvalidInput) {
		t.Fatalf("results[4].Err = %v, want ErrInvalidInput", results[4].Err)
	}
	if !errors.Is(results[5].Err, objectstore.ErrOutOfRange) {
		t.Fatalf("results[5].Err = %v, want ErrOutOfRange", results[5].Err)
	}
	if !errors.Is(results[6].Err, objectstore.ErrNotFound) {
		t.Fatalf("results[6].Err = %v, want ErrNotFound", results[6].Err)
	}
	if results[7].Err != nil || results[7].N != 0 {
		t.Fatalf("results[7] = %+v, want (0, nil)", results[7])
	}
	if !errors.Is(results[8].Err, objectstore.ErrNotFound) {
		t.Fatalf("results[8].Err = %v, want ErrNotFound", results[8].Err)
	}
}

func TestDeleteIdempotent(t *testing.T) {
	dir := t.TempDir()
	st := newTestStore(t, objectstore.Options{DataDir: dir})
	ctx := context.Background()

	if err := st.Delete(ctx, "invalid/key"); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Delete(invalid) error = %v, want ErrInvalidInput", err)
	}
	if err := st.Delete(ctx, "never-existed"); err != nil {
		t.Fatalf("Delete(missing) error = %v, want nil", err)
	}

	exts, err := st.Put(ctx, bytes.NewReader(makePattern(2048, 61)))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	key := exts[0].Key

	if err := st.Delete(ctx, key); err != nil {
		t.Fatalf("Delete(first) error = %v", err)
	}
	if err := st.Delete(ctx, key); err != nil {
		t.Fatalf("Delete(second) error = %v, want nil", err)
	}
	if _, err := st.ReadAt(ctx, key, nil, 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("ReadAt(deleted) = %v, want ErrNotFound", err)
	}
	rel, err := objectstore.LocalObjectRelPath(key)
	if err != nil {
		t.Fatalf("LocalObjectRelPath() error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, rel)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deleted .data still exists: %v", err)
	}
}

func TestConcurrentPutReadAtDeleteRace(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := objectstore.New(ctx, objectstore.Options{
		DataDir:       dir,
		MaxObjectSize: objectstore.MinObjectSize,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	type writtenItem struct {
		exts []objectstore.Extent
		data []byte
	}
	var (
		itemsMu sync.RWMutex
		items   []writtenItem
		wg      sync.WaitGroup
	)

	const writers = 4
	const putsPerWriter = 10
	for w := range writers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range putsPerWriter {
				data := makePattern(8192+(i*3571)%30000, byte(id*31+i))
				exts, err := st.Put(ctx, bytes.NewReader(data))
				if err != nil {
					t.Errorf("writer %d Put(%d) error = %v", id, i, err)
					return
				}
				got := make([]byte, len(data))
				if n, err := readAllExtents(ctx, st, exts, got, 0); err != nil {
					if !errors.Is(err, objectstore.ErrNotFound) {
						t.Errorf("writer %d readAllExtents(%d) error = %v", id, i, err)
					}
				} else if n != len(data) || !bytes.Equal(got, data) {
					t.Errorf("writer %d readAllExtents(%d) mismatch", id, i)
				}
				itemsMu.Lock()
				items = append(items, writtenItem{exts: exts, data: data})
				itemsMu.Unlock()
			}
		}(w)
	}

	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	for range 4 {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				itemsMu.RLock()
				n := len(items)
				var item writtenItem
				if n > 0 {
					item = items[n-1]
				}
				itemsMu.RUnlock()
				if n == 0 {
					time.Sleep(time.Millisecond)
					continue
				}
				buf := make([]byte, len(item.data))
				gotN, err := readAllExtents(ctx, st, item.exts, buf, 0)
				if err == nil && (gotN != len(item.data) || !bytes.Equal(buf, item.data)) {
					t.Errorf("concurrent readAllExtents corrupted data")
				} else if err != nil && !errors.Is(err, objectstore.ErrNotFound) {
					t.Errorf("concurrent readAllExtents unexpected error = %v", err)
				}
			}
		}()
	}

	wg.Wait()
	close(stopReaders)
	readerWG.Wait()

	keySet := make(map[objectstore.ObjectKey]struct{})
	for _, item := range items {
		for _, ext := range item.exts {
			keySet[ext.Key] = struct{}{}
		}
	}

	var delWG sync.WaitGroup
	for key := range keySet {
		k := key
		delWG.Add(2)
		go func() {
			defer delWG.Done()
			if err := st.Delete(ctx, k); err != nil {
				t.Errorf("concurrent Delete(%s) error = %v", k, err)
			}
		}()
		go func() {
			defer delWG.Done()
			buf := make([]byte, 64)
			_, err := st.ReadAt(ctx, k, buf, 0)
			if err != nil && !errors.Is(err, objectstore.ErrNotFound) && !errors.Is(err, io.EOF) {
				t.Errorf("concurrent ReadAt during Delete(%s) error = %v", k, err)
			}
		}()
	}
	delWG.Wait()

	reopened, err := objectstore.New(ctx, objectstore.Options{
		DataDir: dir,
	})
	if err != nil {
		t.Fatalf("reopen New() error = %v", err)
	}

	for key := range keySet {
		if _, err := reopened.ReadAt(ctx, key, nil, 0); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("ReadAt(%s) after reopen = %v, want ErrNotFound", key, err)
		}
	}
	if got := countObjectFiles(t, dir); got != 0 {
		t.Fatalf("leftover files after deleting all keys = %d, want 0", got)
	}
}

type configurableReadStore struct {
	objects              map[objectstore.ObjectKey][]byte
	maxReadChunk         int
	returnEOFAtExactEnd  bool
	zeroReadKeys         map[objectstore.ObjectKey]bool
	batchErr             error
	truncateBatchResults bool
	readBatchCalls       int
	readAtCalls          int
	onReadAt             func(call int, key objectstore.ObjectKey, off int64)
}

func (s *configurableReadStore) Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error) {
	return nil, errors.New("not implemented")
}

func (s *configurableReadStore) ReadAt(ctx context.Context, key objectstore.ObjectKey, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, objectstore.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.readAtCalls++
	if s.onReadAt != nil {
		s.onReadAt(s.readAtCalls, key, off)
	}
	if s.zeroReadKeys[key] {
		return 0, nil
	}
	data, ok := s.objects[key]
	if !ok {
		return 0, objectstore.ErrNotFound
	}
	if off < 0 {
		return 0, objectstore.ErrOutOfRange
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= int64(len(data)) {
		return 0, io.EOF
	}
	avail := len(data) - int(off)
	want := len(dst)
	hitEOF := false
	if want > avail {
		want = avail
		hitEOF = true
	}
	if s.maxReadChunk > 0 && want > s.maxReadChunk {
		want = s.maxReadChunk
		hitEOF = false
	}
	n := copy(dst[:want], data[off:off+int64(want)])
	if hitEOF || (s.returnEOFAtExactEnd && int(off)+n == len(data)) {
		return n, io.EOF
	}
	return n, nil
}

func (s *configurableReadStore) ReadBatch(ctx context.Context, reqs []objectstore.ReadRequest) ([]objectstore.ReadResult, error) {
	if ctx == nil {
		return nil, objectstore.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.readBatchCalls++
	if s.batchErr != nil {
		return nil, s.batchErr
	}
	results := make([]objectstore.ReadResult, len(reqs))
	for i, req := range reqs {
		n, err := s.ReadAt(ctx, req.Key, req.Dst, req.Offset)
		results[i] = objectstore.ReadResult{N: n, Err: err}
	}
	if s.truncateBatchResults && len(results) > 0 {
		return results[:len(results)-1], nil
	}
	return results, nil
}

func (s *configurableReadStore) Delete(ctx context.Context, key objectstore.ObjectKey) error {
	return nil
}

func TestReadExactAndReadBatchExact(t *testing.T) {
	ctx := context.Background()

	t.Run("nil_ctx_and_store", func(t *testing.T) {
		st := &configurableReadStore{objects: map[objectstore.ObjectKey][]byte{"k1": []byte("abcdef")}}
		if _, err := objectstore.ReadExact(nil, st, "k1", make([]byte, 4), 0); !errors.Is(err, objectstore.ErrNilContext) {
			t.Fatalf("ReadExact(nil ctx) error = %v, want ErrNilContext", err)
		}
		if _, err := objectstore.ReadExact(ctx, nil, "k1", make([]byte, 4), 0); !errors.Is(err, objectstore.ErrInvalidInput) {
			t.Fatalf("ReadExact(nil store) error = %v, want ErrInvalidInput", err)
		}
		if _, err := objectstore.ReadBatchExact(nil, st, nil); !errors.Is(err, objectstore.ErrNilContext) {
			t.Fatalf("ReadBatchExact(nil ctx) error = %v, want ErrNilContext", err)
		}
		if _, err := objectstore.ReadBatchExact(ctx, nil, nil); !errors.Is(err, objectstore.ErrInvalidInput) {
			t.Fatalf("ReadBatchExact(nil store) error = %v, want ErrInvalidInput", err)
		}
	})

	t.Run("read_exact_retries_eof_and_errors", func(t *testing.T) {
		st := &configurableReadStore{
			objects: map[objectstore.ObjectKey][]byte{
				"k1":    []byte("0123456789"),
				"short": []byte("abc"),
				"zero":  []byte("abcdef"),
			},
			maxReadChunk:        3,
			returnEOFAtExactEnd: true,
			zeroReadKeys:        map[objectstore.ObjectKey]bool{"zero": true},
		}

		dst := make([]byte, 10)
		n, err := objectstore.ReadExact(ctx, st, "k1", dst, 0)
		if err != nil || n != 10 || string(dst) != "0123456789" {
			t.Fatalf("ReadExact(full chunked+exactEOF) = (%d, %v, %q)", n, err, dst)
		}

		if n, err := objectstore.ReadExact(ctx, st, "k1", nil, 0); err != nil || n != 0 {
			t.Fatalf("ReadExact(empty dst) = (%d, %v), want (0, nil)", n, err)
		}

		shortDst := make([]byte, 5)
		n, err = objectstore.ReadExact(ctx, st, "short", shortDst, 0)
		if n != 3 || !errors.Is(err, objectstore.ErrIntegrityMismatch) || string(shortDst[:n]) != "abc" {
			t.Fatalf("ReadExact(premature EOF) = (%d, %v, %q), want (3, ErrIntegrityMismatch, abc)", n, err, shortDst[:n])
		}

		n, err = objectstore.ReadExact(ctx, st, "zero", make([]byte, 4), 0)
		if n != 0 || !errors.Is(err, objectstore.ErrIntegrityMismatch) {
			t.Fatalf("ReadExact(zero read) = (%d, %v), want (0, ErrIntegrityMismatch)", n, err)
		}

		n, err = objectstore.ReadExact(ctx, st, "missing", make([]byte, 4), 0)
		if n != 0 || !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("ReadExact(missing) = (%d, %v), want (0, ErrNotFound)", n, err)
		}

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		n, err = objectstore.ReadExact(canceledCtx, st, "k1", make([]byte, 4), 0)
		if n != 0 || !errors.Is(err, context.Canceled) {
			t.Fatalf("ReadExact(canceled) = (%d, %v), want (0, context.Canceled)", n, err)
		}

		midCtx, midCancel := context.WithCancel(ctx)
		midStore := &configurableReadStore{
			objects:      map[objectstore.ObjectKey][]byte{"k1": []byte("0123456789")},
			maxReadChunk: 3,
			onReadAt: func(call int, _ objectstore.ObjectKey, _ int64) {
				if call == 1 {
					midCancel()
				}
			},
		}
		midDst := make([]byte, 8)
		n, err = objectstore.ReadExact(midCtx, midStore, "k1", midDst, 0)
		if n != 3 || !errors.Is(err, context.Canceled) {
			t.Fatalf("ReadExact(mid-retry cancel) = (%d, %v), want (3, context.Canceled)", n, err)
		}
	})

	t.Run("read_batch_exact_empty_and_single", func(t *testing.T) {
		st := &configurableReadStore{
			objects:      map[objectstore.ObjectKey][]byte{"k1": []byte("abcdefgh")},
			maxReadChunk: 3,
		}
		if res, err := objectstore.ReadBatchExact(ctx, st, nil); err != nil || res != nil {
			t.Fatalf("ReadBatchExact(nil) = (%+v, %v), want (nil, nil)", res, err)
		}
		if res, err := objectstore.ReadBatchExact(ctx, st, []objectstore.ReadRequest{}); err != nil || res != nil {
			t.Fatalf("ReadBatchExact(empty) = (%+v, %v), want (nil, nil)", res, err)
		}

		buf := make([]byte, 8)
		res, err := objectstore.ReadBatchExact(ctx, st, []objectstore.ReadRequest{{Key: "k1", Offset: 0, Dst: buf}})
		if err != nil || len(res) != 1 || res[0].Err != nil || res[0].N != 8 || string(buf) != "abcdefgh" {
			t.Fatalf("ReadBatchExact(single) = (%+v, %v, %q)", res, err, buf)
		}
		if st.readBatchCalls != 0 {
			t.Fatalf("ReadBatchExact(single) called ReadBatch %d times, want 0", st.readBatchCalls)
		}
	})

	t.Run("read_batch_exact_multi_retries_and_item_errors", func(t *testing.T) {
		st := &configurableReadStore{
			objects: map[objectstore.ObjectKey][]byte{
				"k1":    []byte("0123456789"),
				"exact": []byte("XYZ"),
				"short": []byte("ab"),
				"zero":  []byte("zzzz"),
			},
			maxReadChunk:        3,
			returnEOFAtExactEnd: true,
			zeroReadKeys:        map[objectstore.ObjectKey]bool{"zero": true},
		}
		b0 := make([]byte, 8)
		b1 := make([]byte, 3)
		b2 := make([]byte, 5)
		b3 := make([]byte, 4)
		b4 := make([]byte, 4)
		reqs := []objectstore.ReadRequest{
			{Key: "k1", Offset: 1, Dst: b0},
			{Key: "exact", Offset: 0, Dst: b1},
			{Key: "short", Offset: 0, Dst: b2},
			{Key: "zero", Offset: 0, Dst: b3},
			{Key: "missing", Offset: 0, Dst: b4},
		}
		res, err := objectstore.ReadBatchExact(ctx, st, reqs)
		if err != nil {
			t.Fatalf("ReadBatchExact() top-level error = %v", err)
		}
		if len(res) != len(reqs) {
			t.Fatalf("len(res) = %d, want %d", len(res), len(reqs))
		}
		if res[0].Err != nil || res[0].N != 8 || string(b0) != "12345678" {
			t.Fatalf("res[0] = (%+v, %q), want (8, nil, 12345678)", res[0], b0)
		}
		if res[1].Err != nil || res[1].N != 3 || string(b1) != "XYZ" {
			t.Fatalf("res[1] = (%+v, %q), want (3, nil, XYZ)", res[1], b1)
		}
		if res[2].N != 2 || !errors.Is(res[2].Err, objectstore.ErrIntegrityMismatch) || string(b2[:2]) != "ab" {
			t.Fatalf("res[2] = (%+v, %q), want (2, ErrIntegrityMismatch, ab)", res[2], b2[:2])
		}
		if res[3].N != 0 || !errors.Is(res[3].Err, objectstore.ErrIntegrityMismatch) {
			t.Fatalf("res[3] = %+v, want (0, ErrIntegrityMismatch)", res[3])
		}
		if res[4].N != 0 || !errors.Is(res[4].Err, objectstore.ErrNotFound) {
			t.Fatalf("res[4] = %+v, want (0, ErrNotFound)", res[4])
		}
	})

	t.Run("read_batch_exact_count_mismatch_and_top_level_errors", func(t *testing.T) {
		reqs := []objectstore.ReadRequest{
			{Key: "k1", Offset: 0, Dst: make([]byte, 4)},
			{Key: "k1", Offset: 4, Dst: make([]byte, 4)},
		}

		mismatchStore := &configurableReadStore{
			objects:              map[objectstore.ObjectKey][]byte{"k1": []byte("01234567")},
			truncateBatchResults: true,
		}
		if _, err := objectstore.ReadBatchExact(ctx, mismatchStore, reqs); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
			t.Fatalf("ReadBatchExact(count mismatch) error = %v, want ErrIntegrityMismatch", err)
		}

		errBoom := errors.New("batch boom")
		errStore := &configurableReadStore{
			objects:  map[objectstore.ObjectKey][]byte{"k1": []byte("01234567")},
			batchErr: errBoom,
		}
		if _, err := objectstore.ReadBatchExact(ctx, errStore, reqs); !errors.Is(err, errBoom) {
			t.Fatalf("ReadBatchExact(top-level err) error = %v, want %v", err, errBoom)
		}

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := objectstore.ReadBatchExact(canceledCtx, mismatchStore, reqs); !errors.Is(err, context.Canceled) {
			t.Fatalf("ReadBatchExact(canceled) error = %v, want context.Canceled", err)
		}
	})
}
