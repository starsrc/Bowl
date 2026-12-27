package vhostblk

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

var (
	errTestReadOnly   = errors.New("vhostblk: backend is read-only")
	errTestOutOfRange = errors.New("vhostblk: offset out of range")
)

type discardRecord struct {
	off    int64
	length int64
}

type fakeBlockBackend struct {
	mu        sync.RWMutex
	data      []byte
	blockSize uint32
	readOnly  bool
	id        string
	reads     atomic.Int64
	writes    atomic.Int64
	flushes   atomic.Int64
	discards  []discardRecord
}

func newFakeBlockBackend(size int, blockSize uint32, readOnly bool, id string) *fakeBlockBackend {
	return &fakeBlockBackend{
		data:      make([]byte, size),
		blockSize: blockSize,
		readOnly:  readOnly,
		id:        id,
	}
}

func (b *fakeBlockBackend) ReadAt(p []byte, off int64) (int, error) {
	b.reads.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	if off < 0 || off+int64(len(p)) > int64(len(b.data)) {
		return 0, errTestOutOfRange
	}
	copy(p, b.data[off:off+int64(len(p))])
	return len(p), nil
}

func (b *fakeBlockBackend) WriteAt(p []byte, off int64) (int, error) {
	b.writes.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.readOnly {
		return 0, errTestReadOnly
	}
	if off < 0 || off+int64(len(p)) > int64(len(b.data)) {
		return 0, errTestOutOfRange
	}
	copy(b.data[off:off+int64(len(p))], p)
	return len(p), nil
}

func (b *fakeBlockBackend) Flush() error {
	b.flushes.Add(1)
	return nil
}

func (b *fakeBlockBackend) Discard(off, length int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.readOnly {
		return errTestReadOnly
	}
	if off < 0 || length < 0 || off+length > int64(len(b.data)) {
		return errTestOutOfRange
	}
	clear(b.data[off : off+length])
	b.discards = append(b.discards, discardRecord{off: off, length: length})
	return nil
}

func (b *fakeBlockBackend) Size() int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return int64(len(b.data))
}

func (b *fakeBlockBackend) BlockSize() uint32 {
	return b.blockSize
}

func (b *fakeBlockBackend) ReadOnly() bool {
	return b.readOnly
}

func (b *fakeBlockBackend) ID() string {
	return b.id
}

func (b *fakeBlockBackend) discardRecords() []discardRecord {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return append([]discardRecord(nil), b.discards...)
}

type spyBlockBackend struct {
	*fakeBlockBackend
	onRead  func(p []byte, off int64)
	onWrite func(p []byte, off int64)
	onFlush func()
}

func (b *spyBlockBackend) ReadAt(p []byte, off int64) (int, error) {
	if b.onRead != nil {
		b.onRead(p, off)
	}
	return b.fakeBlockBackend.ReadAt(p, off)
}

func (b *spyBlockBackend) WriteAt(p []byte, off int64) (int, error) {
	if b.onWrite != nil {
		b.onWrite(p, off)
	}
	return b.fakeBlockBackend.WriteAt(p, off)
}

func (b *spyBlockBackend) Flush() error {
	if b.onFlush != nil {
		b.onFlush()
	}
	return b.fakeBlockBackend.Flush()
}

func assertBytesEqual(t testing.TB, label string, got, want []byte) {
	t.Helper()
	if bytes.Equal(got, want) {
		return
	}
	if len(got) != len(want) {
		t.Errorf("%s: len = %d, want %d", label, len(got), len(want))
		return
	}
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("%s: first diff at byte %d: got 0x%02x, want 0x%02x", label, i, got[i], want[i])
			return
		}
	}
}
