package objectstore_test

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/starsrc/bowl/internal/objectstore"
)

func newTestStore(t *testing.T, maxObjectSize int64) *objectstore.Store {
	t.Helper()
	st, err := objectstore.New(objectstore.Options{
		DataDir:       t.TempDir(),
		MaxObjectSize: maxObjectSize,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestPutAndReadAt(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t, objectstore.MinObjectSize)
	payload := bytes.Repeat([]byte("bowl-data-"), int(objectstore.MinObjectSize)/10+100)

	extents, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if len(extents) < 2 {
		t.Fatalf("len(extents) = %d, want >= 2", len(extents))
	}

	var got []byte
	for _, ext := range extents {
		buf := make([]byte, ext.Length)
		n, err := st.ReadAt(ctx, ext.Key, buf, ext.Offset)
		if err != nil || n != len(buf) {
			t.Fatalf("ReadAt(%s) = (%d, %v), want (%d, nil)", ext.Key, n, err, len(buf))
		}
		got = append(got, buf...)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("round-trip payload mismatch")
	}
}

func TestReadExact(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t, 0)
	payload := []byte("0123456789abcdef")

	extents, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	dst := make([]byte, 6)
	n, err := objectstore.ReadExact(ctx, st, extents[0].Key, dst, 4)
	if err != nil || n != len(dst) || string(dst) != "456789" {
		t.Fatalf("ReadExact() = (%d, %q, %v), want (6, %q, nil)", n, dst, err, "456789")
	}
}

func TestDelete(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t, 0)

	extents, err := st.Put(ctx, bytes.NewReader([]byte("hello")))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if err := st.Delete(ctx, extents[0].Key); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if _, err := st.ReadAt(ctx, extents[0].Key, make([]byte, 5), 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("ReadAt() after Delete error = %v, want ErrNotFound", err)
	}
}

func TestStats(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t, 0)
	payload := []byte("metrics-payload")

	extents, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if _, err := st.ReadAt(ctx, extents[0].Key, make([]byte, len(payload)), 0); err != nil {
		t.Fatalf("ReadAt() error = %v", err)
	}
	if err := st.Delete(ctx, extents[0].Key); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}

	got := st.Stats()
	if got.PutOps != 1 || got.PutBytes != int64(len(payload)) || got.PutErrors != 0 ||
		got.ReadAtOps != 1 || got.ReadAtBytes != int64(len(payload)) || got.ReadAtErrors != 0 ||
		got.DeleteOps != 1 || got.DeleteErrors != 0 {
		t.Fatalf("Stats() = %+v, unexpected counts", got)
	}
}

func TestCleanupPutObjects(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t, 0)

	extents, err := st.Put(ctx, bytes.NewReader([]byte("cleanup-me")))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	objectstore.CleanupPutObjects(st, extents)
	if _, err := st.ReadAt(ctx, extents[0].Key, make([]byte, 1), 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("ReadAt() after CleanupPutObjects error = %v, want ErrNotFound", err)
	}
}

func TestSweepPendingDeletes(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t, 0)

	ext1, err := st.Put(ctx, bytes.NewReader([]byte("immediate")))
	if err != nil {
		t.Fatalf("Put(1) error = %v", err)
	}
	ext2, err := st.Put(ctx, bytes.NewReader([]byte("pending")))
	if err != nil {
		t.Fatalf("Put(2) error = %v", err)
	}

	var cleared []string
	objectstore.SweepPendingDeletes(ctx, st, []string{string(ext1[0].Key)}, objectstore.PendingSweepOptions{
		ListPending: func(context.Context, int) ([]string, error) {
			return []string{string(ext2[0].Key)}, nil
		},
		DeletePending: func(_ context.Context, keys []string) error {
			cleared = append(cleared, keys...)
			return nil
		},
	})

	if len(cleared) != 2 || cleared[0] != string(ext1[0].Key) || cleared[1] != string(ext2[0].Key) {
		t.Fatalf("cleared = %v, want [%s %s]", cleared, ext1[0].Key, ext2[0].Key)
	}
	for _, key := range []objectstore.ObjectKey{ext1[0].Key, ext2[0].Key} {
		if _, err := st.ReadAt(ctx, key, make([]byte, 1), 0); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("ReadAt(%s) after sweep error = %v, want ErrNotFound", key, err)
		}
	}
}

func TestFDCacheReuseAndEviction(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := objectstore.New(objectstore.Options{DataDir: dir, MaxOpenFDs: 2})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	payloads := [][]byte{[]byte("obj-1"), []byte("obj-2"), []byte("obj-3")}
	keys := make([]objectstore.ObjectKey, len(payloads))
	for i, p := range payloads {
		exts, err := st.Put(ctx, bytes.NewReader(p))
		if err != nil {
			t.Fatalf("Put(%d) error = %v", i, err)
		}
		keys[i] = exts[0].Key
	}

	buf := make([]byte, 5)
	for _, idx := range []int{0, 1, 0, 2} {
		if _, err := st.ReadAt(ctx, keys[idx], buf, 0); err != nil {
			t.Fatalf("ReadAt(%d) error = %v", idx, err)
		}
	}

	if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || filepath.Ext(path) != ".data" {
			return err
		}
		return os.Remove(path)
	}); err != nil {
		t.Fatalf("remove backing files: %v", err)
	}

	for _, idx := range []int{0, 2} {
		if n, err := st.ReadAt(ctx, keys[idx], buf, 0); err != nil || n != len(payloads[idx]) || !bytes.Equal(buf, payloads[idx]) {
			t.Fatalf("cached ReadAt(%d) = (%d, %q, %v), want (%d, %q, nil)", idx, n, buf, err, len(payloads[idx]), payloads[idx])
		}
	}
	if _, err := st.ReadAt(ctx, keys[1], buf, 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("evicted ReadAt(1) error = %v, want ErrNotFound", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if _, err := st.ReadAt(ctx, keys[0], buf, 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("ReadAt(0) after Close error = %v, want ErrNotFound", err)
	}
}

func TestDeleteWithActiveReader(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t, 0)
	payload := bytes.Repeat([]byte("concurrent-read-"), 4096)

	exts, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	key := exts[0].Key

	const readers = 4
	started := make(chan struct{}, readers)
	errCh := make(chan error, readers)
	var wg sync.WaitGroup
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, len(payload))
			notified := false
			for {
				n, err := st.ReadAt(ctx, key, buf, 0)
				if errors.Is(err, objectstore.ErrNotFound) {
					return
				}
				if err != nil {
					errCh <- err
					return
				}
				if n != len(payload) || !bytes.Equal(buf, payload) {
					errCh <- errors.New("payload mismatch")
					return
				}
				if !notified {
					started <- struct{}{}
					notified = true
				}
			}
		}()
	}

	for range readers {
		<-started
	}
	if err := st.Delete(ctx, key); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent ReadAt() error = %v", err)
	}
}
