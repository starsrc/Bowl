package env_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/objectstore"
)

func buildSimpleTestBundle(t *testing.T, objects *objectstore.Store, content []byte) (*ext4meta.Bundle, ext4meta.DataRun) {
	t.Helper()
	exts, err := objects.Put(t.Context(), bytes.NewReader(content))
	if err != nil {
		t.Fatalf("objects.Put() error = %v", err)
	}
	var fileExts []ext4meta.FileExtent
	var off int64
	for _, e := range exts {
		fileExts = append(fileExts, ext4meta.FileExtent{
			FileOffset:   off,
			Length:       e.Length,
			Key:          e.Key,
			ObjectOffset: e.Offset,
		})
		off += e.Length
	}
	now := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	inodes := []ext4meta.InputInode{
		{
			Ino: ext4meta.InputRootIno, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindDir,
			Mode: 0o755, Nlink: 2, Atime: now, Mtime: now, Ctime: now,
			Entries: []ext4meta.DirEntry{{Name: "data.bin", Ino: 2, Kind: ext4meta.KindRegular}},
		},
		{
			Ino: 2, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o644, Nlink: 1, Size: int64(len(content)), Atime: now, Mtime: now, Ctime: now,
			Extents: fileExts,
		},
	}
	bundle, err := ext4meta.Synthesize(inodes, 128<<20)
	if err != nil {
		t.Fatalf("ext4meta.Synthesize() error = %v", err)
	}
	if len(bundle.DataRuns) == 0 {
		t.Fatalf("expected non-empty DataRuns")
	}
	return bundle, bundle.DataRuns[0]
}

func TestReadOnlyImageReadsAndBoundaries(t *testing.T) {
	ctx := t.Context()
	objects, err := objectstore.New(ctx, objectstore.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}
	cache, err := env.NewImageCache(t.TempDir(), 4)
	if err != nil {
		t.Fatalf("NewImageCache() error = %v", err)
	}
	defer func() {
		if err := cache.Close(); err != nil {
			t.Errorf("cache.Close() error = %v", err)
		}
	}()

	payload := bytes.Repeat([]byte("0123456789abcdef"), 600)
	bundle, dr := buildSimpleTestBundle(t, objects, payload)

	img, err := cache.Acquire(ctx, "sha256:test-stack-1", func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, objects)
	if err != nil {
		t.Fatalf("Acquire() error = %v", err)
	}
	if img.Size() != bundle.DiskSizeBytes {
		t.Fatalf("Size() = %d, want %d", img.Size(), bundle.DiskSizeBytes)
	}
	if img.BlockSize() != ext4meta.BlockSize {
		t.Fatalf("BlockSize() = %d, want %d", img.BlockSize(), ext4meta.BlockSize)
	}

	sbBuf := make([]byte, ext4meta.SuperblockSize)
	n, err := img.ReadAt(sbBuf, ext4meta.SuperblockOffset)
	if err != nil || n != len(sbBuf) {
		t.Fatalf("ReadAt(superblock) = (%d, %v), want (%d, nil)", n, err, len(sbBuf))
	}
	sb, err := ext4meta.DecodeSuperblock(sbBuf)
	if err != nil {
		t.Fatalf("DecodeSuperblock() error = %v", err)
	}
	if sb.Magic != ext4meta.SuperMagic {
		t.Errorf("sb.Magic = 0x%x, want 0x%x", sb.Magic, ext4meta.SuperMagic)
	}

	dataStart := int64(dr.StartLBA) * int64(ext4meta.BlockSize)
	readLen := int(dr.BlockCount+1) * ext4meta.BlockSize
	buf := make([]byte, readLen)
	for i := range buf {
		buf[i] = 0xCC
	}
	n, err = img.ReadAt(buf, dataStart)
	if err != nil || n != readLen {
		t.Fatalf("ReadAt(data+hole) = (%d, %v), want (%d, nil)", n, err, readLen)
	}
	if !bytes.Equal(buf[:len(payload)], payload) {
		t.Errorf("data run bytes mismatch")
	}
	for i := len(payload); i < len(buf); i++ {
		if buf[i] != 0 {
			t.Fatalf("expected zero-fill hole at offset %d, got 0x%02x", i, buf[i])
		}
	}

	midOff := dataStart + 3000
	midBuf := make([]byte, 2500)
	n, err = img.ReadAt(midBuf, midOff)
	if err != nil || n != len(midBuf) {
		t.Fatalf("ReadAt(unaligned) = (%d, %v)", n, err)
	}
	if !bytes.Equal(midBuf, payload[3000:5500]) {
		t.Errorf("unaligned read mismatch")
	}

	if _, err := img.ReadAt(make([]byte, 4), -1); !errors.Is(err, env.ErrOutOfRange) {
		t.Errorf("ReadAt(-1) error = %v, want ErrOutOfRange", err)
	}
	if _, err := img.ReadAt(make([]byte, 4), img.Size()); !errors.Is(err, io.EOF) {
		t.Errorf("ReadAt(size) error = %v, want io.EOF", err)
	}
	tailBuf := make([]byte, 16)
	n, err = img.ReadAt(tailBuf, img.Size()-5)
	if n != 5 || !errors.Is(err, io.EOF) {
		t.Errorf("ReadAt(size-5) = (%d, %v), want (5, io.EOF)", n, err)
	}

	if err := img.Release(); err != nil {
		t.Fatalf("Release() error = %v", err)
	}
	if err := img.Release(); err != nil {
		t.Fatalf("second Release() error = %v", err)
	}
	if _, err := img.ReadAt(make([]byte, 4), 0); !errors.Is(err, env.ErrClosed) {
		t.Errorf("ReadAt after Release error = %v, want ErrClosed", err)
	}
}

func TestImageCacheCoalescingAndLRU(t *testing.T) {
	ctx := t.Context()
	objects, err := objectstore.New(ctx, objectstore.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}
	cache, err := env.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache() error = %v", err)
	}
	defer func() {
		_ = cache.Close()
	}()

	bundle, _ := buildSimpleTestBundle(t, objects, []byte("hello-cache"))

	var loadCalls atomic.Int32
	gate := make(chan struct{})
	loader := func(context.Context) (*ext4meta.Bundle, error) {
		loadCalls.Add(1)
		<-gate
		return bundle, nil
	}

	const workers = 6
	var wg sync.WaitGroup
	imgs := make([]*env.ReadOnlyImage, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			imgs[idx], errs[idx] = cache.Acquire(ctx, "sha256:shared", loader, objects)
		}(i)
	}
	time.Sleep(20 * time.Millisecond)
	close(gate)
	wg.Wait()

	for i, e := range errs {
		if e != nil {
			t.Fatalf("worker %d Acquire() error = %v", i, e)
		}
	}
	if got := loadCalls.Load(); got != 1 {
		t.Errorf("loader called %d times for concurrent Acquire, want 1", got)
	}
	for _, img := range imgs {
		if err := img.Release(); err != nil {
			t.Errorf("Release() error = %v", err)
		}
	}
	total, idle := cache.Stats()
	if total != 1 || idle != 1 {
		t.Errorf("Stats() = (%d, %d), want (1, 1)", total, idle)
	}

	for _, id := range []string{"sha256:s2", "sha256:s3"} {
		img, err := cache.Acquire(ctx, id, func(context.Context) (*ext4meta.Bundle, error) {
			return bundle, nil
		}, objects)
		if err != nil {
			t.Fatalf("Acquire(%s) error = %v", id, err)
		}
		if err := img.Release(); err != nil {
			t.Fatalf("Release(%s) error = %v", id, err)
		}
	}
	total, idle = cache.Stats()
	if total != 2 || idle != 2 {
		t.Errorf("after LRU eviction Stats() = (%d, %d), want (2, 2)", total, idle)
	}

	if err := cache.EvictIdle("sha256:s2"); err != nil {
		t.Fatalf("EvictIdle() error = %v", err)
	}
	total, idle = cache.Stats()
	if total != 1 || idle != 1 {
		t.Errorf("after EvictIdle Stats() = (%d, %d), want (1, 1)", total, idle)
	}
}
