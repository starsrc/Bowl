package ext4blk_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func synthesizeSingleFileBundle(tag byte) (*ext4meta.Bundle, error) {
	now := time.Unix(1700000000, 0).UTC()
	inodes := []fstree.ExportedInode{
		{
			Attr: fstree.Attr{
				Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
			Entries:   []fstree.DirEntry{{Name: fmt.Sprintf("f-%d", tag), Ino: 2, Kind: fstree.KindRegular}},
		},
		{
			Attr: fstree.Attr{
				Ino: 2, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 0,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
		},
	}
	return ext4meta.SynthesizeBundle(inodes, testDiskSizeBytes)
}

func TestImageCacheSingleflightAndLRU(t *testing.T) {
	ctx := t.Context()
	cacheDir := filepath.Join(t.TempDir(), "imgcache")
	ic, err := ext4blk.NewImageCache(cacheDir, 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	var (
		loadCalls     atomic.Int32
		startedOnce   sync.Once
		loaderStarted = make(chan struct{})
		gate          = make(chan struct{})
	)
	id1 := nextTestTreeID("cache-sf")
	loader := func(context.Context) (*ext4meta.Bundle, error) {
		loadCalls.Add(1)
		startedOnce.Do(func() { close(loaderStarted) })
		<-gate
		return synthesizeSingleFileBundle(1)
	}

	const workers = 8
	var wg sync.WaitGroup
	imgs := make([]*ext4blk.SharedImage, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Go(func() {
			imgs[i], errs[i] = ic.Acquire(ctx, id1, loader, nil)
		})
	}
	<-loaderStarted
	close(gate)
	wg.Wait()

	if got := loadCalls.Load(); got != 1 {
		t.Errorf("singleflight load calls = %d, want 1", got)
	}
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d Acquire: %v", i, errs[i])
		}
		if got := imgs[i].Size(); got != testDiskSizeBytes {
			t.Errorf("imgs[%d].Size() = %d, want %d", i, got, testDiskSizeBytes)
		}
		sbBuf := make([]byte, ext4meta.SuperblockSize)
		if _, err := imgs[i].ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
			t.Fatalf("imgs[%d].ReadAt superblock: %v", i, err)
		}
		sb, err := ext4meta.DecodeSuperblock(sbBuf)
		if err != nil {
			t.Fatalf("DecodeSuperblock[%d]: %v", i, err)
		}
		if sb.Magic != ext4meta.SuperMagic {
			t.Errorf("sb.Magic = 0x%04x, want 0x%04x", sb.Magic, ext4meta.SuperMagic)
		}
		if err := imgs[i].Release(); err != nil {
			t.Errorf("imgs[%d].Release: %v", i, err)
		}
		if err := imgs[i].Release(); err != nil {
			t.Errorf("imgs[%d] idempotent Release: %v", i, err)
		}
	}

	id2 := nextTestTreeID("cache-lru")
	id3 := nextTestTreeID("cache-lru")
	img2, err := ic.Acquire(ctx, id2, func(context.Context) (*ext4meta.Bundle, error) {
		return synthesizeSingleFileBundle(2)
	}, nil)
	if err != nil {
		t.Fatalf("Acquire id2: %v", err)
	}
	if err := img2.Release(); err != nil {
		t.Fatalf("Release id2: %v", err)
	}

	img3, err := ic.Acquire(ctx, id3, func(context.Context) (*ext4meta.Bundle, error) {
		return synthesizeSingleFileBundle(3)
	}, nil)
	if err != nil {
		t.Fatalf("Acquire id3: %v", err)
	}
	if err := img3.Release(); err != nil {
		t.Fatalf("Release id3: %v", err)
	}

	total, idle := ic.Stats()
	if total != 2 || idle != 2 {
		t.Errorf("ic.Stats() = (total=%d, idle=%d), want (2, 2)", total, idle)
	}

	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		t.Fatalf("os.ReadDir(%q): %v", cacheDir, err)
	}
	if len(entries) != 2 {
		t.Errorf("len(cacheDir entries) = %d, want 2", len(entries))
	}

	if err := ic.Close(); err != nil {
		t.Fatalf("ic.Close: %v", err)
	}
	entries, err = os.ReadDir(cacheDir)
	if err != nil {
		t.Fatalf("os.ReadDir after close: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("len(cacheDir entries) after Close = %d, want 0", len(entries))
	}
}

func TestImageCacheSingleflightPanicDoesNotDeadlock(t *testing.T) {
	ctx := t.Context()
	ic, err := ext4blk.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	id := nextTestTreeID("cache-panic")
	started := make(chan struct{})
	releasePanic := make(chan struct{})

	var wg sync.WaitGroup
	var panicked atomic.Bool
	wg.Go(func() {
		defer func() {
			if recover() != nil {
				panicked.Store(true)
			}
		}()
		_, _ = ic.Acquire(ctx, id, func(context.Context) (*ext4meta.Bundle, error) {
			close(started)
			<-releasePanic
			panic("boom loader panic")
		}, nil)
	})

	<-started
	waiterDone := make(chan error, 1)
	wg.Go(func() {
		_, err := ic.Acquire(ctx, id, func(context.Context) (*ext4meta.Bundle, error) {
			return synthesizeSingleFileBundle(1)
		}, nil)
		waiterDone <- err
	})

	close(releasePanic)
	wg.Wait()

	if !panicked.Load() {
		t.Errorf("leader panicked = false, want true")
	}
	if err := <-waiterDone; !errors.Is(err, ext4blk.ErrInvalidFormat) {
		t.Errorf("waiter Acquire after panic err = %v, want %v", err, ext4blk.ErrInvalidFormat)
	}

	img, err := ic.Acquire(ctx, id, func(context.Context) (*ext4meta.Bundle, error) {
		return synthesizeSingleFileBundle(1)
	}, nil)
	if err != nil {
		t.Fatalf("Acquire after panic recovery: %v", err)
	}
	if err := img.Release(); err != nil {
		t.Errorf("Release: %v", err)
	}
}

func TestSharedImageOnDemandHoleZeroing(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	key1 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000011")
	key2 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000012")
	objs := map[objectstore.ObjectKey][]byte{
		key1: bytes.Repeat([]byte("ABCD"), 2048),
		key2: []byte("0123456789abcdefghij"),
	}

	inodes := []fstree.ExportedInode{
		{
			Attr: fstree.Attr{
				Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
			Entries: []fstree.DirEntry{
				{Name: "full.bin", Ino: 2, Kind: fstree.KindRegular},
				{Name: "gapped.bin", Ino: 3, Kind: fstree.KindRegular},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 2, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 8192,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
			Extents: []fstree.FileExtent{
				{FileOffset: 0, Length: 8192, Key: key1, ObjectOffset: 0},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 3, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 3000,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
			Extents: []fstree.FileExtent{
				{FileOffset: 100, Length: 5, Key: key2, ObjectOffset: 0},
				{FileOffset: 2000, Length: 10, Key: key2, ObjectOffset: 10},
			},
		},
	}

	bundle, err := ext4meta.SynthesizeBundle(inodes, testDiskSizeBytes)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	ic, err := ext4blk.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img, err := ic.Acquire(t.Context(), nextTestTreeID("hole-zero"), func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, mapExtentReader{objs: objs})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })

	findLBA := func(t *testing.T, key objectstore.ObjectKey) uint64 {
		t.Helper()
		for _, dr := range bundle.DataRuns {
			if dr.Extent.Key == key {
				return dr.StartLBA
			}
		}
		t.Fatalf("DataRun for key %s not found", key)
		return 0
	}

	t.Run("unallocated-hole", func(t *testing.T) {
		got := bytes.Repeat([]byte{0xFF}, 16384)
		if _, err := img.ReadAt(got, 64<<20); err != nil {
			t.Fatalf("ReadAt hole: %v", err)
		}
		assertBytesEqual(t, "unallocated hole", got, make([]byte, len(got)))
	})

	t.Run("gapped-subblock", func(t *testing.T) {
		gappedLBA := findLBA(t, key2)
		got := bytes.Repeat([]byte{0xFF}, 4096)
		if _, err := img.ReadAt(got, int64(gappedLBA)*4096); err != nil {
			t.Fatalf("ReadAt gapped block: %v", err)
		}
		want := make([]byte, 4096)
		copy(want[100:105], "01234")
		copy(want[2000:2010], "abcdefghij")
		assertBytesEqual(t, "gapped subblock", got, want)
	})

	t.Run("full-extent", func(t *testing.T) {
		fullLBA := findLBA(t, key1)
		got := bytes.Repeat([]byte{0xFF}, 8192)
		if _, err := img.ReadAt(got, int64(fullLBA)*4096); err != nil {
			t.Fatalf("ReadAt full.bin: %v", err)
		}
		assertBytesEqual(t, "full.bin", got, objs[key1])
	})
}

func TestSharedImageLoadBaseManifest(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(1700000000, 0).UTC()
	key1 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000099")
	payload := bytes.Repeat([]byte("manifest-spill-"), 512)

	inodes := []fstree.ExportedInode{
		{
			Attr: fstree.Attr{
				Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
			Entries: []fstree.DirEntry{
				{Name: "data.bin", Ino: 2, Kind: fstree.KindRegular},
				{Name: "link.txt", Ino: 3, Kind: fstree.KindSymlink},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 2, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: int64(len(payload)),
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
			Xattrs:    map[string][]byte{"user.role": []byte("test")},
			Extents: []fstree.FileExtent{
				{FileOffset: 0, Length: int64(len(payload)), Key: key1, ObjectOffset: 0},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 3, Kind: fstree.KindSymlink, Mode: 0o777, Nlink: 1, Size: int64(len("data.bin")),
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno:     fstree.RootIno,
			SymlinkTarget: "data.bin",
		},
	}

	bundle, err := ext4meta.SynthesizeBundle(inodes, testDiskSizeBytes)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}

	cacheDir := filepath.Join(t.TempDir(), "imgcache")
	ic, err := ext4blk.NewImageCache(cacheDir, 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img, err := ic.Acquire(ctx, nextTestTreeID("manifest-load"), func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, mapExtentReader{objs: map[objectstore.ObjectKey][]byte{key1: payload}})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })

	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		t.Fatalf("os.ReadDir: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("len(cacheDir entries) = %d, want 1", len(entries))
	}

	sbBefore := make([]byte, ext4meta.SuperblockSize)
	if _, err := img.ReadAt(sbBefore, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("ReadAt superblock before: %v", err)
	}

	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range 4 {
		wg.Go(func() {
			m, err := img.LoadBaseManifest()
			if err != nil {
				errs[i] = err
				return
			}
			if !reflect.DeepEqual(m, &bundle.BaseManifest) {
				errs[i] = fmt.Errorf("manifest entries = %d, want %d", len(m.Entries), len(bundle.BaseManifest.Entries))
			}
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("concurrent LoadBaseManifest[%d]: %v", i, err)
		}
	}

	sbAfter := make([]byte, ext4meta.SuperblockSize)
	if _, err := img.ReadAt(sbAfter, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("ReadAt superblock after: %v", err)
	}
	assertBytesEqual(t, "superblock after LoadBaseManifest", sbAfter, sbBefore)

	if err := img.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if _, err := img.LoadBaseManifest(); !errors.Is(err, ext4blk.ErrClosed) {
		t.Errorf("LoadBaseManifest after Release = %v, want %v", err, ext4blk.ErrClosed)
	}

	if err := ic.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	entries, err = os.ReadDir(cacheDir)
	if err != nil {
		t.Fatalf("os.ReadDir after Close: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("len(cacheDir entries) after Close = %d, want 0", len(entries))
	}
}

func TestSharedImageConcurrentReadAndRelease(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 0)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	bundle, err := synthesizeSingleFileBundle(1)
	if err != nil {
		t.Fatalf("synthesizeSingleFileBundle: %v", err)
	}
	img, err := ic.Acquire(t.Context(), nextTestTreeID("concurrent-release"), func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 4 {
		wg.Go(func() {
			buf := make([]byte, ext4meta.SuperblockSize)
			for range 50 {
				if _, err := img.ReadAt(buf, ext4meta.SuperblockOffset); err != nil && !errors.Is(err, ext4blk.ErrClosed) {
					errs <- fmt.Errorf("ReadAt: %w", err)
					return
				}
			}
		})
		wg.Go(func() {
			for range 20 {
				if _, err := img.LoadBaseManifest(); err != nil && !errors.Is(err, ext4blk.ErrClosed) {
					errs <- fmt.Errorf("LoadBaseManifest: %w", err)
					return
				}
			}
		})
	}
	wg.Go(func() {
		if err := img.Release(); err != nil {
			errs <- fmt.Errorf("Release: %w", err)
		}
	})
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent access error: %v", err)
	}
}
