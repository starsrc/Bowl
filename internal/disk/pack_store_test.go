package disk

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestPackStore_ConcurrentAppendReadAndRotation_NoEBADF(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	store, err := newPackStore(t.TempDir(), 8192, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	type writtenSlice struct {
		ref     ExtentVal
		payload []byte
	}

	var (
		mu      sync.RWMutex
		written []writtenSlice
	)

	const (
		writers         = 6
		blocksPerWriter = 20
		readers         = 6
		blockLen        = 4096
	)

	var (
		writerWG   sync.WaitGroup
		readerWG   sync.WaitGroup
		syncWG     sync.WaitGroup
		writeErrs  = make([]error, writers)
		readErrs   = make([]error, readers)
		syncErr    error
		writesDone atomic.Bool
	)

	for r := range readers {
		readerIdx := r
		readerWG.Go(func() {
			for iter := 0; !writesDone.Load() || iter < 20; iter++ {
				mu.RLock()
				n := len(written)
				var sample writtenSlice
				if n > 0 {
					sample = written[(iter*7+readerIdx)%n]
				}
				mu.RUnlock()
				if n == 0 {
					continue
				}
				got, readErr := store.ReadSlice(sample.ref.PackID, sample.ref.PackOff, sample.ref.Length)
				if readErr != nil {
					readErrs[readerIdx] = readErr
					return
				}
				if !bytes.Equal(got, sample.payload) {
					readErrs[readerIdx] = errors.New("payload mismatch during concurrent read")
					return
				}
			}
		})
	}

	syncWG.Go(func() {
		for !writesDone.Load() {
			if err := store.SyncActive(ctx); err != nil {
				syncErr = err
				return
			}
		}
	})

	for w := range writers {
		writerIdx := w
		workDeltaID, idErr := nextMonotonicUUIDv7()
		require.NoError(t, idErr)
		writerWG.Go(func() {
			for i := range blocksPerWriter {
				fill := byte((writerIdx*blocksPerWriter+i)%251 + 1)
				payload := bytes.Repeat([]byte{fill}, blockLen)
				vals, appErr := store.AppendWork(ctx, workDeltaID, [][]byte{payload})
				if appErr != nil {
					writeErrs[writerIdx] = appErr
					return
				}
				mu.Lock()
				written = append(written, writtenSlice{
					ref:     vals[0],
					payload: payload,
				})
				mu.Unlock()
			}
		})
	}

	writerWG.Wait()
	writesDone.Store(true)
	readerWG.Wait()
	syncWG.Wait()

	for _, wErr := range writeErrs {
		require.NoError(t, wErr)
	}
	for _, rErr := range readErrs {
		require.NoError(t, rErr)
	}
	require.NoError(t, syncErr)
	require.Len(t, written, writers*blocksPerWriter)
	require.Equal(t, uint64(writers*blocksPerWriter*blockLen), store.PhysicalBytes())

	for _, item := range written {
		got, readErr := store.ReadSlice(item.ref.PackID, item.ref.PackOff, item.ref.Length)
		require.NoError(t, readErr)
		require.Equal(t, item.payload, got)
	}
}

func TestPackStore_SyncActive_CoalescesConcurrentGenerations(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	store, err := newPackStore(t.TempDir(), 64<<10, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	workDeltaID, err := nextMonotonicUUIDv7()
	require.NoError(t, err)

	firstEntered := make(chan struct{})
	firstRelease := make(chan struct{})
	var syncCalls atomic.Int32

	store.syncFileHook = func(_ uuid.UUID) error {
		if syncCalls.Add(1) == 1 {
			close(firstEntered)
			<-firstRelease
		}
		return nil
	}

	_, err = store.AppendWork(ctx, workDeltaID, [][]byte{bytes.Repeat([]byte{0x11}, 4096)})
	require.NoError(t, err)

	var firstErr error
	var firstWG sync.WaitGroup
	firstWG.Go(func() {
		firstErr = store.SyncActive(ctx)
	})

	<-firstEntered

	_, err = store.AppendWork(ctx, workDeltaID, [][]byte{bytes.Repeat([]byte{0x22}, 4096)})
	require.NoError(t, err)

	_, err = store.AppendWork(ctx, workDeltaID, [][]byte{bytes.Repeat([]byte{0x33}, 4096)})
	require.NoError(t, err)

	const waiters = 8
	waitErrs := make([]error, waiters)
	var readyWG sync.WaitGroup
	var waitWG sync.WaitGroup
	readyWG.Add(waiters)

	for i := range waiters {
		idx := i
		waitWG.Go(func() {
			readyWG.Done()
			waitErrs[idx] = store.SyncActive(ctx)
		})
	}
	readyWG.Wait()

	close(firstRelease)
	firstWG.Wait()
	waitWG.Wait()

	require.NoError(t, firstErr)
	for _, wErr := range waitErrs {
		require.NoError(t, wErr)
	}
	require.Equal(t, int32(2), syncCalls.Load())
	require.False(t, store.hasDirty())
}

func TestPackStore_SyncActive_ErrorPreservesDirtyStateAndRetries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	store, err := newPackStore(t.TempDir(), 4096, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	workDeltaID, err := nextMonotonicUUIDv7()
	require.NoError(t, err)

	vals1, err := store.AppendWork(ctx, workDeltaID, [][]byte{bytes.Repeat([]byte{0xaa}, 4096)})
	require.NoError(t, err)

	vals2, err := store.AppendWork(ctx, workDeltaID, [][]byte{bytes.Repeat([]byte{0xbb}, 4096)})
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, vals1[0].PackID)
	require.Positive(t, compareUUID(vals2[0].PackID, vals1[0].PackID))
	require.True(t, store.hasDirty())

	fileErr := errors.New("injected file sync error")
	store.syncFileHook = func(packID uuid.UUID) error {
		if packID == vals2[0].PackID {
			return fileErr
		}
		return nil
	}

	require.ErrorIs(t, store.SyncActive(ctx), fileErr)
	require.True(t, store.hasDirty())

	dirErr := errors.New("injected dir sync error")
	store.syncFileHook = nil
	store.syncDirHook = func(_ string) error {
		return dirErr
	}

	require.ErrorIs(t, store.SyncActive(ctx), dirErr)
	require.True(t, store.hasDirty())

	var retryFileCalls atomic.Int32
	var retryDirCalls atomic.Int32
	store.syncFileHook = func(_ uuid.UUID) error {
		retryFileCalls.Add(1)
		return nil
	}
	store.syncDirHook = func(_ string) error {
		retryDirCalls.Add(1)
		return nil
	}

	require.NoError(t, store.SyncActive(ctx))
	require.False(t, store.hasDirty())
	require.Equal(t, int32(2), retryFileCalls.Load())
	require.Equal(t, int32(1), retryDirCalls.Load())

	require.NoError(t, store.SyncActive(ctx))
	require.Equal(t, int32(2), retryFileCalls.Load())
	require.Equal(t, int32(1), retryDirCalls.Load())
}

func TestPackStore_PromoteAndDeletePacks_DualTierSeparation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	store, err := newPackStore(t.TempDir(), 4096, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	payload1 := bytes.Repeat([]byte{0x41}, 4096)
	payload2 := bytes.Repeat([]byte{0x42}, 4096)

	w1, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	w2, err := nextMonotonicUUIDv7()
	require.NoError(t, err)

	vals1, err := store.AppendWork(ctx, w1, [][]byte{payload1})
	require.NoError(t, err)
	vals2, err := store.AppendWork(ctx, w2, [][]byte{payload2})
	require.NoError(t, err)
	p1, p2 := vals1[0], vals2[0]

	_, statErr := os.Stat(store.workPackPath(w1, p1.PackID))
	require.NoError(t, statErr)
	_, statErr = os.Stat(store.workPackPath(w2, p2.PackID))
	require.NoError(t, statErr)

	require.NoError(t, store.PromoteWorkPackToCommit(ctx, p1.PackID))
	_, statErr = os.Stat(store.workPackPath(w1, p1.PackID))
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Stat(packFilePath(store.commitDir, p1.PackID))
	require.NoError(t, statErr)

	got1, err := store.ReadSlice(p1.PackID, p1.PackOff, p1.Length)
	require.NoError(t, err)
	require.Equal(t, payload1, got1)

	got2, err := store.ReadSlice(p2.PackID, p2.PackOff, p2.Length)
	require.NoError(t, err)
	require.Equal(t, payload2, got2)

	reclaimed, err := store.DeletePacks([]uuid.UUID{p2.PackID}, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(4096), reclaimed)
	require.Equal(t, uint64(4096), store.PhysicalBytes())

	_, statErr = os.Stat(store.workPackPath(w2, p2.PackID))
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestPackStore_Close_FlushesDirtyPacksAndRejectsSubsequentOps(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("clean close", func(t *testing.T) {
		t.Parallel()
		store, err := newPackStore(t.TempDir(), 4096, nil)
		require.NoError(t, err)

		w1, err := nextMonotonicUUIDv7()
		require.NoError(t, err)

		v1, err := store.AppendWork(ctx, w1, [][]byte{bytes.Repeat([]byte{0x01}, 4096)})
		require.NoError(t, err)

		v2, err := store.AppendWork(ctx, w1, [][]byte{bytes.Repeat([]byte{0x02}, 4096)})
		require.NoError(t, err)

		var syncedPacks []uuid.UUID
		var syncedDir bool
		store.syncFileHook = func(packID uuid.UUID) error {
			syncedPacks = append(syncedPacks, packID)
			return nil
		}
		store.syncDirHook = func(_ string) error {
			syncedDir = true
			return nil
		}

		require.NoError(t, store.Close())
		require.Equal(t, []uuid.UUID{v1[0].PackID, v2[0].PackID}, syncedPacks)
		require.True(t, syncedDir)
		require.False(t, store.hasDirty())
		require.NoError(t, store.Close())
		require.NoError(t, store.SyncActive(ctx))

		_, err = store.AppendWork(ctx, w1, [][]byte{bytes.Repeat([]byte{0x03}, 4096)})
		require.ErrorIs(t, err, ErrClosed)
		require.ErrorIs(t, store.PromoteWorkPackToCommit(ctx, v1[0].PackID), ErrClosed)
	})

	t.Run("close flush error propagates to SyncActive", func(t *testing.T) {
		t.Parallel()
		store, err := newPackStore(t.TempDir(), 4096, nil)
		require.NoError(t, err)

		w1, err := nextMonotonicUUIDv7()
		require.NoError(t, err)

		_, err = store.AppendWork(ctx, w1, [][]byte{bytes.Repeat([]byte{0x09}, 4096)})
		require.NoError(t, err)

		closeSyncErr := errors.New("injected close flush error")
		store.syncFileHook = func(_ uuid.UUID) error {
			return closeSyncErr
		}

		require.ErrorIs(t, store.Close(), closeSyncErr)
		require.True(t, store.hasDirty())
		require.ErrorIs(t, store.SyncActive(ctx), closeSyncErr)
	})
}

func assertReadClockCacheInvariant(t *testing.T, store *PackStore, maxCap int) {
	t.Helper()
	store.readCache.mu.RLock()
	defer store.readCache.mu.RUnlock()

	require.LessOrEqual(t, len(store.readCache.files), maxCap)
	require.Len(t, store.readCache.clock, len(store.readCache.files))
	require.Len(t, store.readCache.clockIdx, len(store.readCache.files))
	for idx, packID := range store.readCache.clock {
		require.Contains(t, store.readCache.files, packID)
		require.Equal(t, idx, store.readCache.clockIdx[packID])
	}
	if len(store.readCache.clock) == 0 {
		require.Equal(t, 0, store.readCache.clockHand)
	} else {
		require.GreaterOrEqual(t, store.readCache.clockHand, 0)
		require.Less(t, store.readCache.clockHand, len(store.readCache.clock))
	}
}

func TestPackStore_ReadFilesClockCache_CapsOpenFDsAndPreservesSecondChance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	store, err := newPackStore(t.TempDir(), 4096, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	require.Equal(t, 64, store.openReadPackLimit())
	store.maxOpenReadPacks = 3
	require.Equal(t, 3, store.openReadPackLimit())

	w1, err := nextMonotonicUUIDv7()
	require.NoError(t, err)

	const totalPacks = 7
	refs := make([]ExtentVal, totalPacks)
	payloads := make([][]byte, totalPacks)
	for i := range totalPacks {
		payloads[i] = bytes.Repeat([]byte{byte(0x10 + i + 1)}, 4096)
		appended, appErr := store.AppendWork(ctx, w1, [][]byte{payloads[i]})
		require.NoError(t, appErr)
		refs[i] = appended[0]
		if i > 0 {
			require.Positive(t, compareUUID(refs[i].PackID, refs[i-1].PackID))
		}
	}

	readAndCheck := func(packIdx int) {
		t.Helper()
		got, readErr := store.ReadSlice(refs[packIdx].PackID, refs[packIdx].PackOff, refs[packIdx].Length)
		require.NoError(t, readErr)
		require.Equal(t, payloads[packIdx], got)
	}

	readAndCheck(6)
	store.readCache.mu.RLock()
	require.Empty(t, store.readCache.files)
	store.readCache.mu.RUnlock()
	assertReadClockCacheInvariant(t, store, 3)

	readAndCheck(0)
	readAndCheck(1)
	readAndCheck(2)

	store.readCache.mu.RLock()
	require.Len(t, store.readCache.files, 3)
	require.Len(t, store.readCache.clock, 3)
	require.Len(t, store.readCache.clockIdx, 3)
	require.Contains(t, store.readCache.files, refs[0].PackID)
	require.Contains(t, store.readCache.files, refs[1].PackID)
	require.Contains(t, store.readCache.files, refs[2].PackID)
	store.readCache.mu.RUnlock()
	assertReadClockCacheInvariant(t, store, 3)

	readAndCheck(0)
	readAndCheck(3)

	store.readCache.mu.RLock()
	require.Len(t, store.readCache.files, 3)
	require.Contains(t, store.readCache.files, refs[0].PackID)
	require.NotContains(t, store.readCache.files, refs[1].PackID)
	require.Contains(t, store.readCache.files, refs[3].PackID)
	store.readCache.mu.RUnlock()
	assertReadClockCacheInvariant(t, store, 3)

	readAndCheck(4)
	assertReadClockCacheInvariant(t, store, 3)

	readAndCheck(5)
	assertReadClockCacheInvariant(t, store, 3)

	store.readCache.mu.RLock()
	require.NotContains(t, store.readCache.files, refs[1].PackID)
	store.readCache.mu.RUnlock()

	readAndCheck(1)
	store.readCache.mu.RLock()
	require.Contains(t, store.readCache.files, refs[1].PackID)
	store.readCache.mu.RUnlock()
	assertReadClockCacheInvariant(t, store, 3)

	_, delErr := store.DeletePacks([]uuid.UUID{refs[1].PackID}, nil)
	require.NoError(t, delErr)

	store.readCache.mu.RLock()
	require.Len(t, store.readCache.files, 2)
	require.Len(t, store.readCache.clock, 2)
	require.Len(t, store.readCache.clockIdx, 2)
	require.NotContains(t, store.readCache.files, refs[1].PackID)
	require.NotContains(t, store.readCache.clockIdx, refs[1].PackID)
	store.readCache.mu.RUnlock()
	assertReadClockCacheInvariant(t, store, 3)

	require.NoError(t, store.Close())
	store.readCache.mu.RLock()
	require.Empty(t, store.readCache.files)
	require.Empty(t, store.readCache.clock)
	require.Empty(t, store.readCache.clockIdx)
	require.Equal(t, 0, store.readCache.clockHand)
	store.readCache.mu.RUnlock()
}

func TestPackStore_ReadFilesClockCache_ConcurrentEvictionAndReadsNoEBADF(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	store, err := newPackStore(t.TempDir(), 4096, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	store.maxOpenReadPacks = 2

	const (
		sealedPacks    = 12
		totalPacks     = sealedPacks + 1
		readers        = 8
		readsPerReader = 300
	)

	w1, err := nextMonotonicUUIDv7()
	require.NoError(t, err)

	refs := make([]ExtentVal, totalPacks)
	payloads := make([][]byte, totalPacks)
	for i := range totalPacks {
		payloads[i] = bytes.Repeat([]byte{byte(i + 1)}, 4096)
		appended, appErr := store.AppendWork(ctx, w1, [][]byte{payloads[i]})
		require.NoError(t, appErr)
		refs[i] = appended[0]
	}

	var (
		wg       sync.WaitGroup
		readErrs = make([]error, readers)
	)

	for r := range readers {
		readerIdx := r
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(readerIdx+1), 0x51a7))
			for range readsPerReader {
				idx := rng.IntN(sealedPacks)
				got, readErr := store.ReadSlice(refs[idx].PackID, refs[idx].PackOff, refs[idx].Length)
				if readErr != nil {
					readErrs[readerIdx] = readErr
					return
				}
				if !bytes.Equal(got, payloads[idx]) {
					readErrs[readerIdx] = errors.New("payload mismatch during concurrent clock eviction")
					return
				}
			}
		})
	}

	wg.Wait()

	for _, rErr := range readErrs {
		require.NoError(t, rErr)
	}
	assertReadClockCacheInvariant(t, store, 2)
}
