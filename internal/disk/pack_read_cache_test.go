package disk

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func createTempPackFile(t *testing.T, dir string, id uuid.UUID, content []byte) string {
	t.Helper()
	path := filepath.Join(dir, id.String()+".pack")
	require.NoError(t, os.WriteFile(path, content, 0o600))
	return path
}

func assertPackReadCacheInvariant(t *testing.T, cache *packReadCache, maxCap int) {
	t.Helper()
	cache.mu.RLock()
	defer cache.mu.RUnlock()

	require.LessOrEqual(t, len(cache.files), maxCap)
	require.Len(t, cache.clock, len(cache.files))
	require.Len(t, cache.clockIdx, len(cache.files))
	for idx, packID := range cache.clock {
		require.Contains(t, cache.files, packID)
		require.Equal(t, idx, cache.clockIdx[packID])
	}
	if len(cache.clock) == 0 {
		require.Equal(t, 0, cache.clockHand)
	} else {
		require.GreaterOrEqual(t, cache.clockHand, 0)
		require.Less(t, cache.clockHand, len(cache.clock))
	}
}

func TestPackReadCache_SecondChanceEvictionAndRemove(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cache := newPackReadCache()
	t.Cleanup(cache.close)

	const total = 4
	ids := make([]uuid.UUID, total)
	paths := make(map[uuid.UUID]string, total)
	for i := range total {
		id, err := nextMonotonicUUIDv7()
		require.NoError(t, err)
		ids[i] = id
		paths[id] = createTempPackFile(t, dir, id, []byte{byte(i + 1)})
	}

	var opens atomic.Int32
	openFn := func(id uuid.UUID) (*os.File, error) {
		opens.Add(1)
		return os.Open(paths[id])
	}

	for i := range 3 {
		h, err := cache.acquire(ids[i], 3, true, nil, openFn)
		require.NoError(t, err)
		h.release()
	}
	require.Equal(t, int32(3), opens.Load())
	require.Equal(t, 3, cache.len())
	assertPackReadCacheInvariant(t, &cache, 3)

	h0, err := cache.acquire(ids[0], 3, true, nil, openFn)
	require.NoError(t, err)
	h0.release()
	require.Equal(t, int32(3), opens.Load())

	h3, err := cache.acquire(ids[3], 3, true, nil, openFn)
	require.NoError(t, err)
	h3.release()
	require.Equal(t, int32(4), opens.Load())
	require.Equal(t, 3, cache.len())

	cache.mu.RLock()
	require.Contains(t, cache.files, ids[0])
	require.NotContains(t, cache.files, ids[1])
	require.Contains(t, cache.files, ids[2])
	require.Contains(t, cache.files, ids[3])
	cache.mu.RUnlock()
	assertPackReadCacheInvariant(t, &cache, 3)

	cache.remove(ids[2])
	require.Equal(t, 2, cache.len())
	cache.mu.RLock()
	require.NotContains(t, cache.files, ids[2])
	require.NotContains(t, cache.clockIdx, ids[2])
	cache.mu.RUnlock()
	assertPackReadCacheInvariant(t, &cache, 3)

	cache.close()
	require.Equal(t, 0, cache.len())
	cache.mu.RLock()
	require.Empty(t, cache.files)
	require.Empty(t, cache.clock)
	require.Empty(t, cache.clockIdx)
	require.Equal(t, 0, cache.clockHand)
	cache.mu.RUnlock()
}

func TestPackReadCache_RejectClosed(t *testing.T) {
	t.Parallel()

	t.Run("fast_path_returns_ErrClosed", func(t *testing.T) {
		t.Parallel()
		cache := newPackReadCache()
		cache.close()

		id, err := nextMonotonicUUIDv7()
		require.NoError(t, err)

		called := false
		h, acqErr := cache.acquire(id, 4, true, nil, func(_ uuid.UUID) (*os.File, error) {
			called = true
			return nil, ErrNotFound
		})
		require.Nil(t, h)
		require.ErrorIs(t, acqErr, ErrClosed)
		require.False(t, called)
	})

	t.Run("concurrent_close_during_open_closes_file", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		cache := newPackReadCache()

		id, err := nextMonotonicUUIDv7()
		require.NoError(t, err)
		path := createTempPackFile(t, dir, id, []byte("hello"))

		var opened *os.File
		h, acqErr := cache.acquire(id, 4, true, nil, func(_ uuid.UUID) (*os.File, error) {
			f, openErr := os.Open(path)
			if openErr != nil {
				return nil, openErr
			}
			opened = f
			cache.close()
			return f, nil
		})
		require.Nil(t, h)
		require.ErrorIs(t, acqErr, ErrClosed)
		require.Equal(t, 0, cache.len())
		require.NotNil(t, opened)

		buf := make([]byte, 1)
		_, readErr := opened.ReadAt(buf, 0)
		require.ErrorIs(t, readErr, os.ErrClosed)
	})
}

func TestPackReadCache_AllowClosedReturnsOneShotHandle(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cache := newPackReadCache()
	cache.close()

	id, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	path := createTempPackFile(t, dir, id, []byte("oneshot"))

	h, acqErr := cache.acquire(id, 4, false, nil, func(_ uuid.UUID) (*os.File, error) {
		return os.Open(path)
	})
	require.NoError(t, acqErr)
	require.NotNil(t, h)
	require.Equal(t, int32(1), h.refs.Load())
	require.Equal(t, 0, cache.len())

	buf := make([]byte, 7)
	n, readErr := h.file.ReadAt(buf, 0)
	require.NoError(t, readErr)
	require.Equal(t, 7, n)
	require.Equal(t, []byte("oneshot"), buf)

	opened := h.file
	h.release()

	_, postCloseErr := opened.ReadAt(buf, 0)
	require.ErrorIs(t, postCloseErr, os.ErrClosed)
}

func TestPackReadCache_InsertRaceClosesRedundantFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cache := newPackReadCache()
	t.Cleanup(cache.close)

	id, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	path := createTempPackFile(t, dir, id, []byte("race"))

	var winner *packReadHandle
	var redundant *os.File

	got, acqErr := cache.acquire(id, 4, true, nil, func(_ uuid.UUID) (*os.File, error) {
		var winErr error
		winner, winErr = cache.acquire(id, 4, true, nil, func(_ uuid.UUID) (*os.File, error) {
			return os.Open(path)
		})
		if winErr != nil {
			return nil, winErr
		}
		f, openErr := os.Open(path)
		if openErr != nil {
			return nil, openErr
		}
		redundant = f
		return f, nil
	})
	require.NoError(t, acqErr)
	require.Same(t, winner, got)
	require.Equal(t, 1, cache.len())
	require.NotNil(t, redundant)

	buf := make([]byte, 1)
	_, readErr := redundant.ReadAt(buf, 0)
	require.ErrorIs(t, readErr, os.ErrClosed)

	got.release()
	winner.release()
}

func TestPackReadCache_LookupOverride(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cache := newPackReadCache()
	t.Cleanup(cache.close)

	id, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	path := createTempPackFile(t, dir, id, []byte("override"))

	overrideFile, err := os.Open(path)
	require.NoError(t, err)
	overrideHandle := &packReadHandle{file: overrideFile}
	overrideHandle.refs.Store(1)
	t.Cleanup(overrideHandle.release)

	t.Run("fast_path_override_skips_open", func(t *testing.T) {
		openCalled := false
		h, acqErr := cache.acquire(
			id,
			4,
			false,
			func(_ uuid.UUID) *packReadHandle {
				require.True(t, overrideHandle.acquire())
				return overrideHandle
			},
			func(_ uuid.UUID) (*os.File, error) {
				openCalled = true
				return os.Open(path)
			},
		)
		require.NoError(t, acqErr)
		require.Same(t, overrideHandle, h)
		require.False(t, openCalled)
		require.Equal(t, 0, cache.len())
		h.release()
	})

	t.Run("slow_path_override_closes_opened_file", func(t *testing.T) {
		var checks atomic.Int32
		var opened *os.File
		h, acqErr := cache.acquire(
			id,
			4,
			false,
			func(_ uuid.UUID) *packReadHandle {
				if checks.Add(1) == 1 {
					return nil
				}
				require.True(t, overrideHandle.acquire())
				return overrideHandle
			},
			func(_ uuid.UUID) (*os.File, error) {
				f, openErr := os.Open(path)
				if openErr != nil {
					return nil, openErr
				}
				opened = f
				return f, nil
			},
		)
		require.NoError(t, acqErr)
		require.Same(t, overrideHandle, h)
		require.Equal(t, 0, cache.len())
		require.NotNil(t, opened)

		buf := make([]byte, 1)
		_, readErr := opened.ReadAt(buf, 0)
		require.ErrorIs(t, readErr, os.ErrClosed)
		h.release()
	})
}
