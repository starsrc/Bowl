package syncer

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

type captureUnlockDeadlineStore struct {
	ObjectStore
	failManifestGet   atomic.Bool
	captureUnlockPut  atomic.Bool
	unlockCalled      atomic.Bool
	unlockHasDeadline atomic.Bool
	unlockRemainingNs atomic.Int64
}

func (s *captureUnlockDeadlineStore) GetObject(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if s.failManifestGet.Load() && strings.HasSuffix(key, "/manifest.json") {
		return nil, ObjectMeta{}, errors.New("injected manifest get error")
	}
	return s.ObjectStore.GetObject(ctx, key)
}

func (s *captureUnlockDeadlineStore) PutObject(ctx context.Context, key string, body []byte, opts PutOptions) (ObjectMeta, error) {
	if s.captureUnlockPut.Load() && opts.IfMatch != "" && strings.HasSuffix(key, "/gc.lock") {
		s.unlockCalled.Store(true)
		if deadline, ok := ctx.Deadline(); ok {
			s.unlockHasDeadline.Store(true)
			s.unlockRemainingNs.Store(int64(time.Until(deadline)))
		}
		return ObjectMeta{}, context.DeadlineExceeded
	}
	return s.ObjectStore.PutObject(ctx, key, body, opts)
}

func TestRunGlobalGC_DeferredLockRelease_UsesBoundedTimeout(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	clk := newManualClock(start)
	mem := NewMemObjectStore(clk.Now)
	wrapped := &captureUnlockDeadlineStore{ObjectStore: mem}

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:     t.TempDir(),
		MaxPackSize: 4 << 20,
		Now:         clk.Now,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	s, err := New(Options{
		Node:    node,
		Store:   wrapped,
		NodeID:  "node-gc-timeout",
		MonoNow: clk.Now,
	})
	require.NoError(t, err)

	info, err := node.CreateDisk(ctx, "gc-timeout-disk", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	_, err = node.BindSync(ctx, diskID, true)
	require.NoError(t, err)

	wrapped.failManifestGet.Store(true)
	wrapped.captureUnlockPut.Store(true)

	_, gcErr := s.RunGlobalGC(ctx, diskID, GlobalGCOptions{})
	require.Error(t, gcErr)
	require.True(t, wrapped.unlockCalled.Load(), "deferred releaseGCLock must be invoked on error path")
	require.True(t, wrapped.unlockHasDeadline.Load(), "deferred releaseGCLock must pass a context with a finite deadline")
	remaining := time.Duration(wrapped.unlockRemainingNs.Load())
	require.Greater(t, remaining, time.Duration(0))
	require.LessOrEqual(t, remaining, 15*time.Second)
}
