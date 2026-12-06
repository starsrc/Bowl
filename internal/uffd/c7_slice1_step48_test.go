package uffd

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestC7Step48_Pager_ReleasesGlobalBudgetImmediatelyOnPrefetchCompleteBeforeCloseForForkMany(t *testing.T) {
	const baseAddr uint64 = 0x80000000
	baseBytes := make([]byte, 8*4096)
	for i := range 8 {
		copy(baseBytes[i*4096:i*4096+4], "FORK")
	}

	chain, err := NewLayerChain(NewFullMemoryLayer(baseBytes))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, chain.Close()) })

	table, err := NewRegionTable([]MemoryRegion{{
		BaseHostVirtAddr: baseAddr,
		Size:             8 * 4096,
		Offset:           0,
		PageSizeKiB:      4,
	}})
	require.NoError(t, err)

	global := NewGlobalBudget(4 * 4096)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pagers := make([]*Pager, 0, 16)
	backends := make([]*fakeBackend, 0, 16)
	t.Cleanup(func() {
		for _, p := range pagers {
			require.NoError(t, p.Close())
		}
	})

	for range 16 {
		backend := newFakeBackend()
		callbackDone := make(chan Stats, 1)
		var callbackCalls atomic.Int64

		pager, newErr := NewPager(Config{
			Listener:          newFakeListener(backend, table),
			PeerPolicy:        PeerPolicy{UID: 100001, GID: 100001},
			Layers:            chain,
			REAPOffsets:       []uint64{0, 4096, 8192, 12288},
			PerVMREAPMaxBytes: 4 * 4096,
			GlobalBudget:      global,
			OnPrefetchComplete: func(st Stats) {
				callbackCalls.Add(1)
				callbackDone <- st
			},
		})
		require.NoError(t, newErr)
		require.NoError(t, pager.Start(ctx))
		pagers = append(pagers, pager)
		backends = append(backends, backend)

		select {
		case st := <-callbackDone:
			require.Equal(t, uint64(4), st.PrefetchPages)
			require.True(t, st.PrefetchLeaseReleased)
		case <-time.After(2 * time.Second):
			require.Fail(t, "timed out waiting for OnPrefetchComplete callback")
		}

		require.Equal(t, int64(1), callbackCalls.Load())
		require.Equal(t, uint64(0), global.Used())
		require.Equal(t, uint64(4*4096), global.Available())
		require.True(t, pager.Stats().PrefetchLeaseReleased)
	}

	for i, backend := range backends {
		backend.pushFault(baseAddr + 4*4096)
		p := pagers[i]
		waitForCondition(t, 2*time.Second, func() bool {
			return p.Stats().DemandFaults == 1
		}, "live VM must still serve demand faults after REAP lease release")
	}

	for _, p := range pagers {
		require.NoError(t, p.Close())
		require.NoError(t, p.Close())
	}
	require.Equal(t, uint64(0), global.Used())
}

func TestC7Step48_REAPRecorder_SeedOffsets_DeduplicatesPreservesOrderRespectsCapAndInheritsAcrossGenerations(t *testing.T) {
	rec, err := NewREAPRecorder(4096, 4*4096)
	require.NoError(t, err)

	added := rec.SeedOffsets([]uint64{8192, 123, 4096, 8192, 0})
	require.Equal(t, 3, added)
	require.Equal(t, 3, rec.SeededCount())
	require.Equal(t, []uint64{8192, 4096, 0}, rec.Offsets())

	require.False(t, rec.Record(4096))
	require.True(t, rec.Record(16384))
	require.False(t, rec.Record(20480))
	require.Equal(t, []uint64{8192, 4096, 0, 16384}, rec.Offsets())

	gen0Path := filepath.Join(t.TempDir(), "gen0.reap")
	gen0Rec, err := NewREAPRecorder(4096, 8*4096)
	require.NoError(t, err)
	require.True(t, gen0Rec.Record(8192))
	require.True(t, gen0Rec.Record(0))
	require.NoError(t, gen0Rec.SaveFile(gen0Path))

	baseBytes := make([]byte, 4*4096)
	copy(baseBytes[0:4], "P000")
	copy(baseBytes[4096:4100], "P001")
	copy(baseBytes[8192:8196], "P002")
	copy(baseBytes[12288:12292], "P003")

	chain, err := NewLayerChain(NewFullMemoryLayer(baseBytes))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, chain.Close()) })

	table, err := NewRegionTable([]MemoryRegion{{
		BaseHostVirtAddr: 0x50000000,
		Size:             4 * 4096,
		Offset:           0,
		PageSizeKiB:      4,
	}})
	require.NoError(t, err)

	gen1Rec, err := NewREAPRecorder(4096, 8*4096)
	require.NoError(t, err)
	backend1 := newFakeBackend()
	pager1, err := NewPager(Config{
		Listener:           newFakeListener(backend1, table),
		PeerPolicy:         PeerPolicy{UID: 100001, GID: 100001},
		Layers:             chain,
		REAPPath:           gen0Path,
		REAPRecorder:       gen1Rec,
		InheritREAPOffsets: true,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), pager1.Stats().SeededREAPOffsets)
	require.Equal(t, []uint64{8192, 0}, gen1Rec.Offsets())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, pager1.Start(ctx))
	t.Cleanup(func() { require.NoError(t, pager1.Close()) })

	waitForCondition(t, 2*time.Second, func() bool {
		return pager1.Stats().PrefetchPages == 2 && pager1.Stats().PrefetchLeaseReleased
	}, "gen1 should finish prefetching gen0 pages and release lease")

	backend1.pushFault(0x50000000 + 12288)
	waitForCondition(t, 2*time.Second, func() bool {
		return pager1.Stats().DemandFaults == 1
	}, "gen1 should serve new demand fault")

	require.Equal(t, []uint64{8192, 0, 12288}, gen1Rec.Offsets())
	require.NoError(t, pager1.Close())

	gen1Path := filepath.Join(t.TempDir(), "gen1.reap")
	require.NoError(t, gen1Rec.SaveFile(gen1Path))

	gen2Rec, err := NewREAPRecorder(4096, 2*4096)
	require.NoError(t, err)
	pager2, err := NewPager(Config{
		Listener:        newFakeListener(newFakeBackend(), table),
		PeerPolicy:      PeerPolicy{UID: 100001, GID: 100001},
		Layers:          chain,
		REAPRecorder:    gen2Rec,
		SeedREAPOffsets: []uint64{8192, 0, 12288},
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), pager2.Stats().SeededREAPOffsets)
	require.Equal(t, []uint64{8192, 0}, gen2Rec.Offsets())
}

func TestC7Step48_Pager_ReleasesLeaseOnEmptyOffsetsAndMidPrefetchCancel(t *testing.T) {
	const baseAddr uint64 = 0x90000000
	baseBytes := make([]byte, 4*4096)
	for i := range 4 {
		copy(baseBytes[i*4096:i*4096+4], "CANC")
	}

	chain, err := NewLayerChain(NewFullMemoryLayer(baseBytes))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, chain.Close()) })

	table, err := NewRegionTable([]MemoryRegion{{
		BaseHostVirtAddr: baseAddr,
		Size:             4 * 4096,
		Offset:           0,
		PageSizeKiB:      4,
	}})
	require.NoError(t, err)

	global := NewGlobalBudget(8 * 4096)

	emptyDone := make(chan Stats, 1)
	emptyPager, err := NewPager(Config{
		Listener:     newFakeListener(newFakeBackend(), table),
		PeerPolicy:   PeerPolicy{UID: 100001, GID: 100001},
		Layers:       chain,
		GlobalBudget: global,
		OnPrefetchComplete: func(st Stats) {
			emptyDone <- st
		},
	})
	require.NoError(t, err)
	require.NoError(t, emptyPager.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, emptyPager.Close()) })

	select {
	case st := <-emptyDone:
		require.True(t, st.PrefetchLeaseReleased)
		require.Equal(t, uint64(0), st.PrefetchPages)
	case <-time.After(2 * time.Second):
		require.Fail(t, "empty REAP offsets should immediately complete prefetch and release lease")
	}
	require.Equal(t, uint64(0), global.Used())

	entered := make(chan struct{})
	releaseOp := make(chan struct{})
	backend := newFakeBackend()
	backend.onOp = func(op Op, dst uint64) {
		if op == OpMove && dst == baseAddr {
			close(entered)
			<-releaseOp
		}
	}

	cancelDone := make(chan Stats, 1)
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelPager, err := NewPager(Config{
		Listener:          newFakeListener(backend, table),
		PeerPolicy:        PeerPolicy{UID: 100001, GID: 100001},
		Layers:            chain,
		REAPOffsets:       []uint64{0, 4096, 8192},
		PerVMREAPMaxBytes: 3 * 4096,
		GlobalBudget:      global,
		OnPrefetchComplete: func(st Stats) {
			cancelDone <- st
		},
	})
	require.NoError(t, err)
	require.NoError(t, cancelPager.Start(cancelCtx))

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		require.Fail(t, "prefetch never entered first page")
	}

	cancel()
	close(releaseOp)

	select {
	case st := <-cancelDone:
		require.True(t, st.PrefetchLeaseReleased)
	case <-time.After(2 * time.Second):
		require.Fail(t, "canceled prefetch must release lease and invoke callback")
	}
	require.Equal(t, uint64(0), global.Used())
	require.NoError(t, cancelPager.Close())
}
