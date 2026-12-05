//go:build linux

package blk

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStep42_LinuxIOUring_GivenSQE128Ring_SubmitsAndCompletesNOPBatchesAndWrapsCleanly(t *testing.T) {
	t.Parallel()

	ring, err := newIOUring(32, IoringSetupSQE128|IoringSetupCoopTaskrun)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, ring.Close())
		require.NoError(t, ring.Close())
	}()

	const firstBatch = 16
	for i := range firstBatch {
		sqe, ok := ring.GetSQE()
		require.True(t, ok)
		sqe.Opcode = IoringOpNop
		sqe.UserData = uint64(1000 + i)
	}

	submitted, err := ring.SubmitAndWait(firstBatch)
	require.NoError(t, err)
	require.Equal(t, firstBatch, submitted)

	seen := make(map[uint64]bool, firstBatch)
	cqeBuf := make([]ioUringCQE, 32)
	for len(seen) < firstBatch {
		cqes := ring.DrainCQEs(cqeBuf)
		if len(cqes) == 0 {
			_, waitErr := ring.SubmitAndWait(1)
			require.NoError(t, waitErr)
			continue
		}
		for _, cqe := range cqes {
			require.Equal(t, int32(0), cqe.Res)
			seen[cqe.UserData] = true
		}
	}
	for i := range firstBatch {
		require.True(t, seen[uint64(1000+i)])
	}

	const wrapTotal = 64
	wrapSeen := 0
	for i := range wrapTotal {
		sqe, ok := ring.GetSQE()
		require.True(t, ok)
		sqe.Opcode = IoringOpNop
		sqe.UserData = uint64(2000 + i)
		if (i+1)%8 == 0 {
			_, subErr := ring.SubmitAndWait(8)
			require.NoError(t, subErr)
			for drained := 0; drained < 8; {
				cqes := ring.DrainCQEs(cqeBuf)
				if len(cqes) == 0 {
					_, wErr := ring.SubmitAndWait(1)
					require.NoError(t, wErr)
					continue
				}
				for _, cqe := range cqes {
					require.Equal(t, int32(0), cqe.Res)
					drained++
					wrapSeen++
				}
			}
		}
	}
	require.Equal(t, wrapTotal, wrapSeen)
}

func TestStep42_LinuxMmapBufferPool_GivenTagSlots_IsPageAlignedIsolatedAndMunmapsCleanly(t *testing.T) {
	t.Parallel()

	pageSize := uint64(os.Getpagesize())
	pool, err := newMmapBufferPool(8, 65536)
	require.NoError(t, err)

	for tag := range uint16(8) {
		addr := pool.Addr(tag)
		require.NotZero(t, addr)
		require.Zero(t, addr%pageSize)
		slot := pool.Slice(tag, 4096)
		require.Len(t, slot, 4096)
		copy(slot, bytes.Repeat([]byte{byte(tag + 1)}, 4096))
	}

	for tag := range uint16(8) {
		slot := pool.Slice(tag, 4096)
		require.Equal(t, bytes.Repeat([]byte{byte(tag + 1)}, 4096), slot)
	}

	require.NoError(t, pool.Close())
	require.NoError(t, pool.Close())
}

func TestStep10_LinuxMmapBufferPool_GivenExactRangeClearAndClose_ZeroesRangeAndWipesBeforeMunmap(t *testing.T) {
	t.Parallel()

	pool, err := newMmapBufferPool(2, 65536)
	require.NoError(t, err)

	slot0 := pool.Slice(0, 65536)
	copy(slot0[:4096], bytes.Repeat([]byte{0xAA}, 4096))
	copy(slot0[4096:], bytes.Repeat([]byte{0xBB}, 65536-4096))

	pool.ClearRange(0, 0, 4096)
	require.Equal(t, make([]byte, 4096), slot0[:4096])
	require.Equal(t, bytes.Repeat([]byte{0xBB}, 65536-4096), slot0[4096:])

	var sawAllZero bool
	origUnmap := pool.unmap
	pool.unmap = func(mem []byte) error {
		sawAllZero = true
		for _, b := range mem {
			if b != 0 {
				sawAllZero = false
				break
			}
		}
		return origUnmap(mem)
	}

	require.NoError(t, pool.Close())
	require.True(t, sawAllZero)
	require.Nil(t, pool.Slice(0, 4096))
}

func TestStep42_LinuxUblkDriver_GivenMissingControlDevice_ReturnsErrUblkUnavailable(t *testing.T) {
	t.Parallel()

	missingPath := filepath.Join(t.TempDir(), "missing-ublk-control")
	drv := NewUblkDriverWithControlPath(missingPath)
	_, err := drv.Attach(context.Background(), DeviceConfig{
		VirtualSizeBytes: 16 << 20,
		QueueDepth:       8,
		MaxIOBufBytes:    65536,
		NrHWQueues:       1,
	}, func(_ context.Context, _ IORequest) int32 {
		return 0
	})
	require.ErrorIs(t, err, ErrUblkUnavailable)
}
