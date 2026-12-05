package blk

import (
	"bytes"
	"context"
	"runtime"
	"testing"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

func TestStep41_UAPI_GivenLinux610ABI_MatchesStructSizesAndIoctlEncodings(t *testing.T) {
	t.Parallel()

	require.Equal(t, uintptr(120), unsafe.Sizeof(ioUringParams{}))
	require.Equal(t, uintptr(40), unsafe.Sizeof(ioSqringOffsets{}))
	require.Equal(t, uintptr(40), unsafe.Sizeof(ioCqringOffsets{}))
	require.Equal(t, uintptr(128), unsafe.Sizeof(ioUringSQE128{}))
	require.Equal(t, uintptr(16), unsafe.Sizeof(ioUringCQE{}))

	require.Equal(t, uintptr(32), unsafe.Sizeof(ublksrvCtrlCmd{}))
	require.Equal(t, uintptr(64), unsafe.Sizeof(ublksrvCtrlDevInfo{}))
	require.Equal(t, uintptr(24), unsafe.Sizeof(ublksrvIODesc{}))
	require.Equal(t, uintptr(16), unsafe.Sizeof(ublksrvIOCmd{}))
	require.Equal(t, uintptr(32), unsafe.Sizeof(ublkParamBasic{}))
	require.Equal(t, uintptr(20), unsafe.Sizeof(ublkParamDiscard{}))
	require.Equal(t, uintptr(16), unsafe.Sizeof(ublkParamDevt{}))
	require.Equal(t, uintptr(32), unsafe.Sizeof(ublkParamZoned{}))
	require.Equal(t, uintptr(112), unsafe.Sizeof(ublkParams{}))

	require.Equal(t, uint8(46), IoringOpUringCmd)
	require.Equal(t, uint32(0x400), IoringSetupSQE128)
	require.Equal(t, uint32(0x100), IoringSetupCoopTaskrun)
	require.Equal(t, uint32(0x1), IoringEnterGetevents)
	require.Equal(t, uint32(0x1), IoringFeatSingleMmap)
	require.Equal(t, uint32(0x4), IoringSqTaskrun)
	require.Equal(t, int64(0), IoringOffSqRing)
	require.Equal(t, int64(0x8000000), IoringOffCqRing)
	require.Equal(t, int64(0x10000000), IoringOffSqes)

	require.Equal(t, uint32(0xc0207504), UblkUCmdAddDev)
	require.Equal(t, uint32(0xc0207505), UblkUCmdDelDev)
	require.Equal(t, uint32(0xc0207506), UblkUCmdStartDev)
	require.Equal(t, uint32(0xc0207507), UblkUCmdStopDev)
	require.Equal(t, uint32(0xc0207508), UblkUCmdSetParams)
	require.Equal(t, uint32(0x80207514), UblkUCmdDelDevAsync)
	require.Equal(t, uint32(0xc0107520), UblkUIOFetchReq)
	require.Equal(t, uint32(0xc0107521), UblkUIOCommitAndFetchReq)

	require.Equal(t, uint64(0x8), UblkFUserRecovery)
	require.Equal(t, uint64(0x10), UblkFUserRecoveryReissue)
	require.Equal(t, uint64(0x40), UblkFCmdIoctlEncode)
	require.Equal(t, uint32(0x1), UblkAttrReadOnly)
}

func TestStep41_DriverConfig_GivenRootFSConfig_EnforcesKernelSafetyInvariants(t *testing.T) {
	t.Parallel()

	defaultCfg := DeviceConfig{
		VirtualSizeBytes: 64 << 20,
		ReadOnly:         false,
	}
	defaultInfo := buildUblkDevInfo(defaultCfg, 4242)
	wantDefaultQueues := uint16(min(4, max(1, runtime.NumCPU())))
	require.Equal(t, ^uint32(0), defaultInfo.DevID)
	require.Equal(t, wantDefaultQueues, defaultInfo.NrHWQueues)
	require.Equal(t, uint16(32), defaultInfo.QueueDepth)
	require.Equal(t, uint32(128<<10), defaultInfo.MaxIOBufBytes)
	require.Equal(t, int32(4242), defaultInfo.UblksrvPID)
	require.NotZero(t, defaultInfo.Flags&UblkFCmdIoctlEncode)
	require.Zero(t, defaultInfo.Flags&UblkFUserRecovery)
	require.Zero(t, defaultInfo.Flags&UblkFUserRecoveryReissue)

	defaultParams := buildUblkParams(defaultCfg)
	require.Equal(t, uint32(112), defaultParams.Len)
	require.Equal(t, UblkParamTypeBasic|UblkParamTypeDiscard, defaultParams.Types)
	require.Zero(t, defaultParams.Basic.Attrs&UblkAttrReadOnly)
	require.Equal(t, uint32(256), defaultParams.Basic.MaxSectors)
	require.Equal(t, uint64(131072), defaultParams.Basic.DevSectors)

	roCfg := DeviceConfig{
		VirtualSizeBytes: 64 << 20,
		ReadOnly:         true,
		QueueDepth:       32,
		MaxIOBufBytes:    256 << 10,
		NrHWQueues:       4,
	}

	devInfo := buildUblkDevInfo(roCfg, 4242)
	require.Equal(t, ^uint32(0), devInfo.DevID)
	require.Equal(t, uint16(4), devInfo.NrHWQueues)
	require.Equal(t, uint16(32), devInfo.QueueDepth)
	require.Equal(t, uint32(256<<10), devInfo.MaxIOBufBytes)
	require.Equal(t, int32(4242), devInfo.UblksrvPID)
	require.NotZero(t, devInfo.Flags&UblkFCmdIoctlEncode)
	require.Zero(t, devInfo.Flags&UblkFUserRecovery)
	require.Zero(t, devInfo.Flags&UblkFUserRecoveryReissue)

	roParams := buildUblkParams(roCfg)
	require.Equal(t, uint32(112), roParams.Len)
	require.Equal(t, UblkParamTypeBasic|UblkParamTypeDiscard, roParams.Types)
	require.Equal(t, UblkAttrReadOnly, roParams.Basic.Attrs)
	require.Equal(t, uint8(9), roParams.Basic.LogicalBSShift)
	require.Equal(t, uint8(12), roParams.Basic.PhysicalBSShift)
	require.Equal(t, uint8(12), roParams.Basic.IOOptShift)
	require.Equal(t, uint8(9), roParams.Basic.IOMinShift)
	require.Equal(t, uint32(512), roParams.Basic.MaxSectors)
	require.Equal(t, uint64(131072), roParams.Basic.DevSectors)
	require.Equal(t, uint32(0), roParams.Discard.DiscardAlignment)
	require.Equal(t, uint32(4096), roParams.Discard.DiscardGranularity)
	require.Equal(t, uint32(8192), roParams.Discard.MaxDiscardSectors)
	require.Equal(t, uint16(1), roParams.Discard.MaxDiscardSegments)
	require.Equal(t, uint32(8192), roParams.Discard.MaxWriteZeroesSectors)

	rwCfg := DeviceConfig{
		VirtualSizeBytes: 128 << 20,
		ReadOnly:         false,
		QueueDepth:       64,
		MaxIOBufBytes:    512 << 10,
		NrHWQueues:       2,
	}
	rwInfo := buildUblkDevInfo(rwCfg, 4242)
	require.Equal(t, uint16(2), rwInfo.NrHWQueues)
	rwParams := buildUblkParams(rwCfg)
	require.Zero(t, rwParams.Basic.Attrs&UblkAttrReadOnly)
	require.Equal(t, uint32(1024), rwParams.Basic.MaxSectors)
	require.Equal(t, uint64(262144), rwParams.Basic.DevSectors)
}

func TestStep41_NodeBackend_GivenRootFSAndWorkspaceDisks_EnforcesROEpochAndKind(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	rootfsInfo, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "rootfs-backend",
		MaxBytes:         32 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 16 << 20,
	})
	require.NoError(t, err)
	rootfsID := uuid.MustParse(rootfsInfo.DiskID)

	wsInfo, err := node.CreateDisk(ctx, "ws-backend", 16<<20)
	require.NoError(t, err)
	wsID := uuid.MustParse(wsInfo.DiskID)

	mntRes, err := node.MountBranch(ctx, rootfsID, disk.DefaultBranchName, false, false)
	require.NoError(t, err)
	mountID := uuid.MustParse(mntRes.Mount.ID)
	t.Cleanup(func() { _ = node.UnmountBranch(context.Background(), rootfsID, mountID) })

	rwBackend := NewNodeBackend(node, rootfsID, disk.DefaultBranchName, 16<<20, false, mntRes.Mount.WriterEpoch)
	require.Equal(t, uint64(16<<20), rwBackend.VirtualSizeBytes())

	payload := bytes.Repeat([]byte{0xA5}, 8192)
	written, err := rwBackend.WriteBlock(ctx, 4096, payload)
	require.NoError(t, err)
	require.Equal(t, 8192, written)
	require.NoError(t, rwBackend.FlushBlock(ctx))

	readBuf := make([]byte, 8192)
	readN, err := rwBackend.ReadBlock(ctx, 4096, readBuf)
	require.NoError(t, err)
	require.Equal(t, 8192, readN)
	require.Equal(t, payload, readBuf)

	require.NoError(t, rwBackend.DiscardBlock(ctx, 4096, 4096))
	require.NoError(t, rwBackend.WriteZeroesBlock(ctx, 8192, 4096))
	readAfterZero := make([]byte, 8192)
	_, err = rwBackend.ReadBlock(ctx, 4096, readAfterZero)
	require.NoError(t, err)
	require.Equal(t, make([]byte, 8192), readAfterZero)

	roBackend := NewNodeBackend(node, rootfsID, disk.DefaultBranchName, 16<<20, true, 0)
	_, err = roBackend.WriteBlock(ctx, 0, payload)
	require.ErrorIs(t, err, ErrReadOnly)
	require.ErrorIs(t, roBackend.DiscardBlock(ctx, 0, 4096), ErrReadOnly)
	require.ErrorIs(t, roBackend.WriteZeroesBlock(ctx, 0, 4096), ErrReadOnly)
	require.NoError(t, roBackend.FlushBlock(ctx))
	roRead := make([]byte, 4096)
	_, err = roBackend.ReadBlock(ctx, 0, roRead)
	require.NoError(t, err)

	staleBackend := NewNodeBackend(node, rootfsID, disk.DefaultBranchName, 16<<20, false, mntRes.Mount.WriterEpoch+99)
	_, err = staleBackend.WriteBlock(ctx, 0, payload)
	require.ErrorIs(t, err, disk.ErrStaleEpoch)

	wsBackend := NewNodeBackend(node, wsID, disk.DefaultBranchName, 4096, false, 0)
	_, err = wsBackend.ReadBlock(ctx, 0, make([]byte, 4096))
	require.ErrorIs(t, err, disk.ErrDiskKindMismatch)
}
