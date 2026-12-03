package disk

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func encodeDiskMetaV1ForTest(m DiskMeta) []byte {
	diskIDLen := len(m.DiskID)
	nameLen := len(m.Name)
	defBranchLen := len(m.DefaultBranch)
	out := make([]byte, 1+4+diskIDLen+4+nameLen+4+defBranchLen+29)
	off := 0
	out[off] = 1
	off++
	binary.BigEndian.PutUint32(out[off:off+4], uint32(diskIDLen))
	off += 4
	copy(out[off:off+diskIDLen], m.DiskID)
	off += diskIDLen
	binary.BigEndian.PutUint32(out[off:off+4], uint32(nameLen))
	off += 4
	copy(out[off:off+nameLen], m.Name)
	off += nameLen
	binary.BigEndian.PutUint32(out[off:off+4], uint32(defBranchLen))
	off += 4
	copy(out[off:off+defBranchLen], m.DefaultBranch)
	off += defBranchLen
	binary.BigEndian.PutUint64(out[off:off+8], m.MaxBytes)
	off += 8
	binary.BigEndian.PutUint32(out[off:off+4], m.BlockSize)
	off += 4
	if m.SyncBound {
		out[off] = 1
	}
	off++
	binary.BigEndian.PutUint64(out[off:off+8], uint64(m.CreatedAt))
	off += 8
	binary.BigEndian.PutUint64(out[off:off+8], uint64(m.UpdatedAt))
	return out
}

func TestStep38_DiskMetaCodec_GivenV1AndV2Payloads_DecodesBackwardCompatibly(t *testing.T) {
	t.Parallel()

	v1Input := DiskMeta{
		DiskID:        "11111111-1111-7111-8111-111111111111",
		Name:          "legacy-ws",
		DefaultBranch: DefaultBranchName,
		MaxBytes:      1 << 30,
		BlockSize:     DefaultBlockSize,
		SyncBound:     true,
		CreatedAt:     1000,
		UpdatedAt:     2000,
	}
	v1Raw := encodeDiskMetaV1ForTest(v1Input)
	gotV1, err := DecodeDiskMeta(v1Raw)
	require.NoError(t, err)
	require.Equal(t, KindWorkspace, gotV1.Kind)
	require.Equal(t, uint64(0), gotV1.VirtualSizeBytes)
	require.Equal(t, v1Input.DiskID, gotV1.DiskID)
	require.Equal(t, v1Input.Name, gotV1.Name)
	require.Equal(t, v1Input.MaxBytes, gotV1.MaxBytes)
	require.True(t, gotV1.SyncBound)

	v2Input := DiskMeta{
		DiskID:           "22222222-2222-7222-8222-222222222222",
		Name:             "rootfs-img",
		DefaultBranch:    DefaultBranchName,
		MaxBytes:         64 << 20,
		BlockSize:        DefaultBlockSize,
		SyncBound:        false,
		CreatedAt:        3000,
		UpdatedAt:        4000,
		Kind:             KindRootFS,
		VirtualSizeBytes: 10 << 30,
	}
	v2Raw := EncodeDiskMeta(v2Input)
	require.Equal(t, byte(2), v2Raw[0])
	gotV2, err := DecodeDiskMeta(v2Raw)
	require.NoError(t, err)
	require.Equal(t, v2Input, gotV2)

	badKind := append([]byte(nil), v2Raw...)
	badKind[len(badKind)-9] = 99
	_, err = DecodeDiskMeta(badKind)
	require.ErrorIs(t, err, ErrInvalidValue)

	badVer := append([]byte(nil), v2Raw...)
	badVer[0] = 3
	_, err = DecodeDiskMeta(badVer)
	require.ErrorIs(t, err, ErrInvalidValue)

	legacyCatalogJSON := `{"meta":{"DiskID":"11111111-1111-7111-8111-111111111111","Name":"old","DefaultBranch":"main","MaxBytes":1048576,"BlockSize":4096},"used_bytes":0,"epoch":1}`
	var rec catalogRecord
	require.NoError(t, json.Unmarshal([]byte(legacyCatalogJSON), &rec))
	require.Equal(t, KindWorkspace, rec.Meta.Kind)
	require.Equal(t, uint64(0), rec.Meta.VirtualSizeBytes)
}

func TestStep38_CreateDiskWithOptions_GivenRootFSConstraints_ValidatesPersistsAndKeepsImmutable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:   dataDir,
		BlockSize: 4096,
	})
	require.NoError(t, err)

	invalidCases := []CreateDiskOptions{
		{Name: "ws-with-virt", MaxBytes: 1 << 20, Kind: KindWorkspace, VirtualSizeBytes: 4096},
		{Name: "rootfs-zero-virt", MaxBytes: 1 << 20, Kind: KindRootFS, VirtualSizeBytes: 0},
		{Name: "rootfs-too-small", MaxBytes: 1 << 20, Kind: KindRootFS, VirtualSizeBytes: 2048},
		{Name: "rootfs-unaligned", MaxBytes: 1 << 20, Kind: KindRootFS, VirtualSizeBytes: 4097},
		{Name: "rootfs-too-large", MaxBytes: 1 << 20, Kind: KindRootFS, VirtualSizeBytes: MaxFileSize + 512},
		{Name: "unknown-kind", MaxBytes: 1 << 20, Kind: DiskKind(9), VirtualSizeBytes: 4096},
	}
	for _, tc := range invalidCases {
		_, cErr := node.CreateDiskWithOptions(ctx, tc)
		require.ErrorIs(t, cErr, ErrInvalid, "case=%s", tc.Name)
	}

	const virtSize = uint64(10 << 30)
	const maxBytes = uint64(16 << 20)
	info, err := node.CreateDiskWithOptions(ctx, CreateDiskOptions{
		Name:             "ubuntu-rootfs",
		MaxBytes:         maxBytes,
		Kind:             KindRootFS,
		VirtualSizeBytes: virtSize,
	})
	require.NoError(t, err)
	require.Equal(t, KindRootFS, info.Kind)
	require.Equal(t, virtSize, info.VirtualSizeBytes)
	require.Equal(t, maxBytes, info.MaxBytes)

	diskID := uuid.MustParse(info.DiskID)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		bm, bErr := ds.GetBranch(DefaultBranchName)
		require.NoError(t, bErr)
		_, closer, getErr := ds.db.Get(ds.keys.LayerInodeKey(bm.HeadCommitID, RootIno))
		if closer != nil {
			_ = closer.Close()
		}
		require.Error(t, getErr, "KindRootFS initial commit must have no POSIX RootIno key")
		return nil
	}))

	newName := "ubuntu-rootfs-v2"
	newMax := uint64(32 << 20)
	updated, err := node.UpdateDisk(ctx, diskID, &newName, &newMax)
	require.NoError(t, err)
	require.Equal(t, newName, updated.Name)
	require.Equal(t, newMax, updated.MaxBytes)
	require.Equal(t, KindRootFS, updated.Kind)
	require.Equal(t, virtSize, updated.VirtualSizeBytes)

	require.NoError(t, node.Close(ctx))

	reopened, err := OpenNode(NodeOptions{
		DataDir:   dataDir,
		BlockSize: 4096,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close(ctx)) }()

	got, err := reopened.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, KindRootFS, got.Kind)
	require.Equal(t, virtSize, got.VirtualSizeBytes)
	require.Equal(t, newMax, got.MaxBytes)

	page, err := reopened.ListDisks(ctx, ListDisksQuery{PageSize: 10})
	require.NoError(t, err)
	require.Len(t, page.Disks, 1)
	require.Equal(t, KindRootFS, page.Disks[0].Kind)
	require.Equal(t, virtSize, page.Disks[0].VirtualSizeBytes)
}

func TestStep38_RootFSBlockIO_GivenCrossShardWritesDiscardsQuotaEpochAndGC_WorksSeamlessly(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:     t.TempDir(),
		BlockSize:   4096,
		MaxPackSize: 16 << 20,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, node.Close(ctx)) }()

	const virtSize = uint64(64 << 20)
	const maxBytes = uint64(16384)
	info, err := node.CreateDiskWithOptions(ctx, CreateDiskOptions{
		Name:             "rootfs-io",
		MaxBytes:         maxBytes,
		Kind:             KindRootFS,
		VirtualSizeBytes: virtSize,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	dst := make([]byte, 4096)
	for i := range dst {
		dst[i] = 0xAA
	}
	n, err := node.ReadBlock(ctx, diskID, DefaultBranchName, 0, dst)
	require.NoError(t, err)
	require.Equal(t, 4096, n)
	require.Equal(t, make([]byte, 4096), dst)

	crossOff := RootFSShardSize - 2048
	payload := make([]byte, 4096)
	copy(payload[:2048], bytes.Repeat([]byte{0x11}, 2048))
	copy(payload[2048:], bytes.Repeat([]byte{0x22}, 2048))

	n, err = node.WriteBlock(ctx, diskID, DefaultBranchName, crossOff, payload)
	require.NoError(t, err)
	require.Equal(t, 4096, n)

	gotInfo, err := node.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, uint64(4096), gotInfo.UsedBytes)

	readBuf := make([]byte, 6144)
	n, err = node.ReadBlock(ctx, diskID, DefaultBranchName, crossOff-1024, readBuf)
	require.NoError(t, err)
	require.Equal(t, 6144, n)
	require.Equal(t, make([]byte, 1024), readBuf[:1024])
	require.Equal(t, payload, readBuf[1024:5120])
	require.Equal(t, make([]byte, 1024), readBuf[5120:])

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		bm, bErr := ds.GetBranch(DefaultBranchName)
		require.NoError(t, bErr)
		val1, c1, e1 := ds.db.Get(ds.keys.LayerExtentKey(bm.WorkDeltaID, 1, RootFSShardSize))
		require.NoError(t, e1)
		_ = c1.Close()
		require.NotEmpty(t, val1)
		val2, c2, e2 := ds.db.Get(ds.keys.LayerExtentKey(bm.WorkDeltaID, 2, 2048))
		require.NoError(t, e2)
		_ = c2.Close()
		require.NotEmpty(t, val2)
		return nil
	}))

	_, err = node.WriteBlock(ctx, diskID, DefaultBranchName, 513, make([]byte, 512))
	require.ErrorIs(t, err, ErrInvalid)
	_, err = node.WriteBlock(ctx, diskID, DefaultBranchName, 0, make([]byte, 513))
	require.ErrorIs(t, err, ErrInvalid)
	_, err = node.WriteBlock(ctx, diskID, DefaultBranchName, virtSize-512, make([]byte, 1024))
	require.ErrorIs(t, err, ErrInvalid)
	_, err = node.ReadBlock(ctx, diskID, DefaultBranchName, virtSize-512, make([]byte, 1024))
	require.ErrorIs(t, err, ErrInvalid)
	require.ErrorIs(t, node.DiscardBlock(ctx, diskID, DefaultBranchName, 0, 0), ErrInvalid)
	require.ErrorIs(t, node.DiscardBlock(ctx, diskID, DefaultBranchName, 0, RootFSMaxDiscardBytes+512), ErrInvalid)
	require.ErrorIs(t, node.WriteZeroesBlock(ctx, diskID, DefaultBranchName, 0, 0), ErrInvalid)
	require.ErrorIs(t, node.WriteZeroesBlock(ctx, diskID, DefaultBranchName, 0, RootFSMaxDiscardBytes+512), ErrInvalid)

	staleCtx := WithWriterEpoch(ctx, 999)
	_, err = node.WriteBlock(staleCtx, diskID, DefaultBranchName, 0, make([]byte, 512))
	require.ErrorIs(t, err, ErrStaleEpoch)
	require.ErrorIs(t, node.DiscardBlock(staleCtx, diskID, DefaultBranchName, 0, 512), ErrStaleEpoch)
	require.ErrorIs(t, node.WriteZeroesBlock(staleCtx, diskID, DefaultBranchName, 0, 512), ErrStaleEpoch)
	require.ErrorIs(t, node.FlushBlock(staleCtx, diskID, DefaultBranchName), ErrStaleEpoch)

	validCtx := WithWriterEpoch(ctx, 1)
	require.NoError(t, node.FlushBlock(validCtx, diskID, DefaultBranchName))

	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "rootfs-c1")
	require.NoError(t, err)
	require.Equal(t, uint64(4096), c1.OwnedBytes)

	require.NoError(t, node.DiscardBlock(validCtx, diskID, DefaultBranchName, crossOff+1024, 2048))
	afterDiscard := make([]byte, 4096)
	_, err = node.ReadBlock(ctx, diskID, DefaultBranchName, crossOff, afterDiscard)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x11}, 1024), afterDiscard[:1024])
	require.Equal(t, make([]byte, 2048), afterDiscard[1024:3072])
	require.Equal(t, bytes.Repeat([]byte{0x22}, 1024), afterDiscard[3072:])

	_, err = node.WriteBlock(validCtx, diskID, DefaultBranchName, 0, bytes.Repeat([]byte{0x55}, 12288))
	require.NoError(t, err)
	_, err = node.WriteBlock(validCtx, diskID, DefaultBranchName, 12288, bytes.Repeat([]byte{0x66}, 512))
	require.ErrorIs(t, err, ErrNoSpace)

	require.NoError(t, node.WriteZeroesBlock(validCtx, diskID, DefaultBranchName, 0, 8192))
	gotAfterZero, err := node.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, uint64(8192), gotAfterZero.UsedBytes)

	zeroCheck := make([]byte, 12288)
	_, err = node.ReadBlock(ctx, diskID, DefaultBranchName, 0, zeroCheck)
	require.NoError(t, err)
	require.Equal(t, make([]byte, 8192), zeroCheck[:8192])
	require.Equal(t, bytes.Repeat([]byte{0x55}, 4096), zeroCheck[8192:])

	_, err = node.Commit(ctx, diskID, DefaultBranchName, "rootfs-c2")
	require.NoError(t, err)

	_, err = node.ForkBranch(ctx, diskID, DefaultBranchName, "temp", uuid.Nil)
	require.NoError(t, err)
	_, err = node.WriteBlock(ctx, diskID, "temp", 8<<20, bytes.Repeat([]byte{0x77}, 4096))
	require.NoError(t, err)
	_, err = node.Commit(ctx, diskID, "temp", "temp-c1")
	require.NoError(t, err)
	require.NoError(t, node.DeleteBranch(ctx, diskID, "temp"))

	gcStats, err := node.RunDiskGC(ctx, diskID, true)
	require.NoError(t, err)
	require.GreaterOrEqual(t, gcStats.CommitsPruned, 1)
	require.GreaterOrEqual(t, gcStats.PacksDeleted, 1)

	verifyAfterGC := make([]byte, 4096)
	_, err = node.ReadBlock(ctx, diskID, DefaultBranchName, crossOff, verifyAfterGC)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x11}, 1024), verifyAfterGC[:1024])
	require.Equal(t, make([]byte, 2048), verifyAfterGC[1024:3072])
	require.Equal(t, bytes.Repeat([]byte{0x22}, 1024), verifyAfterGC[3072:])
}

func TestStep38_ExtentsSeekPrefixGE_GivenFlushedSSTables_EngagesPrefixBloomFilter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:   t.TempDir(),
		BlockSize: 4096,
		Now:       time.Now,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, node.Close(ctx)) }()

	info, err := node.CreateDiskWithOptions(ctx, CreateDiskOptions{
		Name:             "bloom-check",
		MaxBytes:         64 << 20,
		Kind:             KindRootFS,
		VirtualSizeBytes: 1 << 30,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	_, err = node.WriteBlock(ctx, diskID, DefaultBranchName, 0, bytes.Repeat([]byte{0xAB}, 4096))
	require.NoError(t, err)
	_, err = node.Commit(ctx, diskID, DefaultBranchName, "c1")
	require.NoError(t, err)

	var beforeHits int64
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		require.NoError(t, ds.db.Flush())
		beforeHits = ds.db.Metrics().Filter.Hits
		return nil
	}))

	buf := make([]byte, 4096)
	for i := uint64(10); i < 30; i++ {
		_, rErr := node.ReadBlock(ctx, diskID, DefaultBranchName, i*RootFSShardSize, buf)
		require.NoError(t, rErr)
	}

	var afterHits int64
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		afterHits = ds.db.Metrics().Filter.Hits
		return nil
	}))
	require.Greater(t, afterHits, beforeHits, "SeekPrefixGE must engage Pebble Prefix Bloom filters")
}
