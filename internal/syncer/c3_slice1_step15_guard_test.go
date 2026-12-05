package syncer

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

func TestC3Step15_Syncer_GivenOnlineCommitWithStorageLayerID_ExportsNormalizedSSTAndSyncsAcrossNodes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	clk := newManualClock(start)
	store := NewMemObjectStore(clk.Now)

	n1 := newTestSyncNode(t, "node-1", store, nil, start)
	n2 := newTestSyncNode(t, "node-2", store, nil, start)

	info, err := n1.node.CreateDisk(ctx, "online-sync-ws", 16<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	_, err = n1.node.BindSync(ctx, diskID, true)
	require.NoError(t, err)

	mntRes, err := n1.node.MountBranch(ctx, diskID, disk.DefaultBranchName, false, false)
	require.NoError(t, err)
	epochCtx := disk.WithWriterEpoch(ctx, mntRes.Mount.WriterEpoch)

	payload := bytes.Repeat([]byte("ONLINE-S3-SYNC-"), 512)
	var fileIno uint64
	require.NoError(t, n1.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		f, cErr := ds.Create(epochCtx, disk.DefaultBranchName, disk.RootIno, "checkpoint.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileIno = f.Ino
		if _, wErr := ds.Write(epochCtx, disk.DefaultBranchName, f.Ino, 0, payload); wErr != nil {
			return wErr
		}
		return ds.SetXattr(epochCtx, disk.DefaultBranchName, f.Ino, "user.ckpt", []byte("v2"), 0)
	}))

	cOnline, err := n1.node.SealOnlineCommit(epochCtx, diskID, disk.DefaultBranchName, disk.SealOnlineCommitOptions{
		Message: "online-ckpt-for-s3",
	})
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, cOnline.StorageLayerID)
	require.NotEqual(t, cOnline.ID, cOnline.StorageLayerID)

	require.NoError(t, n1.node.UnmountBranch(ctx, diskID, uuid.MustParse(mntRes.Mount.ID)))

	pushRes, err := n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 2, pushRes.CommitsPushed)

	manifest := readManifest(t, store, diskID)
	require.Equal(t, ManifestVersion, manifest.Version)
	mc, ok := manifest.Commits[cOnline.ID.String()]
	require.True(t, ok)
	require.NotEmpty(t, mc.SSTKey)
	require.NotEmpty(t, mc.PackIDs)

	_, err = n2.node.CreateEmptySyncDisk(ctx, diskID, "online-sync-ws-peer", 16<<20)
	require.NoError(t, err)
	pullRes, err := n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 2, pullRes.CommitsPulled)

	require.NoError(t, n2.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		pulledCmt, gErr := ds.GetCommit(cOnline.ID)
		require.NoError(t, gErr)
		require.Equal(t, uuid.Nil, pulledCmt.StorageLayerID)
		require.Equal(t, cOnline.ID, pulledCmt.EffectiveLayerID())

		hasOldStorageKey, lErr := ds.LayerHasAnyKey(cOnline.StorageLayerID)
		require.NoError(t, lErr)
		require.False(t, hasOldStorageKey)

		gotData, rErr := ds.Read(ctx, disk.DefaultBranchName, fileIno, 0, len(payload))
		require.NoError(t, rErr)
		require.Equal(t, payload, gotData)

		gotXattr, xErr := ds.GetXattr(ctx, disk.DefaultBranchName, fileIno, "user.ckpt")
		require.NoError(t, xErr)
		require.Equal(t, []byte("v2"), gotXattr)
		return nil
	}))

	require.NoError(t, n1.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		oldPacks, pErr := ds.CommitPackIDs(cOnline.ID)
		require.NoError(t, pErr)
		require.Len(t, oldPacks, 1)

		clonedPID, _, clErr := ds.Packs().CloneCommitPack(ctx, oldPacks[0])
		require.NoError(t, clErr)

		remapped, rmErr := ds.RemapCommitPackIDs(ctx, cOnline.ID, map[uuid.UUID]uuid.UUID{oldPacks[0]: clonedPID})
		require.NoError(t, rmErr)
		require.True(t, remapped)

		newPacks, pErr := ds.CommitPackIDs(cOnline.ID)
		require.NoError(t, pErr)
		require.Equal(t, []uuid.UUID{clonedPID}, newPacks)

		rawSST, _, getErr := store.GetObject(ctx, mc.SSTKey)
		require.NoError(t, getErr)
		stagedPath, stErr := ds.StageSSTBytes(rawSST)
		require.NoError(t, stErr)

		replacedMeta := cOnline
		replacedMeta.StorageLayerID = uuid.Nil
		require.NoError(t, ds.ReplaceCommitSST(ctx, cOnline.ID, stagedPath, replacedMeta))

		hasOldLayer, lErr := ds.LayerHasAnyKey(cOnline.StorageLayerID)
		require.NoError(t, lErr)
		require.False(t, hasOldLayer)

		gotAfterReplace, rErr := ds.Read(ctx, disk.DefaultBranchName, fileIno, 0, len(payload))
		require.NoError(t, rErr)
		require.Equal(t, payload, gotAfterReplace)
		return nil
	}))
}
