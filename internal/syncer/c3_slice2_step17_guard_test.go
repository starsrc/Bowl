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

func TestC3Step17_Syncer_GivenDerivedDiskWithSharedBasePacks_PushesAndPullsWithoutManifestSchemaChange(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := time.Date(2026, 12, 5, 11, 0, 0, 0, time.UTC)
	clk := newManualClock(start)
	store := NewMemObjectStore(clk.Now)

	n1 := newTestSyncNode(t, "node-1", store, nil, start)
	n2 := newTestSyncNode(t, "node-2", store, nil, start)
	n3 := newTestSyncNode(t, "node-3", store, nil, start)

	baseInfo, err := n1.node.CreateDisk(ctx, "sync-base", 16<<20)
	require.NoError(t, err)
	baseID := uuid.MustParse(baseInfo.DiskID)

	basePayload := bytes.Repeat([]byte("SHARED-S3-BASE-"), 400)
	var baseIno uint64
	require.NoError(t, n1.node.WithDisk(ctx, baseID, func(ds *disk.DiskStore) error {
		f, cErr := ds.Create(ctx, disk.DefaultBranchName, disk.RootIno, "base.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		baseIno = f.Ino
		_, wErr := ds.Write(ctx, disk.DefaultBranchName, f.Ino, 0, basePayload)
		return wErr
	}))
	baseCommit, err := n1.node.Commit(ctx, baseID, disk.DefaultBranchName, "base-commit")
	require.NoError(t, err)

	var basePackID uuid.UUID
	require.NoError(t, n1.node.WithDisk(ctx, baseID, func(ds *disk.DiskStore) error {
		pids, pErr := ds.CommitPackIDs(baseCommit.ID)
		require.NoError(t, pErr)
		require.Len(t, pids, 1)
		basePackID = pids[0]
		return nil
	}))

	derivedInfo, err := n1.node.DeriveDisk(ctx, disk.DeriveDiskOptions{
		BaseDiskID:   baseID,
		BaseCommitID: baseCommit.ID,
		Name:         "derived-sync-ws",
		MaxBytes:     16 << 20,
	})
	require.NoError(t, err)
	derivedID := uuid.MustParse(derivedInfo.DiskID)
	_, err = n1.node.BindSync(ctx, derivedID, true)
	require.NoError(t, err)

	deltaPayload := bytes.Repeat([]byte("DERIVED-DELTA-"), 300)
	var deltaIno uint64
	require.NoError(t, n1.node.WithDisk(ctx, derivedID, func(ds *disk.DiskStore) error {
		require.Zero(t, ds.PackPhysicalBytes())
		f, cErr := ds.Create(ctx, disk.DefaultBranchName, disk.RootIno, "delta.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		deltaIno = f.Ino
		_, wErr := ds.Write(ctx, disk.DefaultBranchName, f.Ino, 0, deltaPayload)
		return wErr
	}))
	_, err = n1.node.Commit(ctx, derivedID, disk.DefaultBranchName, "delta-commit")
	require.NoError(t, err)

	pushRes, err := n1.syncer.Sync(ctx, derivedID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 3, pushRes.CommitsPushed)

	manifest := readManifest(t, store, derivedID)
	require.Equal(t, ManifestVersion, manifest.Version)
	baseMC, ok := manifest.Commits[baseCommit.ID.String()]
	require.True(t, ok)
	require.Equal(t, []string{basePackID.String()}, baseMC.PackIDs)

	_, err = n2.node.CreateEmptySyncDisk(ctx, derivedID, "derived-sync-cold", 16<<20)
	require.NoError(t, err)
	pullRes2, err := n2.syncer.Sync(ctx, derivedID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 3, pullRes2.CommitsPulled)

	require.NoError(t, n2.node.WithDisk(ctx, derivedID, func(ds *disk.DiskStore) error {
		gotBase, rErr := ds.Read(ctx, disk.DefaultBranchName, baseIno, 0, len(basePayload))
		require.NoError(t, rErr)
		require.Equal(t, basePayload, gotBase)
		gotDelta, rErr := ds.Read(ctx, disk.DefaultBranchName, deltaIno, 0, len(deltaPayload))
		require.NoError(t, rErr)
		require.Equal(t, deltaPayload, gotDelta)
		return nil
	}))

	rawBasePack, err := n1.node.SharedPackPool().ReadPackBytes(basePackID)
	require.NoError(t, err)
	_, err = n3.node.SharedPackPool().Adopt(ctx, basePackID, bytes.NewReader(rawBasePack))
	require.NoError(t, err)

	_, err = n3.node.CreateEmptySyncDisk(ctx, derivedID, "derived-sync-warm", 16<<20)
	require.NoError(t, err)
	pullRes3, err := n3.syncer.Sync(ctx, derivedID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 3, pullRes3.CommitsPulled)

	gcWarm, err := n3.node.GCSharedPacks(ctx)
	require.NoError(t, err)
	require.Zero(t, gcWarm.PacksDeleted)
	require.Equal(t, 1, n3.node.SharedPackPool().Stats().PackCount)

	require.NoError(t, n3.node.WithDisk(ctx, derivedID, func(ds *disk.DiskStore) error {
		require.Equal(t, uint64(len(deltaPayload)), ds.PackPhysicalBytes())
		gotBase, rErr := ds.Read(ctx, disk.DefaultBranchName, baseIno, 0, len(basePayload))
		require.NoError(t, rErr)
		require.Equal(t, basePayload, gotBase)
		gotDelta, rErr := ds.Read(ctx, disk.DefaultBranchName, deltaIno, 0, len(deltaPayload))
		require.NoError(t, rErr)
		require.Equal(t, deltaPayload, gotDelta)
		return nil
	}))

	require.NoError(t, n3.node.DeleteDisk(ctx, derivedID))
	gcAfterDel, err := n3.node.GCSharedPacks(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, gcAfterDel.PacksDeleted)
	require.Zero(t, n3.node.SharedPackPool().Stats().PackCount)
}
