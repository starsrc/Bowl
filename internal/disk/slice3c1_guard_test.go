package disk

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestSlice3C1_CreateEmptySyncDisk_ConcurrentSameDiskID_SerializesWithoutPebbleRaceOrDirWipe(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	defer func() { _ = node.Close(ctx) }()

	diskID := uuid.Must(uuid.NewV7())
	const workers = 8
	start := make(chan struct{})
	var (
		wg        sync.WaitGroup
		succeeded atomic.Int32
		existed   atomic.Int32
		otherErrs sync.Map
	)

	wg.Add(workers)
	for i := range workers {
		go func(idx int) {
			defer wg.Done()
			<-start
			_, cErr := node.CreateEmptySyncDisk(ctx, diskID, "race-disk", 64<<20)
			switch {
			case cErr == nil:
				succeeded.Add(1)
			case errors.Is(cErr, ErrExist):
				existed.Add(1)
			default:
				otherErrs.Store(idx, cErr)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	otherErrs.Range(func(k, v any) bool {
		t.Errorf("worker %v returned unexpected error (expected nil or ErrExist): %v", k, v)
		return true
	})
	require.Equal(t, int32(1), succeeded.Load(), "exactly one concurrent CreateEmptySyncDisk must win")
	require.Equal(t, int32(workers-1), existed.Load(), "all losing concurrent CreateEmptySyncDisk calls must return ErrExist")

	info, err := node.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.True(t, info.SyncBound)
	require.Equal(t, "race-disk", info.Name)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		st, stErr := ds.GetSyncState()
		require.NoError(t, stErr)
		require.Empty(t, st.SyncedBranches)
		return nil
	}))
}

func TestSlice3C1_BindSyncFalse_AtomicallyClearsMetaSyncState(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	defer func() { _ = node.Close(ctx) }()

	info, err := node.CreateDisk(ctx, "unbind-disk", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	_, err = node.BindSync(ctx, diskID, true)
	require.NoError(t, err)

	headCommitID := uuid.Must(uuid.NewV7())
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		return ds.PutSyncState(ctx, SyncState{
			SyncedBranches: map[string]uuid.UUID{
				DefaultBranchName: headCommitID,
			},
			CommitSSTKeys: map[uuid.UUID]string{
				headCommitID: "disks/" + diskID.String() + "/ssts/test.sst",
			},
			AttemptedUploadCommits: map[uuid.UUID]bool{
				headCommitID: true,
			},
			PendingDeletePacks: []uuid.UUID{uuid.Must(uuid.NewV7())},
		})
	}))

	unbound, err := node.BindSync(ctx, diskID, false)
	require.NoError(t, err)
	require.False(t, unbound.SyncBound)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		st, stErr := ds.GetSyncState()
		require.NoError(t, stErr)
		require.Empty(t, st.SyncedBranches)
		require.Empty(t, st.CommitSSTKeys)
		require.Empty(t, st.AttemptedUploadCommits)
		require.Empty(t, st.PendingDeletePacks)
		return nil
	}))

	require.NoError(t, node.Close(ctx))

	reopened, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	defer func() { _ = reopened.Close(ctx) }()

	reInfo, err := reopened.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.False(t, reInfo.SyncBound)

	require.NoError(t, reopened.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		st, stErr := ds.GetSyncState()
		require.NoError(t, stErr)
		require.Empty(t, st.SyncedBranches)
		require.Empty(t, st.CommitSSTKeys)
		return nil
	}))
}
