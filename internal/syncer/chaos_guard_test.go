package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

type stubPeerCoordinator struct {
	err   error
	calls atomic.Int32
}

func (p *stubPeerCoordinator) NotifyGlobalGCStarting(_ context.Context, _ uuid.UUID, _ string) error {
	p.calls.Add(1)
	return p.err
}

func TestChaos_ThreeNodeUseCase4B_AncestorCloneRescueMergePackRemapAndIngestAndExcise(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	serverClk := newManualClock(start)
	store := NewMemObjectStore(serverClk.Now)

	n1 := newTestSyncNode(t, "node-1", store, nil, start)
	n2 := newTestSyncNode(t, "node-2", store, nil, start)
	n3 := newTestSyncNode(t, "node-3", store, nil, start)

	info, err := n1.node.CreateDisk(ctx, "usecase-4b", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	_, err = n1.node.BindSync(ctx, diskID, true)
	require.NoError(t, err)

	baseData := bytes.Repeat([]byte{0x10}, 8192)
	writeFileAndCommit(t, n1.node, diskID, disk.DefaultBranchName, "base.bin", baseData, "base")

	_, err = n1.node.ForkBranch(ctx, diskID, disk.DefaultBranchName, "feat", uuid.Nil)
	require.NoError(t, err)
	c1Data := bytes.Repeat([]byte{0x21}, 16384)
	_, c1 := writeFileAndCommit(t, n1.node, diskID, "feat", "c1.bin", c1Data, "c1")

	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	mInitial := readManifest(t, store, diskID)
	origC1Manifest := mInitial.Commits[c1.ID.String()]
	require.Len(t, origC1Manifest.PackIDs, 1)
	origPackID := uuid.MustParse(origC1Manifest.PackIDs[0])
	origSSTKey := origC1Manifest.SSTKey
	require.NotEmpty(t, origSSTKey)

	_, err = n2.node.CreateEmptySyncDisk(ctx, diskID, "usecase-4b", 64<<20)
	require.NoError(t, err)
	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	_, err = n3.node.CreateEmptySyncDisk(ctx, diskID, "usecase-4b", 64<<20)
	require.NoError(t, err)
	_, err = n3.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	require.NoError(t, n1.node.DeleteBranch(ctx, diskID, "feat"))
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	gcRes, err := n1.syncer.RunGlobalGC(ctx, diskID, GlobalGCOptions{})
	require.NoError(t, err)
	require.Equal(t, 1, gcRes.CommitsPruned)
	require.False(t, store.HasKey(PackObjectKey(diskID, origPackID)))
	require.False(t, store.HasKey(origSSTKey))

	c2Data := bytes.Repeat([]byte{0x32}, 12288)
	_, c2 := writeFileAndCommit(t, n2.node, diskID, "feat", "c2.bin", c2Data, "c2-offline")

	mergeRes, err := n2.node.MergeBranch(ctx, diskID, disk.MergeOptions{
		SourceBranch:  "feat",
		TargetBranch:  disk.DefaultBranchName,
		Message:       "merge-feat-into-main",
		NoFastForward: true,
	})
	require.NoError(t, err)
	require.False(t, mergeRes.FastForward)
	require.NotEqual(t, uuid.Nil, mergeRes.CommitID)
	mergeCommitID := mergeRes.CommitID

	n2SyncRes, err := n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Len(t, n2SyncRes.ResurrectedBranches, 1)
	require.Equal(t, "feat", n2SyncRes.ResurrectedBranches[0].Branch)
	require.Equal(t, c2.ID, n2SyncRes.ResurrectedBranches[0].CommitID)
	require.Equal(t, ResurrectLocalToRemote, n2SyncRes.ResurrectedBranches[0].Direction)
	require.True(t, n2SyncRes.ResurrectedBranches[0].AncestorCloneRescue)

	mAfterRescue := readManifest(t, store, diskID)
	rescuedC1 := mAfterRescue.Commits[c1.ID.String()]
	require.Len(t, rescuedC1.PackIDs, 1)
	rescuedPackID := uuid.MustParse(rescuedC1.PackIDs[0])
	require.NotEqual(t, origPackID, rescuedPackID, "rescued ancestor commit must use a cloned UUIDv7 pack")
	require.NotEqual(t, origSSTKey, rescuedC1.SSTKey, "rescued ancestor commit must mint a new sst_key")

	mergedManifest := mAfterRescue.Commits[mergeCommitID.String()]
	require.NotContains(t, mergedManifest.PackIDs, origPackID.String(), "descendant Merge commit must remap old PackID to cloned PackID")
	require.Contains(t, mergedManifest.PackIDs, rescuedPackID.String())

	require.NoError(t, store.DeleteObject(ctx, PackObjectKey(diskID, origPackID)))
	require.NoError(t, store.DeleteObject(ctx, origSSTKey))
	require.True(t, store.HasKey(PackObjectKey(diskID, rescuedPackID)), "zombie GC delayed delete of old pack must not affect rescued pack")
	require.True(t, store.HasKey(rescuedC1.SSTKey), "zombie GC delayed delete of old SST must not affect rescued SST")

	n3SyncRes, err := n3.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 1, n3SyncRes.CommitsReplaced, "3rd node must replace C1 via DB.IngestAndExcise on sst_key mismatch")
	require.GreaterOrEqual(t, n3SyncRes.LocalPacksDeleted, 1, "3rd node must reap old local pack after full live-layer scan")

	require.NoError(t, n3.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		packs, pErr := ds.CommitPackIDs(c1.ID)
		require.NoError(t, pErr)
		require.Equal(t, []uuid.UUID{rescuedPackID}, packs)
		_, oldExists := ds.Packs().CommitPackSize(origPackID)
		require.False(t, oldExists)
		return nil
	}))
	require.Equal(t, c1Data, readFileOnBranch(t, n3.node, diskID, "feat", "c1.bin", len(c1Data)))
	require.Equal(t, c2Data, readFileOnBranch(t, n3.node, diskID, "feat", "c2.bin", len(c2Data)))
	require.Equal(t, c1Data, readFileOnBranch(t, n3.node, diskID, disk.DefaultBranchName, "c1.bin", len(c1Data)))
	require.Equal(t, c2Data, readFileOnBranch(t, n3.node, diskID, disk.DefaultBranchName, "c2.bin", len(c2Data)))

	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, c1Data, readFileOnBranch(t, n1.node, diskID, "feat", "c1.bin", len(c1Data)))
	require.Equal(t, c2Data, readFileOnBranch(t, n1.node, diskID, "feat", "c2.bin", len(c2Data)))
	require.Equal(t, c1Data, readFileOnBranch(t, n1.node, diskID, disk.DefaultBranchName, "c1.bin", len(c1Data)))
	require.Zero(t, store.PermanentDeleteViolations())
}

func TestChaos_Step17EndToEnd_DirtyWorkLayerDivergedAndEscapeHatchPolicies(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	store := NewMemObjectStore(newManualClock(start).Now)

	n1 := newTestSyncNode(t, "node-1", store, nil, start)
	n2 := newTestSyncNode(t, "node-2", store, nil, start)

	info, err := n1.node.CreateDisk(ctx, "step17-e2e", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	_, err = n1.node.BindSync(ctx, diskID, true)
	require.NoError(t, err)

	writeFileAndCommit(t, n1.node, diskID, disk.DefaultBranchName, "a.txt", []byte("init"), "c1")
	_, err = n1.node.ForkBranch(ctx, diskID, disk.DefaultBranchName, "feat", uuid.Nil)
	require.NoError(t, err)
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	_, err = n2.node.CreateEmptySyncDisk(ctx, diskID, "step17-e2e", 64<<20)
	require.NoError(t, err)
	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	require.NoError(t, n1.node.DeleteBranch(ctx, diskID, "feat"))
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	dirtyContent := []byte("uncommitted-secret")
	require.NoError(t, n2.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		f, cErr := ds.Create(ctx, "feat", disk.RootIno, "wip.txt", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, "feat", f.Ino, 0, dirtyContent)
		return wErr
	}))

	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.ErrorIs(t, err, ErrBranchConflict)
	var conflictErr *SyncConflictError
	require.ErrorAs(t, err, &conflictErr)
	require.Len(t, conflictErr.Conflicts, 1)
	require.Equal(t, "feat", conflictErr.Conflicts[0].Branch)
	require.Equal(t, ConflictKindDirtyWorkLayer, conflictErr.Conflicts[0].Kind)
	require.Equal(t, dirtyContent, readFileOnBranch(t, n2.node, diskID, "feat", "wip.txt", len(dirtyContent)))

	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{ConflictPolicy: ConflictPolicyPreferRemote})
	require.ErrorIs(t, err, ErrBranchConflict, "--prefer-remote must still protect dirty work layer")

	_, err = n2.node.Commit(ctx, diskID, "feat", "save-wip")
	require.NoError(t, err)

	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{ConflictPolicy: ConflictPolicyPreferRemote})
	require.NoError(t, err)
	branches, err := n2.node.ListBranches(ctx, diskID)
	require.NoError(t, err)
	require.Len(t, branches, 1)
	require.Equal(t, disk.DefaultBranchName, branches[0].Name)

	writeFileAndCommit(t, n1.node, diskID, disk.DefaultBranchName, "n1.txt", []byte("from-n1"), "n1-diverge")
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	writeFileAndCommit(t, n2.node, diskID, disk.DefaultBranchName, "n2.txt", []byte("from-n2"), "n2-diverge")
	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.ErrorIs(t, err, ErrBranchConflict)
	require.ErrorAs(t, err, &conflictErr)
	require.Equal(t, ConflictKindDiverged, conflictErr.Conflicts[0].Kind)

	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{ConflictPolicy: ConflictPolicyPreferLocal})
	require.NoError(t, err)
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, []byte("from-n2"), readFileOnBranch(t, n1.node, diskID, disk.DefaultBranchName, "n2.txt", 7))

	_, err = n1.node.ForkBranch(ctx, diskID, disk.DefaultBranchName, "sym", uuid.Nil)
	require.NoError(t, err)
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	require.NoError(t, n1.node.DeleteBranch(ctx, diskID, "sym"))
	symPayload := []byte("remote-modified-sym")
	_, symC := writeFileAndCommit(t, n2.node, diskID, "sym", "sym.txt", symPayload, "sym-mod")
	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	symRes, err := n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Len(t, symRes.ResurrectedBranches, 1)
	require.Equal(t, "sym", symRes.ResurrectedBranches[0].Branch)
	require.Equal(t, symC.ID, symRes.ResurrectedBranches[0].CommitID)
	require.Equal(t, ResurrectRemoteToLocal, symRes.ResurrectedBranches[0].Direction)
	require.False(t, symRes.ResurrectedBranches[0].AncestorCloneRescue)
	require.Equal(t, symPayload, readFileOnBranch(t, n1.node, diskID, "sym", "sym.txt", len(symPayload)))

	require.NoError(t, n1.node.DeleteBranch(ctx, diskID, "sym"))
	writeFileAndCommit(t, n2.node, diskID, "sym", "sym2.txt", []byte("mod2"), "sym-mod2")
	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{ConflictPolicy: ConflictPolicyPreferLocal})
	require.NoError(t, err)
	_, symStillInRemote := readManifest(t, store, diskID).Branches["sym"]
	require.False(t, symStillInRemote, "--prefer-local must delete remote modified branch when locally deleted")
}

func TestChaos_GlobalGCLock_1hServerClockSteal55mHardAbort24hOrphanAndPeerCoordinator(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	serverClk := newManualClock(start)
	store := NewMemObjectStore(serverClk.Now)

	peerOffline := &stubPeerCoordinator{err: errors.New("peer dial tcp timeout")}
	peerOnline := &stubPeerCoordinator{}

	n1 := newTestSyncNode(t, "node-1", store, peerOnline, start)
	n2 := newTestSyncNode(t, "node-2", store, peerOffline, start)

	info, err := n1.node.CreateDisk(ctx, "gc-lock-chaos", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	_, err = n1.node.BindSync(ctx, diskID, true)
	require.NoError(t, err)

	writeFileAndCommit(t, n1.node, diskID, disk.DefaultBranchName, "alive.bin", bytes.Repeat([]byte{0x44}, 8192), "alive")
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	_, err = n2.node.CreateEmptySyncDisk(ctx, diskID, "gc-lock-chaos", 64<<20)
	require.NoError(t, err)
	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	hungLock, err := json.Marshal(GCLockDocument{
		State:        GCLockStateLocked,
		HolderNodeID: "crashed-node",
		LeaseID:      "lease-hung",
		AcquiredAt:   start.UnixNano(),
		UpdatedAt:    start.UnixNano(),
	})
	require.NoError(t, err)
	_, err = store.PutObject(ctx, GCLockKey(diskID), hungLock, PutOptions{IfNoneMatch: "*"})
	require.NoError(t, err)

	n2.mono.Advance(2 * time.Hour)
	serverClk.Advance(59 * time.Minute)
	_, err = n2.syncer.RunGlobalGC(ctx, diskID, GlobalGCOptions{})
	require.ErrorIs(t, err, ErrGCLockHeld, "stale lock steal must strictly use server Date - LastModified >= 1h, ignoring local clock skew")

	oldOrphanID, err := disk.NextMonotonicUUIDv7()
	require.NoError(t, err)
	oldOrphanKey := PackObjectKey(diskID, oldOrphanID)
	_, err = store.PutObject(ctx, oldOrphanKey, []byte("old-orphan"), PutOptions{})
	require.NoError(t, err)

	serverClk.Advance(2 * time.Hour)
	youngOrphanID, err := disk.NextMonotonicUUIDv7()
	require.NoError(t, err)
	youngOrphanKey := PackObjectKey(diskID, youngOrphanID)
	_, err = store.PutObject(ctx, youngOrphanKey, []byte("young-orphan"), PutOptions{})
	require.NoError(t, err)

	serverClk.Advance(23 * time.Hour)
	gcRes, err := n2.syncer.RunGlobalGC(ctx, diskID, GlobalGCOptions{})
	require.NoError(t, err)
	require.False(t, gcRes.PeerNotified)
	require.Error(t, gcRes.PeerNotifyErr, "unreachable peer must be logged/recorded without blocking Global GC")
	require.Equal(t, int32(1), peerOffline.calls.Load())
	require.Equal(t, 1, gcRes.OrphansDeleted)
	require.False(t, store.HasKey(oldOrphanKey), "orphan >24h old must be swept")
	require.True(t, store.HasKey(youngOrphanKey), "orphan <=24h old must NOT be swept")

	rawLock, _, err := store.GetObject(ctx, GCLockKey(diskID))
	require.NoError(t, err)
	var lockDoc GCLockDocument
	require.NoError(t, json.Unmarshal(rawLock, &lockDoc))
	require.Equal(t, GCLockStateUnlocked, lockDoc.State, "gc.lock must transition to state=unlocked via PutObject, never DeleteObject")
	require.Zero(t, store.PermanentDeleteViolations())

	manifestPuts := 0
	store.SetHooks(MemStoreHooks{
		OnPut: func(key string, _ PutOptions) error {
			if key == ManifestKey(diskID) {
				manifestPuts++
			}
			return nil
		},
		OnGet: func(key string) error {
			if key == ManifestKey(diskID) {
				n1.mono.Advance(55 * time.Minute)
			}
			return nil
		},
	})
	_, err = n1.syncer.RunGlobalGC(ctx, diskID, GlobalGCOptions{})
	require.ErrorIs(t, err, ErrGCLockTimeout, "holder must hard-abort at 55m local monotonic clock")
	require.Zero(t, manifestPuts, "hard-aborted holder must not mutate manifest.json")
	require.Equal(t, int32(1), peerOnline.calls.Load())
}

func TestChaos_CrashReplayBeforeAfterUploadAndHTTP409CASRetry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	store := NewMemObjectStore(newManualClock(start).Now)

	n1 := newTestSyncNode(t, "node-1", store, nil, start)
	n2 := newTestSyncNode(t, "node-2", store, nil, start)

	info, err := n1.node.CreateDisk(ctx, "crash-replay", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	_, err = n1.node.BindSync(ctx, diskID, true)
	require.NoError(t, err)

	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	payload := bytes.Repeat([]byte{0x6d}, 12288)
	_, c1 := writeFileAndCommit(t, n1.node, diskID, disk.DefaultBranchName, "crash.bin", payload, "c1-crash")

	var origPackID uuid.UUID
	require.NoError(t, n1.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		packs, pErr := ds.CommitPackIDs(c1.ID)
		require.NoError(t, pErr)
		require.Len(t, packs, 1)
		origPackID = packs[0]
		return nil
	}))

	crashErr := errors.New("simulated power loss before manifest commit")
	store.SetHooks(MemStoreHooks{
		OnPut: func(key string, _ PutOptions) error {
			if key == ManifestKey(diskID) {
				return crashErr
			}
			return nil
		},
	})

	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.ErrorIs(t, err, crashErr)
	require.True(t, store.HasKey(PackObjectKey(diskID, origPackID)), "pack was uploaded before crash")

	require.NoError(t, n1.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		st, stErr := ds.GetSyncState()
		require.NoError(t, stErr)
		require.True(t, st.AttemptedUploadCommits[c1.ID], "attempted_upload_commits must be persisted BEFORE upload")
		return nil
	}))

	var injected409 atomic.Bool
	store.SetHooks(MemStoreHooks{
		OnPut: func(key string, _ PutOptions) error {
			if key == ManifestKey(diskID) && !injected409.Swap(true) {
				return ClassifyConditionalWriteError(409, "ConditionalRequestConflict")
			}
			return nil
		},
	})

	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.True(t, injected409.Load())

	m := readManifest(t, store, diskID)
	c1Meta := m.Commits[c1.ID.String()]
	require.Len(t, c1Meta.PackIDs, 1)
	require.NotEqual(t, origPackID.String(), c1Meta.PackIDs[0], "crash replay must clone pack to fresh UUIDv7 instead of reusing attempted upload pack")

	require.NoError(t, store.DeleteObject(ctx, PackObjectKey(diskID, origPackID)))

	_, err = n2.node.CreateEmptySyncDisk(ctx, diskID, "crash-replay", 64<<20)
	require.NoError(t, err)
	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, payload, readFileOnBranch(t, n2.node, diskID, disk.DefaultBranchName, "crash.bin", len(payload)))

	payload2 := bytes.Repeat([]byte{0x7e}, 8192)
	_, c2 := writeFileAndCommit(t, n1.node, diskID, disk.DefaultBranchName, "crash-before-upload.bin", payload2, "c2-crash-before-upload")
	var c2OrigPackID uuid.UUID
	require.NoError(t, n1.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		packs, pErr := ds.CommitPackIDs(c2.ID)
		require.NoError(t, pErr)
		require.Len(t, packs, 1)
		c2OrigPackID = packs[0]
		return nil
	}))

	beforeUploadErr := errors.New("simulated crash before first pack upload")
	store.SetHooks(MemStoreHooks{
		OnPut: func(key string, _ PutOptions) error {
			if key == PackObjectKey(diskID, c2OrigPackID) {
				return beforeUploadErr
			}
			return nil
		},
	})
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.ErrorIs(t, err, beforeUploadErr)
	require.False(t, store.HasKey(PackObjectKey(diskID, c2OrigPackID)))

	store.SetHooks(MemStoreHooks{})
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	m2 := readManifest(t, store, diskID)
	require.Len(t, m2.Commits[c2.ID.String()].PackIDs, 1)
	require.NotEqual(t, c2OrigPackID.String(), m2.Commits[c2.ID.String()].PackIDs[0])

	_, err = n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, payload2, readFileOnBranch(t, n2.node, diskID, disk.DefaultBranchName, "crash-before-upload.bin", len(payload2)))
}
