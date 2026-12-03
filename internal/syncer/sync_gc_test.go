package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

type manualClock struct {
	mu  sync.Mutex
	cur time.Time
}

func newManualClock(start time.Time) *manualClock {
	return &manualClock{cur: start.UTC()}
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

func (c *manualClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.cur = c.cur.Add(d)
	c.mu.Unlock()
}

type testSyncNode struct {
	node   *disk.NodeStore
	syncer *Syncer
	mono   *manualClock
}

func newTestSyncNode(t *testing.T, nodeID string, store ObjectStore, peer PeerCoordinator, start time.Time) *testSyncNode {
	t.Helper()
	mono := newManualClock(start)
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:     t.TempDir(),
		MaxPackSize: 4 << 20,
		Now:         mono.Now,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})
	s, err := New(Options{
		Node:    node,
		Store:   store,
		Peer:    peer,
		NodeID:  nodeID,
		MonoNow: mono.Now,
	})
	require.NoError(t, err)
	return &testSyncNode{
		node:   node,
		syncer: s,
		mono:   mono,
	}
}

func writeFileAndCommit(t *testing.T, node *disk.NodeStore, diskID uuid.UUID, branch, name string, data []byte, msg string) (uint64, disk.CommitMeta) {
	t.Helper()
	ctx := context.Background()
	var ino uint64
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		f, err := ds.Create(ctx, branch, disk.RootIno, name, 0o644, 0, 0)
		if err != nil {
			return err
		}
		ino = f.Ino
		_, err = ds.Write(ctx, branch, f.Ino, 0, data)
		return err
	}))
	cmt, err := node.Commit(ctx, diskID, branch, msg)
	require.NoError(t, err)
	return ino, cmt
}

func readFileOnBranch(t *testing.T, node *disk.NodeStore, diskID uuid.UUID, branch, name string, size int) []byte {
	t.Helper()
	ctx := context.Background()
	var out []byte
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		entry, _, err := ds.Lookup(ctx, branch, disk.RootIno, name)
		if err != nil {
			return err
		}
		out, err = ds.Read(ctx, branch, entry.Ino, 0, size)
		return err
	}))
	return out
}

func readManifest(t *testing.T, store *MemObjectStore, diskID uuid.UUID) Manifest {
	t.Helper()
	raw, _, err := store.GetObject(context.Background(), ManifestKey(diskID))
	require.NoError(t, err)
	var m Manifest
	require.NoError(t, json.Unmarshal(raw, &m))
	return m
}

func TestSyncAndGlobalGC_TwoNodePeerEqualConvergenceEmptyCommitAndZeroRepullAcrossGC(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	serverClk := newManualClock(start)
	store := NewMemObjectStore(serverClk.Now)

	n1 := newTestSyncNode(t, "node-1", store, nil, start)
	n2 := newTestSyncNode(t, "node-2", store, nil, start)

	info, err := n1.node.CreateDisk(ctx, "shared-disk", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	_, err = n1.node.BindSync(ctx, diskID, true)
	require.NoError(t, err)

	payload1 := bytes.Repeat([]byte{0xaa}, 16384)
	_, c1 := writeFileAndCommit(t, n1.node, diskID, disk.DefaultBranchName, "base.bin", payload1, "c1")
	emptyCommit, err := n1.node.Commit(ctx, diskID, disk.DefaultBranchName, "empty-commit")
	require.NoError(t, err)

	res1, err := n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 3, res1.CommitsPushed)

	m1 := readManifest(t, store, diskID)
	require.Empty(t, m1.Commits[emptyCommit.ID.String()].SSTKey, "empty commit must use sst_key=\"\" and upload no 0-key SST")
	require.NotEmpty(t, m1.Commits[c1.ID.String()].SSTKey)

	_, err = n2.node.CreateEmptySyncDisk(ctx, diskID, "shared-disk", 64<<20)
	require.NoError(t, err)
	res2, err := n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 3, res2.CommitsPulled)
	require.Equal(t, payload1, readFileOnBranch(t, n2.node, diskID, disk.DefaultBranchName, "base.bin", len(payload1)))

	_, err = n1.node.ForkBranch(ctx, diskID, disk.DefaultBranchName, "temp-branch", uuid.Nil)
	require.NoError(t, err)
	_, deadCommit := writeFileAndCommit(t, n1.node, diskID, "temp-branch", "dead.bin", bytes.Repeat([]byte{0xbb}, 8192), "dead")
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.NoError(t, n1.node.DeleteBranch(ctx, diskID, "temp-branch"))
	_, err = n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)

	gcRes, err := n1.syncer.RunGlobalGC(ctx, diskID, GlobalGCOptions{})
	require.NoError(t, err)
	require.Equal(t, 1, gcRes.CommitsPruned)
	require.GreaterOrEqual(t, gcRes.RemoteObjectsDeleted, 2)
	require.Zero(t, store.PermanentDeleteViolations())

	mAfterGC := readManifest(t, store, diskID)
	_, deadPresent := mAfterGC.Commits[deadCommit.ID.String()]
	require.False(t, deadPresent)

	payload2 := bytes.Repeat([]byte{0xcc}, 12288)
	_, c2 := writeFileAndCommit(t, n2.node, diskID, disk.DefaultBranchName, "offline-add.bin", payload2, "offline-c2")
	res2AfterGC, err := n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Zero(t, res2AfterGC.CommitsPulled, "surviving history must NOT be re-pulled after Global GC")
	require.Equal(t, 1, res2AfterGC.CommitsPushed)

	res1Final, err := n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 1, res1Final.CommitsPulled)
	require.Equal(t, payload2, readFileOnBranch(t, n1.node, diskID, disk.DefaultBranchName, "offline-add.bin", len(payload2)))
	require.Equal(t, c2.ID.String(), readManifest(t, store, diskID).Branches[disk.DefaultBranchName].HeadCommitID)
}
