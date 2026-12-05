package disk

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func assertASTHasNoIdentifier(t *testing.T, forbidden ...string) {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	dir := filepath.Dir(thisFile)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	banned := make(map[string]struct{}, len(forbidden))
	for _, name := range forbidden {
		banned[name] = struct{}{}
	}

	fset := token.NewFileSet()
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		fullPath := filepath.Join(dir, entry.Name())
		file, parseErr := parser.ParseFile(fset, fullPath, nil, 0)
		require.NoError(t, parseErr)
		ast.Inspect(file, func(n ast.Node) bool {
			ident, isIdent := n.(*ast.Ident)
			if isIdent {
				if _, hit := banned[ident.Name]; hit {
					pos := fset.Position(ident.Pos())
					t.Errorf("forbidden identifier %q found at %s:%d", ident.Name, entry.Name(), pos.Line)
				}
			}
			return true
		})
	}
}

func countRangeKeys(t *testing.T, db *pebble.DB, start, end []byte) int {
	t.Helper()
	it, err := db.NewIter(&pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, it.Close()) }()
	count := 0
	for it.First(); it.Valid(); it.Next() {
		count++
	}
	require.NoError(t, it.Error())
	return count
}

func countPrefixKeys(t *testing.T, db *pebble.DB, prefix []byte) int {
	t.Helper()
	return countRangeKeys(t, db, prefix, PrefixUpperBound(prefix))
}

func TestStep11_CommitOnlyFork_PureGitSemanticsAndFromCommitID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:       t.TempDir(),
		BlockSize:     4096,
		MaxPackSize:   1 << 20,
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	info, err := node.CreateDisk(ctx, "step11-fork-guard", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	var initCommitID uuid.UUID
	var baseFileIno uint64
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		bm, bErr := ds.GetBranch(DefaultBranchName)
		if bErr != nil {
			return bErr
		}
		initCommitID = bm.HeadCommitID
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "base.txt", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		baseFileIno = f.Ino
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, []byte("committed-v1"))
		return wErr
	}))

	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "base commit")
	require.NoError(t, err)

	rwMount, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	rwCtx := WithWriterEpoch(ctx, rwMount.Mount.WriterEpoch)

	var mainWorkBefore uuid.UUID
	var dirtyFileIno uint64
	var commitsBefore int
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		if _, wErr := ds.Write(rwCtx, DefaultBranchName, baseFileIno, 0, []byte("dirty-v2-uncommitted")); wErr != nil {
			return wErr
		}
		df, cErr := ds.Create(rwCtx, DefaultBranchName, RootIno, "dirty.txt", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		dirtyFileIno = df.Ino
		if _, wErr := ds.Write(rwCtx, DefaultBranchName, df.Ino, 0, []byte("dirty-only")); wErr != nil {
			return wErr
		}
		bm, bErr := ds.GetBranch(DefaultBranchName)
		if bErr != nil {
			return bErr
		}
		mainWorkBefore = bm.WorkDeltaID
		cmts, lErr := ds.ListCommits()
		if lErr != nil {
			return lErr
		}
		commitsBefore = len(cmts)
		return nil
	}))

	featBranch, err := node.ForkBranch(ctx, diskID, DefaultBranchName, "feat", uuid.Nil)
	require.NoError(t, err)
	require.Equal(t, c1.ID, featBranch.HeadCommitID)
	require.NotEqual(t, mainWorkBefore, featBranch.WorkDeltaID)
	require.Zero(t, featBranch.WorkOwnedBytes)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		mainAfter, bErr := ds.GetBranch(DefaultBranchName)
		require.NoError(t, bErr)
		require.Equal(t, c1.ID, mainAfter.HeadCommitID)
		require.Equal(t, mainWorkBefore, mainAfter.WorkDeltaID)

		cmtsAfter, lErr := ds.ListCommits()
		require.NoError(t, lErr)
		require.Len(t, cmtsAfter, commitsBefore)

		featBase, rErr := ds.Read(ctx, "feat", baseFileIno, 0, 64)
		require.NoError(t, rErr)
		require.Equal(t, []byte("committed-v1"), featBase)

		_, _, lkpErr := ds.Lookup(ctx, "feat", RootIno, "dirty.txt")
		require.ErrorIs(t, lkpErr, ErrNotFound)
		_, attrErr := ds.GetAttr(ctx, "feat", dirtyFileIno)
		require.ErrorIs(t, attrErr, ErrNotFound)

		mainBase, rErr := ds.Read(ctx, DefaultBranchName, baseFileIno, 0, 64)
		require.NoError(t, rErr)
		require.Equal(t, []byte("dirty-v2-uncommitted"), mainBase)
		mainDirty, rErr := ds.Read(ctx, DefaultBranchName, dirtyFileIno, 0, 64)
		require.NoError(t, rErr)
		require.Equal(t, []byte("dirty-only"), mainDirty)
		return nil
	}))

	fromInit, err := node.ForkBranch(ctx, diskID, "", "from-init", initCommitID)
	require.NoError(t, err)
	require.Equal(t, initCommitID, fromInit.HeadCommitID)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, _, lkpErr := ds.Lookup(ctx, "from-init", RootIno, "base.txt")
		require.ErrorIs(t, lkpErr, ErrNotFound)
		return nil
	}))

	fromC1, err := node.ForkBranch(ctx, diskID, "", "from-c1", c1.ID)
	require.NoError(t, err)
	require.Equal(t, c1.ID, fromC1.HeadCommitID)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		data, rErr := ds.Read(ctx, "from-c1", baseFileIno, 0, 64)
		require.NoError(t, rErr)
		require.Equal(t, []byte("committed-v1"), data)
		return nil
	}))

	missingID, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	_, err = node.ForkBranch(ctx, diskID, "", "from-missing", missingID)
	require.ErrorIs(t, err, ErrNotFound)

	_, err = node.ForkBranch(ctx, diskID, DefaultBranchName, "both-set", c1.ID)
	require.ErrorIs(t, err, ErrInvalid)

	_, err = node.ForkBranch(ctx, diskID, "", "neither-set", uuid.Nil)
	require.ErrorIs(t, err, ErrInvalid)

	assertASTHasNoIdentifier(t, "CommitKindFork")
}

func TestStep12_Commit_RejectsActiveRWMountAllowsROAndAutoSweepsOrphans(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	node, err := OpenNode(NodeOptions{
		DataDir:       t.TempDir(),
		BlockSize:     4096,
		MaxPackSize:   1 << 20,
		MountLeaseTTL: 30 * time.Second,
		Now:           nowFn,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	info, err := node.CreateDisk(ctx, "step12-commit-guard", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	rwMount, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	rwEpochCtx := WithWriterEpoch(ctx, rwMount.Mount.WriterEpoch)

	livePayload := bytes.Repeat([]byte{0x5A}, 8192)
	orphanPayload := bytes.Repeat([]byte{0x6B}, 16384)
	tmpPayload := bytes.Repeat([]byte{0x7C}, 12288)
	var liveIno uint64

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		fLive, cErr := ds.Create(rwEpochCtx, DefaultBranchName, RootIno, "live.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		liveIno = fLive.Ino
		if _, wErr := ds.Write(rwEpochCtx, DefaultBranchName, fLive.Ino, 0, livePayload); wErr != nil {
			return wErr
		}
		fDead, cErr := ds.Create(rwEpochCtx, DefaultBranchName, RootIno, "dead.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		if _, wErr := ds.Write(rwEpochCtx, DefaultBranchName, fDead.Ino, 0, orphanPayload); wErr != nil {
			return wErr
		}
		if uErr := ds.Unlink(rwEpochCtx, DefaultBranchName, RootIno, "dead.bin", true); uErr != nil {
			return uErr
		}
		fTmp, tErr := ds.CreateTmpfile(rwEpochCtx, DefaultBranchName, RootIno, 0o600, 0, 0, true)
		if tErr != nil {
			return tErr
		}
		_, wErr := ds.Write(rwEpochCtx, DefaultBranchName, fTmp.Ino, 0, tmpPayload)
		return wErr
	}))

	_, err = node.Commit(ctx, diskID, DefaultBranchName, "blocked-while-rw-mounted")
	require.ErrorIs(t, err, ErrDiskMounted, "Commit must reject when an active RW mount exists")

	now = now.Add(31 * time.Second)

	roMount, err := node.MountBranch(ctx, diskID, DefaultBranchName, true, false)
	require.NoError(t, err)
	require.True(t, roMount.Mount.ReadOnly)

	var beforeRO []byte
	var usedBefore uint64
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		var rErr error
		beforeRO, rErr = ds.Read(ctx, DefaultBranchName, liveIno, 0, len(livePayload))
		usedBefore = ds.UsedBytes()
		return rErr
	}))
	require.Equal(t, livePayload, beforeRO)
	require.Equal(t, uint64(len(livePayload)+len(orphanPayload)+len(tmpPayload))+entryQuotaBytes("live.bin")+MetadataBaseBytes+MetadataBaseBytes, usedBefore)

	cmt, err := node.Commit(ctx, diskID, DefaultBranchName, "commit-with-ro-and-expired-rw-orphans")
	require.NoError(t, err, "Commit must succeed when only active RO mount exists and prior RW lease expired")

	var afterRO []byte
	var usedAfter uint64
	var committedOrphanKeys int
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		var rErr error
		afterRO, rErr = ds.Read(ctx, DefaultBranchName, liveIno, 0, len(livePayload))
		usedAfter = ds.UsedBytes()
		committedOrphanKeys = countPrefixKeys(t, ds.db, ds.keys.LayerOrphanPrefix(cmt.ID))
		return rErr
	}))
	require.Equal(t, livePayload, afterRO, "RO reads must be byte-identical before and after Commit")
	require.Equal(t, uint64(len(livePayload))+entryQuotaBytes("live.bin"), usedAfter, "Commit must sweep crash orphans and reclaim quota")
	require.Equal(t, uint64(len(livePayload))+entryQuotaBytes("live.bin"), cmt.OwnedBytes)
	require.Zero(t, committedOrphanKeys, "immutable commit layers must contain zero orphan keys")

	assertASTHasNoIdentifier(t, "migrateOrphansAcrossLayerSwap")
}

func TestStep13_NodeSaltedInoAllocator_NodeJSONAndBitLayout(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 1 << 20,
	})
	require.NoError(t, err)

	nodeJSONPath := filepath.Join(dataDir, "node.json")
	rawStartup, err := os.ReadFile(nodeJSONPath)
	require.NoError(t, err, "OpenNode must persist <DataDir>/node.json")

	var startupState nodeMetaState
	require.NoError(t, json.Unmarshal(rawStartup, &startupState))
	parsedNodeID, err := uuid.Parse(startupState.NodeID)
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, parsedNodeID)
	require.GreaterOrEqual(t, startupState.ReplicaSalt, uint32(1))
	require.LessOrEqual(t, startupState.ReplicaSalt, uint32((1<<28)-1))
	require.Equal(t, InoSegmentSize, startupState.ReservedInoLo)

	info, err := node.CreateDisk(ctx, "step13-ino", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	var allocated []uint64
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		for range 10 {
			ino, aErr := ds.allocIno()
			if aErr != nil {
				return aErr
			}
			allocated = append(allocated, ino)
		}
		return nil
	}))
	for i, ino := range allocated {
		require.Zero(t, ino>>60, "top 4 bits must be zero")
		require.Equal(t, startupState.ReplicaSalt, uint32(ino>>32), "bits 59..32 must equal replica_salt")
		require.Equal(t, uint32(i+1), uint32(ino), "bits 31..0 must increment from 1")
		require.Less(t, ino, uint64(1<<60))
	}

	require.NoError(t, node.Close(ctx))

	rawClosed, err := os.ReadFile(nodeJSONPath)
	require.NoError(t, err)
	var closedState nodeMetaState
	require.NoError(t, json.Unmarshal(rawClosed, &closedState))
	require.Equal(t, startupState.NodeID, closedState.NodeID)
	require.Equal(t, startupState.ReplicaSalt, closedState.ReplicaSalt)
	require.Equal(t, uint32(10), closedState.ReservedInoLo, "graceful Close must write back exact lastAllocatedLo")

	node2, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 1 << 20,
	})
	require.NoError(t, err)
	var nextAfterGraceful uint64
	require.NoError(t, node2.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		var aErr error
		nextAfterGraceful, aErr = ds.allocIno()
		return aErr
	}))
	require.Equal(t, startupState.ReplicaSalt, uint32(nextAfterGraceful>>32))
	require.Equal(t, uint32(11), uint32(nextAfterGraceful), "reopen after graceful Close must resume at lastAllocatedLo+1")
	require.NoError(t, node2.Close(ctx))

	assertASTHasNoIdentifier(
		t,
		"allocMu", "IDSegmentSize", "allocFromSegment",
		"ReservedIno", "ReservedLayer", "ReservedCmt",
		"nextIno", "resIno", "nextLayerID", "resLayerID", "nextCmtID", "resCmtID",
	)
}

func TestStep13_NodeSaltedInoAllocator_20kFilesZeroMetaWritesCrashRecoveryAndWrapRotation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 1 << 20,
	})
	require.NoError(t, err)

	nodeJSONPath := filepath.Join(dataDir, "node.json")
	info, err := node.CreateDisk(ctx, "step13-20k", 512<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	statBefore, err := os.Stat(nodeJSONPath)
	require.NoError(t, err)
	rawNodeBefore, err := os.ReadFile(nodeJSONPath)
	require.NoError(t, err)
	var metaBefore nodeMetaState
	require.NoError(t, json.Unmarshal(rawNodeBefore, &metaBefore))

	const fileCount = 20000
	seen := make(map[uint64]struct{}, fileCount)
	var diskMetaRawBefore []byte
	var diskMetaRawAfter []byte
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		raw, closer, gErr := ds.db.Get(ds.keys.MetaDiskKey())
		if gErr != nil {
			return gErr
		}
		diskMetaRawBefore = append([]byte(nil), raw...)
		if cErr := closer.Close(); cErr != nil {
			return cErr
		}

		for i := range fileCount {
			f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, fmt.Sprintf("f-%05d", i), 0o644, 0, 0)
			if cErr != nil {
				return cErr
			}
			require.Zero(t, f.Ino>>60)
			require.Equal(t, metaBefore.ReplicaSalt, uint32(f.Ino>>32))
			require.Less(t, f.Ino, uint64(1<<60))
			require.NotContains(t, seen, f.Ino)
			seen[f.Ino] = struct{}{}
		}

		raw2, closer2, gErr := ds.db.Get(ds.keys.MetaDiskKey())
		if gErr != nil {
			return gErr
		}
		diskMetaRawAfter = append([]byte(nil), raw2...)
		return closer2.Close()
	}))
	require.Equal(t, diskMetaRawBefore, diskMetaRawAfter)

	statAfter, err := os.Stat(nodeJSONPath)
	require.NoError(t, err)
	rawNodeAfter, err := os.ReadFile(nodeJSONPath)
	require.NoError(t, err)
	require.Equal(t, rawNodeBefore, rawNodeAfter)
	require.Equal(t, statBefore.ModTime(), statAfter.ModTime())

	crashedNodeJSON := append([]byte(nil), rawNodeAfter...)
	require.NoError(t, node.Close(ctx))
	require.NoError(t, os.WriteFile(nodeJSONPath, crashedNodeJSON, 0o600))

	recoveredNode, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 1 << 20,
	})
	require.NoError(t, err)
	var afterCrashIno uint64
	require.NoError(t, recoveredNode.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		var aErr error
		afterCrashIno, aErr = ds.allocIno()
		return aErr
	}))
	require.Equal(t, metaBefore.ReplicaSalt, uint32(afterCrashIno>>32))
	require.Equal(t, metaBefore.ReservedInoLo+1, uint32(afterCrashIno))
	require.NotContains(t, seen, afterCrashIno)
	require.NoError(t, recoveredNode.Close(ctx))

	wrapDir := t.TempDir()
	wrapPath := filepath.Join(wrapDir, "node.json")
	origSalt := uint32(0x0123456)
	require.NoError(t, persistNodeMetaAtomic(wrapDir, wrapPath, nodeMetaState{
		NodeID:        uuid.NewString(),
		ReplicaSalt:   origSalt,
		ReservedInoLo: math.MaxUint32 - 5,
	}))
	wrapAlloc, err := openNodeInoAllocator(wrapDir)
	require.NoError(t, err)
	firstWrapped, err := wrapAlloc.Alloc()
	require.NoError(t, err)
	rotatedSalt := uint32(firstWrapped >> 32)
	require.NotEqual(t, origSalt, rotatedSalt)
	require.GreaterOrEqual(t, rotatedSalt, uint32(1))
	require.LessOrEqual(t, rotatedSalt, maxReplicaSalt)
	require.Equal(t, uint32(1), uint32(firstWrapped))
	require.Zero(t, firstWrapped>>60)

	wrapAlloc.mu.Lock()
	wrapAlloc.nextState.Store(uint64(rotatedSalt) << 32)
	wrapAlloc.resState.Store((uint64(rotatedSalt) << 32) | uint64(math.MaxUint32))
	wrapAlloc.mu.Unlock()

	runtimeRotated, err := wrapAlloc.Alloc()
	require.NoError(t, err)
	salt2 := uint32(runtimeRotated >> 32)
	require.NotEqual(t, rotatedSalt, salt2)
	require.GreaterOrEqual(t, salt2, uint32(1))
	require.LessOrEqual(t, salt2, maxReplicaSalt)
	require.Equal(t, uint32(1), uint32(runtimeRotated))
	require.NoError(t, wrapAlloc.Close())

	rawWrapClosed, err := os.ReadFile(wrapPath)
	require.NoError(t, err)
	var wrapClosed nodeMetaState
	require.NoError(t, json.Unmarshal(rawWrapClosed, &wrapClosed))
	require.Equal(t, salt2, wrapClosed.ReplicaSalt)
	require.Equal(t, uint32(1), wrapClosed.ReservedInoLo)
}

func TestStep14_MonotonicUUIDv7_CommitTimeMintRePrefixRenameGCAndInvalidCursors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 16 << 10,
	})
	require.NoError(t, err)

	info, err := node.CreateDisk(ctx, "step14-uuidv7", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	branchA, err := node.ForkBranch(ctx, diskID, DefaultBranchName, "branch-a", uuid.Nil)
	require.NoError(t, err)
	var fileAIno uint64
	payloadA := bytes.Repeat([]byte("A"), 8192)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, "branch-a", RootIno, "a.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileAIno = f.Ino
		_, wErr := ds.Write(ctx, "branch-a", f.Ino, 0, payloadA)
		return wErr
	}))

	time.Sleep(2 * time.Millisecond)

	branchB, err := node.ForkBranch(ctx, diskID, DefaultBranchName, "branch-b", uuid.Nil)
	require.NoError(t, err)
	require.Positive(t, compareUUID(branchB.WorkDeltaID, branchA.WorkDeltaID))

	payloadB := bytes.Repeat([]byte("B"), 8192)
	var fileBIno uint64
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, "branch-b", RootIno, "b.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileBIno = f.Ino
		_, wErr := ds.Write(ctx, "branch-b", f.Ino, 0, payloadB)
		return wErr
	}))

	var workPackID uuid.UUID
	var workPackStat os.FileInfo
	diskRootDir := filepath.Join(dataDir, "disks", diskID.String())
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		exts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{branchB.WorkDeltaID}, fileBIno, uint64(len(payloadB)))
		if eErr != nil {
			return eErr
		}
		require.NotEmpty(t, exts)
		workPackID = exts[0].Val.PackID
		workPath := filepath.Join(diskRootDir, "packs", "work", workPackFileName(branchB.WorkDeltaID, workPackID))
		var sErr error
		workPackStat, sErr = os.Stat(workPath)
		return sErr
	}))

	cmtB, err := node.Commit(ctx, diskID, "branch-b", "commit B first")
	require.NoError(t, err)

	commitPackPath := filepath.Join(diskRootDir, "packs", "commit", workPackID.String()+".pack")
	commitPackStat, err := os.Stat(commitPackPath)
	require.NoError(t, err)
	require.True(t, os.SameFile(workPackStat, commitPackStat), "clean work pack must O(1) rename without copying payload")
	_, err = os.Stat(filepath.Join(diskRootDir, "packs", "work", workPackFileName(branchB.WorkDeltaID, workPackID)))
	require.ErrorIs(t, err, os.ErrNotExist)

	cmtA, err := node.Commit(ctx, diskID, "branch-a", "commit A second")
	require.NoError(t, err)
	require.Positive(t, compareUUID(cmtA.ID, cmtB.ID), "later commit must mint strictly larger UUIDv7 CommitID")

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		wAStart, wAEnd := ds.keys.LayerRangeBounds(branchA.WorkDeltaID)
		wBStart, wBEnd := ds.keys.LayerRangeBounds(branchB.WorkDeltaID)
		cAStart, cAEnd := ds.keys.LayerRangeBounds(cmtA.ID)
		cBStart, cBEnd := ds.keys.LayerRangeBounds(cmtB.ID)
		require.Zero(t, countRangeKeys(t, ds.db, wAStart, wAEnd))
		require.Zero(t, countRangeKeys(t, ds.db, wBStart, wBEnd))
		require.Positive(t, countRangeKeys(t, ds.db, cAStart, cAEnd))
		require.Positive(t, countRangeKeys(t, ds.db, cBStart, cBEnd))

		commits, lErr := ds.ListCommits()
		require.NoError(t, lErr)
		require.GreaterOrEqual(t, len(commits), 3)
		require.Equal(t, cmtA.ID, commits[0].ID)
		require.Equal(t, cmtB.ID, commits[1].ID)
		return nil
	}))

	require.NoError(t, node.DeleteBranch(ctx, diskID, "branch-b"))
	reclaimedCommits, err := node.PruneCommits(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, 1, reclaimedCommits)

	require.NoError(t, node.Close(ctx))

	reopened, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 16 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close(ctx))
	})

	gcStats, err := reopened.RunDiskGC(ctx, diskID, true)
	require.NoError(t, err)
	require.GreaterOrEqual(t, gcStats.PacksDeleted, 1)

	require.NoError(t, reopened.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		gotA, rErr := ds.Read(ctx, "branch-a", fileAIno, 0, len(payloadA))
		require.NoError(t, rErr)
		require.Equal(t, payloadA, gotA)
		return nil
	}))

	_, err = DecodeCommitPageCursor("not-valid-base64!!!")
	require.ErrorIs(t, err, ErrInvalid)
	_, err = DecodeCommitPageCursor(base64.RawURLEncoding.EncodeToString([]byte(`{"cid":"not-a-uuid"}`)))
	require.ErrorIs(t, err, ErrInvalid)
	_, err = DecodeCommitPageCursor(base64.RawURLEncoding.EncodeToString([]byte(`{"cid":"00000000-0000-0000-0000-000000000000"}`)))
	require.ErrorIs(t, err, ErrInvalid)
}
