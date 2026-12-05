package disk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func listPackFilesInSubdir(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	var out []string
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == ".pack" {
			out = append(out, e.Name())
		}
	}
	slices.Sort(out)
	return out
}

type syncJSONLogBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncJSONLogBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncJSONLogBuf) records(t *testing.T) []map[string]any {
	t.Helper()
	b.mu.Lock()
	raw := b.buf.String()
	b.mu.Unlock()

	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &rec))
		out = append(out, rec)
	}
	return out
}

func TestStep6_DualTierPacks_WorkCommitSeparationPurificationAndDeferredWorkUnlink(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	info, err := node.CreateDisk(ctx, "step6-dual-tier", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	workDir := filepath.Join(dataDir, "disks", diskID.String(), "packs", "work")
	commitDir := filepath.Join(dataDir, "disks", diskID.String(), "packs", "commit")

	payload := bytes.Repeat([]byte{0x41}, 128<<10)
	var fileIno uint64
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "seq.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileIno = f.Ino
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, payload)
		return wErr
	}))

	workBeforeCommit := listPackFilesInSubdir(t, workDir)
	commitBeforeCommit := listPackFilesInSubdir(t, commitDir)
	require.Len(t, workBeforeCommit, 1, "active writes must land in packs/work/")
	require.Empty(t, commitBeforeCommit, "uncommitted writes must not create packs/commit/ files")
	_, promotedPackID, parseErr := parseWorkPackName(workBeforeCommit[0])
	require.NoError(t, parseErr)

	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "promote >=95% pack")
	require.NoError(t, err)

	require.Empty(t, listPackFilesInSubdir(t, workDir), "100% live work pack must be O(1) renamed out of packs/work/")
	require.Equal(t, []string{packFileName(promotedPackID)}, listPackFilesInSubdir(t, commitDir), "100% live work pack must keep same PackID in packs/commit/")

	overwritePayload := bytes.Repeat([]byte{0x42}, 64<<10)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		for range 4 {
			if _, wErr := ds.Write(ctx, DefaultBranchName, fileIno, 0, overwritePayload); wErr != nil {
				return wErr
			}
		}
		return nil
	}))
	workBeforeRewrite := listPackFilesInSubdir(t, workDir)
	require.Len(t, workBeforeRewrite, 1)
	oldWorkPackName := workBeforeRewrite[0]

	_, err = node.Commit(ctx, diskID, DefaultBranchName, "rewrite <95% pack")
	require.NoError(t, err)

	workAfterRewrite := listPackFilesInSubdir(t, workDir)
	commitAfterRewrite := listPackFilesInSubdir(t, commitDir)
	require.Contains(t, workAfterRewrite, oldWorkPackName, "replaced <95% work pack must NOT be unlinked inline during Commit")
	require.Len(t, commitAfterRewrite, 2, "rewritten surviving extents must land in a fresh packs/commit/ pack")

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		got, rErr := ds.Read(ctx, DefaultBranchName, fileIno, 0, len(payload))
		if rErr != nil {
			return rErr
		}
		want := append(append([]byte(nil), overwritePayload...), payload[len(overwritePayload):]...)
		require.Equal(t, want, got)
		return nil
	}))

	_, err = node.ForkBranch(ctx, diskID, DefaultBranchName, "ephemeral", uuid.Nil)
	require.NoError(t, err)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, "ephemeral", RootIno, "temp.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		if _, wErr := ds.Write(ctx, "ephemeral", f.Ino, 0, bytes.Repeat([]byte{0x55}, 16<<10)); wErr != nil {
			return wErr
		}
		f2, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "reset-me.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, f2.Ino, 0, bytes.Repeat([]byte{0x66}, 16<<10))
		return wErr
	}))

	workBeforeResetAndDel := listPackFilesInSubdir(t, workDir)
	require.Len(t, workBeforeResetAndDel, 3)

	_, err = node.ResetBranch(ctx, diskID, DefaultBranchName, c1.ID)
	require.NoError(t, err)
	require.Equal(t, workBeforeResetAndDel, listPackFilesInSubdir(t, workDir), "Reset must NOT unlink old packs/work/ files inline")

	require.NoError(t, node.DeleteBranch(ctx, diskID, "ephemeral"))
	require.Equal(t, workBeforeResetAndDel, listPackFilesInSubdir(t, workDir), "DeleteBranch must NOT unlink old packs/work/ files inline")

	gcStats, err := node.RunDiskGC(ctx, diskID, true)
	require.NoError(t, err)
	require.GreaterOrEqual(t, gcStats.PacksDeleted, 3)
	require.Empty(t, listPackFilesInSubdir(t, workDir), "exclusive DiskGC must delete abandoned packs/work/ files")
}

func TestStep6_PerWorkLayerIsolation_WriteFDCapAndConcurrentCommitRenameRead(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	info, err := node.CreateDisk(ctx, "step6-fd-cap", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	const numBranches = 8
	branches := make([]string, numBranches)
	branches[0] = DefaultBranchName
	for i := 1; i < numBranches; i++ {
		name := fmt.Sprintf("b-%d", i)
		branches[i] = name
		_, fErr := node.ForkBranch(ctx, diskID, DefaultBranchName, name, uuid.Nil)
		require.NoError(t, fErr)
	}

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		ds.packs.maxOpenWritePacks = 3

		inos := make([]uint64, numBranches)
		payloads := make([][]byte, numBranches)
		for i, b := range branches {
			f, cErr := ds.Create(ctx, b, RootIno, "isolated.bin", 0o644, 0, 0)
			if cErr != nil {
				return cErr
			}
			inos[i] = f.Ino
			payloads[i] = bytes.Repeat([]byte{byte(0x20 + i)}, 8192)
		}

		for round := range 3 {
			for i, b := range branches {
				if _, wErr := ds.Write(ctx, b, inos[i], int64(round*8192), payloads[i]); wErr != nil {
					return wErr
				}
				require.LessOrEqual(t, ds.packs.OpenWriteFDCount(), 3)
			}
		}

		packOwner := make(map[uuid.UUID]string)
		for i, b := range branches {
			bm, bErr := ds.GetBranch(b)
			if bErr != nil {
				return bErr
			}
			exts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{bm.WorkDeltaID}, inos[i], 3*8192)
			if eErr != nil {
				return eErr
			}
			require.NotEmpty(t, exts)
			for _, ext := range exts {
				if prev, exists := packOwner[ext.Val.PackID]; exists {
					require.Equal(t, b, prev, "work packs must be isolated exclusively per WorkLayerID")
				}
				packOwner[ext.Val.PackID] = b
			}
		}

		stopReaders := make(chan struct{})
		readErrCh := make(chan error, 4)
		var readerWG sync.WaitGroup
		wantAll := bytes.Repeat(payloads[0], 3)
		for range 4 {
			readerWG.Go(func() {
				for {
					select {
					case <-stopReaders:
						return
					default:
						got, rErr := ds.Read(ctx, DefaultBranchName, inos[0], 0, len(wantAll))
						if rErr != nil {
							readErrCh <- rErr
							return
						}
						if !bytes.Equal(got, wantAll) {
							readErrCh <- errors.New("concurrent commit rename payload mismatch")
							return
						}
					}
				}
			})
		}

		for round := range 5 {
			if _, cmtErr := ds.Commit(ctx, DefaultBranchName, fmt.Sprintf("rename-%d", round)); cmtErr != nil {
				close(stopReaders)
				readerWG.Wait()
				return cmtErr
			}
			if _, wErr := ds.Write(ctx, DefaultBranchName, inos[0], 0, wantAll); wErr != nil {
				close(stopReaders)
				readerWG.Wait()
				return wErr
			}
		}

		close(stopReaders)
		readerWG.Wait()
		close(readErrCh)
		for rErr := range readErrCh {
			require.NoError(t, rErr)
		}
		return nil
	}))
}

func TestStep7_VariableExtents_4KiBRandomOverwriteWriteAmp1xAndZeroPackIOHoles(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 16 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	info, err := node.CreateDisk(ctx, "step7-write-amp", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	const (
		fileSize     = 1 << 20
		chunkSize    = 4096
		overwriteOps = 32
	)
	var (
		fileIno          uint64
		physAfterInit    uint64
		physAfterRand    uint64
		physAfterPunch   uint64
		physAfterZero    uint64
		physAfterTrunc   uint64
		usedAfterCommit  uint64
		usedAfterPunch   uint64
		usedAfterTrunc   uint64
		expectedContents = make([]byte, fileSize)
	)
	for i := range expectedContents {
		expectedContents[i] = byte(i*31 + 7)
	}

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		fSeq, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "coalesce.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		for i := range 8 {
			if _, wErr := ds.Write(ctx, DefaultBranchName, fSeq.Ino, int64(i*4096), bytes.Repeat([]byte{byte(i + 1)}, 4096)); wErr != nil {
				return wErr
			}
		}
		bm, bErr := ds.GetBranch(DefaultBranchName)
		if bErr != nil {
			return bErr
		}
		seqExts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{bm.WorkDeltaID}, fSeq.Ino, 8*4096)
		if eErr != nil {
			return eErr
		}
		require.Len(t, seqExts, 1, "contiguous same-pack writes must coalesce into a single extent")
		require.Equal(t, uint32(8*4096), seqExts[0].Val.Length)
		if uErr := ds.Unlink(ctx, DefaultBranchName, RootIno, "coalesce.bin", false); uErr != nil {
			return uErr
		}

		physBaseline := ds.PackPhysicalBytes()
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "rand.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileIno = f.Ino
		if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, expectedContents); wErr != nil {
			return wErr
		}
		physAfterInit = ds.PackPhysicalBytes() - physBaseline

		rng := rand.New(rand.NewPCG(7, 42))
		buf := make([]byte, chunkSize)
		for op := range overwriteOps {
			off := int64(rng.IntN(fileSize/chunkSize)) * chunkSize
			for j := range buf {
				buf[j] = byte(op + j + 1)
			}
			if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, off, buf); wErr != nil {
				return wErr
			}
			copy(expectedContents[off:off+chunkSize], buf)
		}
		physAfterRand = ds.PackPhysicalBytes() - physBaseline

		got, rErr := ds.Read(ctx, DefaultBranchName, f.Ino, 0, fileSize)
		if rErr != nil {
			return rErr
		}
		require.Equal(t, expectedContents, got)
		return nil
	}))

	require.Equal(t, uint64(fileSize), physAfterInit, "initial write must have 1.00x physical write amp")
	require.Equal(t, uint64(fileSize+overwriteOps*chunkSize), physAfterRand, "4KiB random overwrites must have exact 1.00x write amp without 256KiB RMW")

	_, err = node.Commit(ctx, diskID, DefaultBranchName, "base committed")
	require.NoError(t, err)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		usedAfterCommit = ds.UsedBytes()
		physBeforeHoles := ds.PackPhysicalBytes()

		if fErr := ds.Fallocate(ctx, DefaultBranchName, fileIno, 1234, 8192, FallocPunchHole|FallocKeepSize); fErr != nil {
			return fErr
		}
		clear(expectedContents[1234 : 1234+8192])
		physAfterPunch = ds.PackPhysicalBytes()
		usedAfterPunch = ds.UsedBytes()
		require.Equal(t, physBeforeHoles, physAfterPunch, "Fallocate PUNCH_HOLE must perform zero pack IO")
		require.Equal(t, usedAfterCommit, usedAfterPunch, "Fallocate PUNCH_HOLE on committed file must not allocate work bytes")

		if fErr := ds.Fallocate(ctx, DefaultBranchName, fileIno, 20000, 4096, FallocZeroRange|FallocKeepSize); fErr != nil {
			return fErr
		}
		clear(expectedContents[20000 : 20000+4096])
		physAfterZero = ds.PackPhysicalBytes()
		require.Equal(t, physBeforeHoles, physAfterZero, "Fallocate ZERO_RANGE must perform zero pack IO")

		truncSize := uint64(50000)
		if _, sErr := ds.SetAttr(ctx, DefaultBranchName, fileIno, SetAttrReq{Size: &truncSize}); sErr != nil {
			return sErr
		}
		physAfterTrunc = ds.PackPhysicalBytes()
		usedAfterTrunc = ds.UsedBytes()
		require.Equal(t, physBeforeHoles, physAfterTrunc, "SetAttr shrink must perform zero pack IO")
		require.Equal(t, usedAfterCommit, usedAfterTrunc, "SetAttr shrink on committed file must not allocate work bytes")

		growSize := uint64(100000)
		if _, sErr := ds.SetAttr(ctx, DefaultBranchName, fileIno, SetAttrReq{Size: &growSize}); sErr != nil {
			return sErr
		}
		gotGrown, rErr := ds.Read(ctx, DefaultBranchName, fileIno, 0, int(growSize))
		if rErr != nil {
			return rErr
		}
		wantGrown := make([]byte, growSize)
		copy(wantGrown[:truncSize], expectedContents[:truncSize])
		require.Equal(t, wantGrown, gotGrown, "growing after truncate must never resurrect ancestor data")
		return nil
	}))
}

func TestStep7_FSXStyleRandomizedMultiLayerExtents(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)

	info, err := node.CreateDisk(ctx, "step7-fsx", 32<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	const maxFileLen = 64 * 1024
	rng := rand.New(rand.NewPCG(20261129, 0x511ce2))

	var (
		fileIno uint64
		model   []byte
	)

	applyOp := func(ds *DiskStore, branch string, step int) error {
		op := rng.IntN(100)
		switch {
		case op < 55:
			off := rng.IntN(maxFileLen - 1)
			length := 1 + rng.IntN(min(8192, maxFileLen-off))
			data := make([]byte, length)
			fill := byte((step*17 + 3) % 251)
			for i := range data {
				data[i] = fill ^ byte(i)
			}
			if _, wErr := ds.Write(ctx, branch, fileIno, int64(off), data); wErr != nil {
				return wErr
			}
			if off+length > len(model) {
				grown := make([]byte, off+length)
				copy(grown, model)
				model = grown
			}
			copy(model[off:off+length], data)
		case op < 75:
			newSize := uint64(rng.IntN(maxFileLen))
			if _, sErr := ds.SetAttr(ctx, branch, fileIno, SetAttrReq{Size: &newSize}); sErr != nil {
				return sErr
			}
			if int(newSize) < len(model) {
				model = model[:newSize]
			} else if int(newSize) > len(model) {
				grown := make([]byte, newSize)
				copy(grown, model)
				model = grown
			}
		case op < 90:
			if len(model) == 0 {
				return nil
			}
			off := rng.IntN(len(model))
			length := 1 + rng.IntN(min(4096, len(model)-off))
			mode := FallocPunchHole | FallocKeepSize
			if op >= 82 {
				mode = FallocZeroRange | FallocKeepSize
			}
			if fErr := ds.Fallocate(ctx, branch, fileIno, uint64(off), uint64(length), mode); fErr != nil {
				return fErr
			}
			clear(model[off : off+length])
		default:
			if _, cmtErr := ds.Commit(ctx, branch, fmt.Sprintf("fsx-step-%d", step)); cmtErr != nil {
				return cmtErr
			}
		}
		return nil
	}

	verifyModel := func(ds *DiskStore, branch string) error {
		attr, gErr := ds.GetAttr(ctx, branch, fileIno)
		if gErr != nil {
			return gErr
		}
		require.Equal(t, uint64(len(model)), attr.Size)
		if len(model) == 0 {
			return nil
		}
		got, rErr := ds.Read(ctx, branch, fileIno, 0, len(model))
		if rErr != nil {
			return rErr
		}
		require.Equal(t, model, got)
		return nil
	}

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "fsx.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileIno = f.Ino
		for step := range 120 {
			if opErr := applyOp(ds, DefaultBranchName, step); opErr != nil {
				return opErr
			}
			if step%15 == 14 {
				if vErr := verifyModel(ds, DefaultBranchName); vErr != nil {
					return vErr
				}
			}
		}
		return verifyModel(ds, DefaultBranchName)
	}))

	_, err = node.RunDiskGC(ctx, diskID, true)
	require.NoError(t, err)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		return verifyModel(ds, DefaultBranchName)
	}))

	require.NoError(t, node.Close(ctx))

	reopened, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close(ctx))
	})

	require.NoError(t, reopened.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		return verifyModel(ds, DefaultBranchName)
	}))
}

func TestStep8_PoolQuotaStatFS_UnifiedAcrossBranchesAndZeroAncestorScanQuota(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	const quota uint64 = 100 * 4096
	info, err := node.CreateDisk(ctx, "step8-statfs", quota)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f1, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "a.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		if _, wErr := ds.Write(ctx, DefaultBranchName, f1.Ino, 0, bytes.Repeat([]byte{0x11}, 4*4096)); wErr != nil {
			return wErr
		}
		cBase, cmtErr := ds.Commit(ctx, DefaultBranchName, "base")
		if cmtErr != nil {
			return cmtErr
		}
		if _, fErr := ds.Fork(ctx, DefaultBranchName, "feat", uuid.Nil); fErr != nil {
			return fErr
		}
		f2, cErr := ds.Create(ctx, "feat", RootIno, "b.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		if _, wErr := ds.Write(ctx, "feat", f2.Ino, 0, bytes.Repeat([]byte{0x22}, 36*4096)); wErr != nil {
			return wErr
		}

		stMain, sErr := ds.StatFSBranch(ctx, DefaultBranchName)
		if sErr != nil {
			return sErr
		}
		stFeat, sErr := ds.StatFSBranch(ctx, "feat")
		if sErr != nil {
			return sErr
		}
		stDisk, sErr := ds.StatFS(ctx)
		if sErr != nil {
			return sErr
		}

		wantBoth := uint64(40*4096) + entryQuotaBytes("a.bin") + entryQuotaBytes("b.bin")
		require.Equal(t, wantBoth, stDisk.UsedBytes)
		require.Equal(t, stDisk.UsedBytes, stMain.UsedBytes, "StatFSBranch must report unified disk pool UsedBytes")
		require.Equal(t, stDisk.AvailBytes, stMain.AvailBytes, "StatFSBranch must report unified disk pool AvailBytes")
		require.Equal(t, stDisk.UsedBytes, stFeat.UsedBytes)
		require.Equal(t, stDisk.AvailBytes, stFeat.AvailBytes)

		if uErr := ds.Unlink(ctx, DefaultBranchName, RootIno, "a.bin", false); uErr != nil {
			return uErr
		}
		bmAfterUnlink, bErr := ds.GetBranch(DefaultBranchName)
		if bErr != nil {
			return bErr
		}
		require.Zero(t, bmAfterUnlink.WorkOwnedBytes)
		require.Equal(t, wantBoth, ds.UsedBytes(), "unlinking committed file must write tombstone without scanning/releasing ancestor quota")

		if uErr := ds.Unlink(ctx, "feat", RootIno, "b.bin", false); uErr != nil {
			return uErr
		}
		featAfterUnlink, bErr := ds.GetBranch("feat")
		if bErr != nil {
			return bErr
		}
		require.Zero(t, featAfterUnlink.WorkOwnedBytes)
		require.Equal(t, uint64(4*4096)+entryQuotaBytes("a.bin"), ds.UsedBytes(), "unlinking work-layer file must immediately release WorkOwnedBytes")

		if dErr := ds.DeleteBranch(ctx, "feat"); dErr != nil {
			return dErr
		}
		if _, rErr := ds.Reset(ctx, DefaultBranchName, cBase.ParentID); rErr != nil {
			return rErr
		}
		pruned, pErr := ds.PruneCommits(ctx)
		if pErr != nil {
			return pErr
		}
		require.Equal(t, 1, pruned)
		require.Zero(t, ds.UsedBytes(), "committed quota must be released upon PruneCommits")
		return nil
	}))
}

func TestStep9_ColdDiskZeroOpenPreGC_AndAutoIdleGC(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()
	clk := newStepClock(time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC))

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		Now:         clk.Now,
		DiskIdleTTL: 5 * time.Second,
		GCIdleTTL:   10 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	cleanInfo, err := node.CreateDisk(ctx, "clean-cold", 16<<20)
	require.NoError(t, err)
	cleanID := uuid.MustParse(cleanInfo.DiskID)

	dirtyInfo, err := node.CreateDisk(ctx, "dirty-cold", 16<<20)
	require.NoError(t, err)
	dirtyID := uuid.MustParse(dirtyInfo.DiskID)

	require.NoError(t, node.WithDisk(ctx, cleanID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "clean.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte{0x11}, 16<<10))
		return wErr
	}))

	require.NoError(t, node.WithDisk(ctx, dirtyID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "dirty.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		for i := range 5 {
			if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte{byte(0x20 + i)}, 8192)); wErr != nil {
				return wErr
			}
		}
		return nil
	}))

	clk.Advance(6 * time.Second)
	evicted := node.evictIdleDisks(ctx)
	require.Equal(t, 2, evicted)
	require.Zero(t, node.MetricsSnapshot().DisksLoaded)

	clk.Advance(15 * time.Second)
	cleanMarkerBefore, err := scanDiskMarker(node.diskDir(cleanID))
	require.NoError(t, err)
	require.True(t, cleanMarkerBefore.clean)

	cleanStats, err := node.RunDiskGC(ctx, cleanID, false)
	require.NoError(t, err)
	require.True(t, cleanStats.Skipped, "clean cold disk (<30% dead ratio, no garbage) must be skipped by zero-open Pre-GC")
	cleanMarkerAfter, err := scanDiskMarker(node.diskDir(cleanID))
	require.NoError(t, err)
	require.Equal(t, cleanMarkerBefore, cleanMarkerAfter, "zero-open Pre-GC must NOT open Pebble or flip marker for clean cold disk")
	require.Zero(t, node.MetricsSnapshot().DisksLoaded)

	node.runAutoIdleGC(ctx)

	dirtyPacksDir := filepath.Join(dataDir, "disks", dirtyID.String(), "packs")
	require.Eventually(t, func() bool {
		return node.MetricsSnapshot().DisksLoaded == 0 && sumPackDirBytes(dirtyPacksDir) == 8192
	}, 5*time.Second, 10*time.Millisecond, "auto idle GC must compact dirty cold disk to 1.0x live bytes and close it back to DiskClosed")
	require.Zero(t, node.MetricsSnapshot().DisksLoaded)
	require.Equal(t, uint64(8192), sumPackDirBytes(dirtyPacksDir))
}

func TestStep9_ExclusiveGC_BucketSeparationCoalescing1xAndImmutableCommitPacks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)

	info, err := node.CreateDisk(ctx, "step9-exclusive-gc", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	var fileIno uint64
	initialPayload := bytes.Repeat([]byte{0x10}, 64<<10)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "work.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileIno = f.Ino
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, initialPayload)
		return wErr
	}))

	mnt, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	_, err = node.RunDiskGC(ctx, diskID, true)
	require.ErrorIs(t, err, ErrDiskMounted, "RunDiskGC must reject active mounts with ErrDiskMounted")
	require.NoError(t, node.UnmountBranch(ctx, diskID, uuid.MustParse(mnt.Mount.ID)))

	gcHandle, err := node.EnterDiskGC(ctx, diskID)
	require.NoError(t, err)
	err = node.WithDisk(ctx, diskID, func(_ *DiskStore) error { return nil })
	require.ErrorIs(t, err, ErrDiskInGC, "concurrent ops during DiskGC must fail fast with ErrDiskInGC")
	require.NoError(t, gcHandle.Finish(ctx, false))

	wantPayload := slices.Clone(initialPayload)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		for i := range 16 {
			off := int64(i * 4096)
			chunk := bytes.Repeat([]byte{byte(0x30 + i)}, 4096)
			if _, wErr := ds.Write(ctx, DefaultBranchName, fileIno, off, chunk); wErr != nil {
				return wErr
			}
			copy(wantPayload[off:off+4096], chunk)
		}
		return nil
	}))

	workGCStats, err := node.RunDiskGC(ctx, diskID, true)
	require.NoError(t, err)
	require.GreaterOrEqual(t, workGCStats.PacksDeleted, 1)

	workDir := filepath.Join(dataDir, "disks", diskID.String(), "packs", "work")
	commitDir := filepath.Join(dataDir, "disks", diskID.String(), "packs", "commit")
	require.Len(t, listPackFilesInSubdir(t, workDir), 1, "work compaction must keep work extents inside packs/work/")
	require.Empty(t, listPackFilesInSubdir(t, commitDir), "work-only compaction must not write into packs/commit/")

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		require.Equal(t, uint64(len(wantPayload)), ds.PackPhysicalBytes(), "work compaction must coalesce 4KiB overwrites to 1.0x")
		bm, bErr := ds.GetBranch(DefaultBranchName)
		if bErr != nil {
			return bErr
		}
		exts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{bm.WorkDeltaID}, fileIno, uint64(len(wantPayload)))
		if eErr != nil {
			return eErr
		}
		require.Len(t, exts, 1, "coalesced 4KiB overwrites must collapse into a single sequential extent")
		got, rErr := ds.Read(ctx, DefaultBranchName, fileIno, 0, len(wantPayload))
		if rErr != nil {
			return rErr
		}
		require.Equal(t, wantPayload, got)
		return nil
	}))

	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "commit-1")
	require.NoError(t, err)
	c1PackNames := listPackFilesInSubdir(t, commitDir)
	require.Len(t, c1PackNames, 1)
	c1PackPath := filepath.Join(commitDir, c1PackNames[0])
	c1PackBytesBefore, err := os.ReadFile(c1PackPath)
	require.NoError(t, err)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f2, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "commit2.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, f2.Ino, 0, bytes.Repeat([]byte{0x77}, 32<<10))
		return wErr
	}))
	_, err = node.Commit(ctx, diskID, DefaultBranchName, "commit-2-unreachable")
	require.NoError(t, err)
	require.Len(t, listPackFilesInSubdir(t, commitDir), 2)
	_, err = node.ResetBranch(ctx, diskID, DefaultBranchName, c1.ID)
	require.NoError(t, err)

	commitGCStats, err := node.RunDiskGC(ctx, diskID, true)
	require.NoError(t, err)
	require.Equal(t, 1, commitGCStats.CommitsPruned)
	require.Equal(t, 1, commitGCStats.PacksDeleted)
	require.Equal(t, c1PackNames, listPackFilesInSubdir(t, commitDir), "live commit pack must not be rewritten while unreachable commit pack is reaped")
	c1PackBytesAfter, err := os.ReadFile(c1PackPath)
	require.NoError(t, err)
	require.Equal(t, c1PackBytesBefore, c1PackBytesAfter, "live commit pack must remain byte-for-byte immutable across GC")

	require.NoError(t, node.Close(ctx))

	reopened, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close(ctx))
	})

	require.NoError(t, reopened.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		got, rErr := ds.Read(ctx, DefaultBranchName, fileIno, 0, len(wantPayload))
		if rErr != nil {
			return rErr
		}
		require.Equal(t, wantPayload, got)
		return nil
	}))
}

func TestStep10_PackBarrierFS_BackgroundFlushDataBeforeWALAndRestartRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:           dataDir,
		MaxPackSize:       4 << 20,
		MemTableSizeBytes: 256 << 10,
	})
	require.NoError(t, err)

	info, err := node.CreateDisk(ctx, "step10-barrier", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	var (
		fileIno       uint64
		firstPackID   uuid.UUID
		packSyncCalls atomic.Int32
	)
	payload := bytes.Repeat([]byte{0xab}, 64<<10)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		ds.packs.syncFileHook = func(_ uuid.UUID) error {
			packSyncCalls.Add(1)
			return nil
		}

		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "flush.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileIno = f.Ino
		if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, payload); wErr != nil {
			return wErr
		}

		require.True(t, ds.packs.hasDirty(), "unflushed NoSync write must leave work pack dirty")
		require.Zero(t, packSyncCalls.Load(), "normal NoSync write must not sync pack before flush")

		bm, bErr := ds.GetBranch(DefaultBranchName)
		if bErr != nil {
			return bErr
		}
		exts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{bm.WorkDeltaID}, f.Ino, uint64(len(payload)))
		if eErr != nil {
			return eErr
		}
		require.Len(t, exts, 1)
		firstPackID = exts[0].Val.PackID

		require.NoError(t, ds.db.Flush(), "Pebble flush must trigger packBarrierFS before syncing SST/MANIFEST")
		require.GreaterOrEqual(t, packSyncCalls.Load(), int32(1), "packBarrierFS must sync dirty packs on Pebble flush")
		require.False(t, ds.packs.hasDirty(), "dirty packs must be synced clean after Pebble flush")
		return nil
	}))

	require.NoError(t, node.Close(ctx))

	workTmp := filepath.Join(dataDir, "disks", diskID.String(), "packs", "work", "99999999999999999999.pack.tmp")
	commitTmp := filepath.Join(dataDir, "disks", diskID.String(), "packs", "commit", "88888888888888888888.pack.tmp")
	require.NoError(t, os.WriteFile(workTmp, []byte("partial"), 0o600))
	require.NoError(t, os.WriteFile(commitTmp, []byte("partial"), 0o600))

	reopened, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close(ctx))
	})

	require.NoError(t, reopened.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, statErr := os.Stat(workTmp)
		require.ErrorIs(t, statErr, os.ErrNotExist, "restart must remove interrupted work .tmp files")
		_, statErr = os.Stat(commitTmp)
		require.ErrorIs(t, statErr, os.ErrNotExist, "restart must remove interrupted commit .tmp files")

		got, rErr := ds.Read(ctx, DefaultBranchName, fileIno, 0, len(payload))
		if rErr != nil {
			return rErr
		}
		require.Equal(t, payload, got)

		f2, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "after-restart.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		if _, wErr := ds.Write(ctx, DefaultBranchName, f2.Ino, 0, bytes.Repeat([]byte{0xcd}, 4096)); wErr != nil {
			return wErr
		}
		bm, bErr := ds.GetBranch(DefaultBranchName)
		if bErr != nil {
			return bErr
		}
		exts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{bm.WorkDeltaID}, f2.Ino, 4096)
		if eErr != nil {
			return eErr
		}
		require.Len(t, exts, 1)
		require.Positive(t, compareUUID(exts[0].Val.PackID, firstPackID), "restart must never append to recovered pack files")
		return nil
	}))
}

func TestStep10_SyncErrLatch_SingleSlogError_BackgroundError_Metrics_BackoffAndPromptClose(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	logBuf := &syncJSONLogBuf{}
	logger := slog.New(slog.NewJSONHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	node, err := OpenNode(NodeOptions{
		DataDir:           dataDir,
		MaxPackSize:       4 << 20,
		MemTableSizeBytes: 256 << 10,
		Logger:            logger,
	})
	require.NoError(t, err)

	info, err := node.CreateDisk(ctx, "step10-latch-obs", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	injectedErr := errors.New("injected nvme EIO on pack sync")
	var dsRef *DiskStore

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		dsRef = ds
		ds.syncBarrierBackoff.Store(int64(100 * time.Millisecond))

		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "ioerr.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte{0xee}, 8192)); wErr != nil {
			return wErr
		}

		ds.packs.syncFileHook = func(_ uuid.UUID) error {
			return injectedErr
		}

		flushDone, asyncErr := ds.db.AsyncFlush()
		require.NoError(t, asyncErr)
		require.Eventually(t, func() bool {
			return ds.latchedSyncErr() != nil && ds.bgErrCount.Load() >= 1
		}, 3*time.Second, 10*time.Millisecond, "Pebble background flush must abort on pack sync IO error, latch syncErr, and fire BackgroundError")
		select {
		case <-flushDone:
			t.Fatal("flush must not succeed when pack sync barrier fails")
		default:
		}
		require.ErrorIs(t, ds.latchedSyncErr(), injectedErr)
		require.ErrorIs(t, ds.Fsync(ctx, DefaultBranchName, f.Ino), injectedErr)
		return nil
	}))

	snapBeforeClose := node.MetricsSnapshot()
	require.Equal(t, 1, snapBeforeClose.SyncLatchedDisks)
	require.GreaterOrEqual(t, snapBeforeClose.PackSyncErrorsTotal, uint64(1))
	require.GreaterOrEqual(t, dsRef.bgErrCount.Load(), uint64(1), "Pebble BackgroundError listener must observe flush failure")

	recs := logBuf.records(t)
	var latchLogCount int
	var bgErrLogCount int
	for _, rec := range recs {
		msg, _ := rec["msg"].(string)
		switch msg {
		case "disk pack sync error latched":
			latchLogCount++
			require.Equal(t, diskID.String(), rec["disk_id"])
			require.NotEmpty(t, rec["source"])
			require.Contains(t, rec["error"], injectedErr.Error())
		case "pebble background error":
			bgErrLogCount++
			require.Equal(t, diskID.String(), rec["disk_id"])
		}
	}
	require.Equal(t, 1, latchLogCount, "first latchSyncErr CAS transition must emit exactly one structured slog.Error")
	require.GreaterOrEqual(t, bgErrLogCount, 1)

	dsRef.syncBarrierBackoff.Store(int64(5 * time.Second))
	barrierDone := make(chan error, 1)
	go func() {
		barrierDone <- dsRef.syncPacksForBarrierFromVFS("pebble_sst_sync")
	}()

	time.Sleep(40 * time.Millisecond)
	select {
	case earlyErr := <-barrierDone:
		t.Fatalf("latched packBarrierFS retry must throttle with backoff instead of tight spinning (got %v)", earlyErr)
	default:
	}

	closeStart := time.Now()
	require.NoError(t, node.Close(ctx))
	require.Less(t, time.Since(closeStart), 2*time.Second, "NodeStore.Close must interrupt latched backoff and exit promptly")

	select {
	case bErr := <-barrierDone:
		require.ErrorIs(t, bErr, injectedErr)
	case <-time.After(time.Second):
		t.Fatal("blocked backoff barrier did not wake up on disk close")
	}

	snapAfterClose := node.MetricsSnapshot()
	require.Zero(t, snapAfterClose.SyncLatchedDisks, "closed latched disk must no longer count in SyncLatchedDisks gauge")
	require.GreaterOrEqual(t, snapAfterClose.PackSyncErrorsTotal, snapBeforeClose.PackSyncErrorsTotal, "PackSyncErrorsTotal counter must remain monotonic across disk close")
}

func TestStep10_WALSyncBarrierFailureDuringLogData_ReturnsLatchedErrAndDoesNotAdvanceSyncedGen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("SyncWAL_Fsync", func(t *testing.T) {
		t.Parallel()
		node, err := OpenNode(NodeOptions{
			DataDir:     t.TempDir(),
			MaxPackSize: 4 << 20,
		})
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, node.Close(ctx))
		})

		info, err := node.CreateDisk(ctx, "step10-wal-barrier-syncwal", 16<<20)
		require.NoError(t, err)
		diskID := uuid.MustParse(info.DiskID)

		injectedErr := errors.New("injected pack sync EIO during pebble_wal_sync")
		require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
			f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "f.bin", 0o644, 0, 0)
			if cErr != nil {
				return cErr
			}
			if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte{0x11}, 4096)); wErr != nil {
				return wErr
			}

			syncedBefore := ds.walSyncedGen.Load()
			armed := false
			ds.walCommitHook = func(isSync bool) {
				if !isSync || armed {
					return
				}
				armed = true
				workID, idErr := nextMonotonicUUIDv7()
				require.NoError(t, idErr)
				_, appErr := ds.packs.AppendWork(ctx, workID, [][]byte{bytes.Repeat([]byte{0x22}, 4096)})
				require.NoError(t, appErr)
				ds.packs.syncFileHook = func(_ uuid.UUID) error {
					return injectedErr
				}
			}

			fsyncErr := ds.Fsync(ctx, DefaultBranchName, f.Ino)
			require.ErrorIs(t, fsyncErr, injectedErr, "Fsync/SyncWAL must return latched pack sync IO error when pebble_wal_sync barrier fails")
			require.Equal(t, syncedBefore, ds.walSyncedGen.Load(), "walSyncedGen must not advance when pebble_wal_sync barrier aborts WAL sync")
			require.ErrorIs(t, ds.latchedSyncErr(), injectedErr)
			return nil
		}))
	})

	t.Run("runWithSyncBarrier_Commit", func(t *testing.T) {
		t.Parallel()
		node, err := OpenNode(NodeOptions{
			DataDir:     t.TempDir(),
			MaxPackSize: 4 << 20,
		})
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, node.Close(ctx))
		})

		info, err := node.CreateDisk(ctx, "step10-wal-barrier-commit", 16<<20)
		require.NoError(t, err)
		diskID := uuid.MustParse(info.DiskID)

		injectedErr := errors.New("injected pack sync EIO during runWithSyncBarrier")
		require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
			f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "c.bin", 0o644, 0, 0)
			if cErr != nil {
				return cErr
			}
			if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte{0x33}, 4096)); wErr != nil {
				return wErr
			}

			syncedBefore := ds.walSyncedGen.Load()
			armed := false
			ds.walCommitHook = func(isSync bool) {
				if !isSync || armed {
					return
				}
				armed = true
				workID, idErr := nextMonotonicUUIDv7()
				require.NoError(t, idErr)
				_, appErr := ds.packs.AppendWork(ctx, workID, [][]byte{bytes.Repeat([]byte{0x44}, 4096)})
				require.NoError(t, appErr)
				ds.packs.syncFileHook = func(_ uuid.UUID) error {
					return injectedErr
				}
			}

			_, commitErr := ds.Commit(ctx, DefaultBranchName, "aborted-during-wal-sync")
			require.ErrorIs(t, commitErr, injectedErr, "Commit/runWithSyncBarrier must return latched pack sync IO error when pebble_wal_sync barrier fails")
			require.Equal(t, syncedBefore, ds.walSyncedGen.Load(), "walSyncedGen must not advance when runWithSyncBarrier pebble_wal_sync aborts")
			require.ErrorIs(t, ds.latchedSyncErr(), injectedErr)
			return nil
		}))
	})

	t.Run("closeDiskLocked_LatchedDuringClose", func(t *testing.T) {
		t.Parallel()
		dataDir := t.TempDir()
		node, err := OpenNode(NodeOptions{
			DataDir:     dataDir,
			MaxPackSize: 4 << 20,
		})
		require.NoError(t, err)

		info, err := node.CreateDisk(ctx, "step10-wal-barrier-close", 16<<20)
		require.NoError(t, err)
		diskID := uuid.MustParse(info.DiskID)

		injectedErr := errors.New("injected pack sync EIO during close LogData")
		require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
			f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "close.bin", 0o644, 0, 0)
			if cErr != nil {
				return cErr
			}
			if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte{0x55}, 4096)); wErr != nil {
				return wErr
			}

			ds.walCommitHook = func(isSync bool) {
				if !isSync {
					return
				}
				ds.latchSyncErr("close_wal_sync", injectedErr)
			}
			return nil
		}))

		closeErr := node.Close(ctx)
		require.ErrorIs(t, closeErr, injectedErr, "closeDiskLocked must propagate syncErr latched during LogData")

		marker, err := scanDiskMarker(filepath.Join(dataDir, "disks", diskID.String()))
		require.NoError(t, err)
		require.False(t, marker.clean, "closeDiskLocked must not flip clean disk marker when syncErr latches during LogData")
	})
}
