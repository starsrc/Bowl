package disk

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStep25_WriteWithOptions_WriteCachePreservesTimestamps(t *testing.T) {
	curTime := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	td, err := openTestDisk(testDiskOptions{
		Dir:  t.TempDir(),
		Name: "writecache-ts",
		Now:  func() time.Time { return curTime },
	})
	require.NoError(t, err)
	defer func() { _ = td.Close() }()

	ctx := context.Background()
	f, err := td.Create(ctx, DefaultBranchName, RootIno, "f.bin", 0o644, 1000, 1000)
	require.NoError(t, err)
	origMtime := f.Mtime
	origCtime := f.Ctime

	curTime = curTime.Add(5 * time.Minute)
	n, afterCache, err := td.WriteWithOptions(ctx, DefaultBranchName, f.Ino, 0, []byte("cached-payload"), WriteOptions{
		WriteCache: true,
	})
	require.NoError(t, err)
	require.Equal(t, 14, n)
	require.Equal(t, uint64(14), afterCache.Size)
	require.Equal(t, origMtime, afterCache.Mtime)
	require.Equal(t, origCtime, afterCache.Ctime)

	gotAttr, err := td.GetAttr(ctx, DefaultBranchName, f.Ino)
	require.NoError(t, err)
	require.Equal(t, origMtime, gotAttr.Mtime)
	require.Equal(t, origCtime, gotAttr.Ctime)
	require.Equal(t, uint64(14), gotAttr.Size)

	curTime = curTime.Add(2 * time.Minute)
	_, afterDirect, err := td.WriteWithOptions(ctx, DefaultBranchName, f.Ino, 14, []byte("!"), WriteOptions{
		WriteCache: false,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(15), afterDirect.Size)
	require.Equal(t, curTime.UnixNano(), afterDirect.Mtime)
	require.Equal(t, curTime.UnixNano(), afterDirect.Ctime)
}

func TestStep25_WriteWithOptions_ExplicitKillPriv(t *testing.T) {
	td, err := openTestDisk(testDiskOptions{
		Dir:  t.TempDir(),
		Name: "write-killpriv",
	})
	require.NoError(t, err)
	defer func() { _ = td.Close() }()

	ctx := context.Background()
	privMode := ModeSetUID | ModeSetGID | 0o755
	f, err := td.Create(ctx, DefaultBranchName, RootIno, "suid.bin", privMode, 0, 0)
	require.NoError(t, err)
	require.NoError(t, td.SetXattr(ctx, DefaultBranchName, f.Ino, "security.capability", []byte{1, 2, 3, 4}, 0))

	_, preserved, err := td.WriteWithOptions(ctx, DefaultBranchName, f.Ino, 0, []byte("keep"), WriteOptions{
		ExplicitKillPriv: true,
		KillSUIDGID:      false,
	})
	require.NoError(t, err)
	require.Equal(t, ModeSetUID|ModeSetGID, preserved.Mode&(ModeSetUID|ModeSetGID))
	capVal, err := td.GetXattr(ctx, DefaultBranchName, f.Ino, "security.capability")
	require.NoError(t, err)
	require.Equal(t, []byte{1, 2, 3, 4}, capVal)

	_, killed, err := td.WriteWithOptions(ctx, DefaultBranchName, f.Ino, 4, []byte("drop"), WriteOptions{
		ExplicitKillPriv: true,
		KillSUIDGID:      true,
	})
	require.NoError(t, err)
	require.Zero(t, killed.Mode&(ModeSetUID|ModeSetGID))
	_, err = td.GetXattr(ctx, DefaultBranchName, f.Ino, "security.capability")
	require.ErrorIs(t, err, ErrNoData)

	_, err = td.SetAttr(ctx, DefaultBranchName, f.Ino, SetAttrReq{Mode: &privMode})
	require.NoError(t, err)
	require.NoError(t, td.SetXattr(ctx, DefaultBranchName, f.Ino, "security.capability", []byte{5, 6}, 0))
	_, legacy, err := td.WriteWithAttr(ctx, DefaultBranchName, f.Ino, 8, []byte("old"))
	require.NoError(t, err)
	require.Zero(t, legacy.Mode&(ModeSetUID|ModeSetGID))
	_, err = td.GetXattr(ctx, DefaultBranchName, f.Ino, "security.capability")
	require.ErrorIs(t, err, ErrNoData)
}

func TestStep25_WriteWithOptions_AppendAtomic(t *testing.T) {
	td, err := openTestDisk(testDiskOptions{
		Dir:  t.TempDir(),
		Name: "write-append",
	})
	require.NoError(t, err)
	defer func() { _ = td.Close() }()

	ctx := context.Background()
	f, err := td.Create(ctx, DefaultBranchName, RootIno, "log.txt", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = td.Write(ctx, DefaultBranchName, f.Ino, 0, []byte("head:"))
	require.NoError(t, err)

	appendFlag := FlagAppend
	_, err = td.SetAttr(ctx, DefaultBranchName, f.Ino, SetAttrReq{Flags: &appendFlag})
	require.NoError(t, err)

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := fmt.Appendf(nil, "[%02d]", id)
			_, _, wErr := td.WriteWithOptions(ctx, DefaultBranchName, f.Ino, 0, payload, WriteOptions{
				Append: true,
			})
			if wErr != nil {
				errs <- wErr
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for wErr := range errs {
		require.NoError(t, wErr)
	}

	got, err := td.Read(ctx, DefaultBranchName, f.Ino, 0, 1024)
	require.NoError(t, err)
	require.Len(t, got, 5+workers*4)
	require.Equal(t, "head:", string(got[:5]))
	seen := make(map[string]bool, workers)
	for i := range workers {
		chunk := string(got[5+i*4 : 5+(i+1)*4])
		seen[chunk] = true
	}
	require.Len(t, seen, workers)
}

func TestStep25_SetAttrReq_CtimeAndExplicitKillPriv(t *testing.T) {
	curTime := time.Date(2026, 4, 2, 12, 0, 0, 0, time.UTC)
	td, err := openTestDisk(testDiskOptions{
		Dir:  t.TempDir(),
		Name: "setattr-ctime-killpriv",
		Now:  func() time.Time { return curTime },
	})
	require.NoError(t, err)
	defer func() { _ = td.Close() }()

	ctx := context.Background()
	privMode := ModeSetUID | ModeSetGID | 0o755
	f, err := td.Create(ctx, DefaultBranchName, RootIno, "target", privMode, 0, 0)
	require.NoError(t, err)
	_, _, err = td.WriteWithOptions(ctx, DefaultBranchName, f.Ino, 0, []byte("abcdef"), WriteOptions{
		ExplicitKillPriv: true,
		KillSUIDGID:      false,
	})
	require.NoError(t, err)
	require.NoError(t, td.SetXattr(ctx, DefaultBranchName, f.Ino, "security.capability", []byte{9, 8}, 0))

	explicitCtime := time.Date(2025, 1, 15, 8, 30, 0, 123456789, time.UTC).UnixNano()
	updated, err := td.SetAttr(ctx, DefaultBranchName, f.Ino, SetAttrReq{
		Ctime:            &explicitCtime,
		ExplicitKillPriv: true,
		KillSUIDGID:      false,
	})
	require.NoError(t, err)
	require.Equal(t, explicitCtime, updated.Ctime)

	_, err = td.SetAttr(ctx, DefaultBranchName, f.Ino, SetAttrReq{
		Ctime:    &explicitCtime,
		CtimeNow: true,
	})
	require.ErrorIs(t, err, ErrInvalid)

	curTime = curTime.Add(10 * time.Second)
	newSize := uint64(3)
	kept, err := td.SetAttr(ctx, DefaultBranchName, f.Ino, SetAttrReq{
		Size:             &newSize,
		ExplicitKillPriv: true,
		KillSUIDGID:      false,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(3), kept.Size)
	require.Equal(t, curTime.UnixNano(), kept.Ctime)
	require.Equal(t, ModeSetUID|ModeSetGID, kept.Mode&(ModeSetUID|ModeSetGID))
	capVal, err := td.GetXattr(ctx, DefaultBranchName, f.Ino, "security.capability")
	require.NoError(t, err)
	require.Equal(t, []byte{9, 8}, capVal)

	smallerSize := uint64(1)
	stripped, err := td.SetAttr(ctx, DefaultBranchName, f.Ino, SetAttrReq{
		Size:             &smallerSize,
		ExplicitKillPriv: true,
		KillSUIDGID:      true,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), stripped.Size)
	require.Zero(t, stripped.Mode&(ModeSetUID|ModeSetGID))
	_, err = td.GetXattr(ctx, DefaultBranchName, f.Ino, "security.capability")
	require.ErrorIs(t, err, ErrNoData)
}

func TestStep25_ReadDirPlusAfter_MultiLayerSeekGEAndBudget(t *testing.T) {
	td, err := openTestDisk(testDiskOptions{
		Dir:  t.TempDir(),
		Name: "readdir-seekge",
	})
	require.NoError(t, err)
	defer func() { _ = td.Close() }()

	ctx := context.Background()
	dir, err := td.Mkdir(ctx, DefaultBranchName, RootIno, "bigdir", 0o755, 0, 0)
	require.NoError(t, err)

	const (
		commitLayers = 8
		perLayer     = 250
	)
	expected := make(map[string]uint64, commitLayers*perLayer)
	for layer := range commitLayers {
		for j := range perLayer {
			idx := layer*perLayer + j
			name := fmt.Sprintf("f-%04d", idx)
			f, cErr := td.Create(ctx, DefaultBranchName, dir.Ino, name, 0o644, 0, 0)
			require.NoError(t, cErr)
			expected[name] = f.Ino
		}
		_, err = td.Commit(ctx, DefaultBranchName, fmt.Sprintf("layer-%d", layer))
		require.NoError(t, err)
	}

	require.NoError(t, td.Unlink(ctx, DefaultBranchName, dir.Ino, "f-0005", false))
	delete(expected, "f-0005")
	require.NoError(t, td.Unlink(ctx, DefaultBranchName, dir.Ino, "f-1000", false))
	delete(expected, "f-1000")

	require.NoError(t, td.Unlink(ctx, DefaultBranchName, dir.Ino, "f-0500", false))
	recreated, err := td.Create(ctx, DefaultBranchName, dir.Ino, "f-0500", 0o600, 0, 0)
	require.NoError(t, err)
	expected["f-0500"] = recreated.Ino

	_, err = td.ReadDirPlusAfter(ctx, DefaultBranchName, dir.Ino, "", 0)
	require.ErrorIs(t, err, ErrInvalid)

	_, err = td.ReadDirPlusAfter(ctx, DefaultBranchName, recreated.Ino, "", 16)
	require.ErrorIs(t, err, ErrNotDir)

	clampedPage, err := td.ReadDirPlusAfter(ctx, DefaultBranchName, dir.Ino, "", 1024)
	require.NoError(t, err)
	require.Len(t, clampedPage, 512)

	start := time.Now()
	var collected []DirEntryPlus
	cursor := ""
	for {
		page, rErr := td.ReadDirPlusAfter(ctx, DefaultBranchName, dir.Ino, cursor, 512)
		require.NoError(t, rErr)
		require.LessOrEqual(t, len(page), 512)
		if len(page) == 0 {
			break
		}
		collected = append(collected, page...)
		cursor = page[len(page)-1].Name
		if len(page) < 512 {
			break
		}
	}
	elapsed := time.Since(start)
	t.Logf("ReadDirPlusAfter 2000 entries across %d layers took %v", commitLayers+1, elapsed)

	require.Len(t, collected, len(expected))
	for i, ent := range collected {
		if i > 0 {
			require.Less(t, collected[i-1].Name, ent.Name)
		}
		wantIno, ok := expected[ent.Name]
		require.True(t, ok, "unexpected entry %q", ent.Name)
		require.Equal(t, wantIno, ent.Ino)
		require.Equal(t, wantIno, ent.Inode.Ino)
		if ent.Name == "f-0500" {
			require.Equal(t, ModeRegular|0o600, ent.Inode.Mode)
		}
	}
	budget := 10 * time.Millisecond
	if raceDetectorEnabled {
		budget = 50 * time.Millisecond
	}
	require.LessOrEqual(t, elapsed, budget)

	metrics := td.db.Metrics()
	require.Zero(t, metrics.TableIters)
	require.Zero(t, metrics.Snapshots.Count)
}
