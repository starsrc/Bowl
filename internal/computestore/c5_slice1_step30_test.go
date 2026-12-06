package computestore_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
)

func TestC5Step30_Store_GivenOwnsDiskFlagsAndPreExecUblkDevID_WhenUpdatedAndReopened_ThenPersistsDurably(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")
	rootfsID := uuid.MustParse("11111111-1111-7111-8111-111111111111")
	wsID := uuid.MustParse("22222222-2222-7222-8222-222222222222")

	st, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 30000,
		UIDPoolEnd:   30010,
	})
	require.NoError(t, err)

	rec, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:         "sb-preexec",
		RootFSDiskID:      rootfsID,
		RootFSBranch:      "main",
		WorkspaceDiskID:   wsID,
		WorkspaceBranch:   "main",
		OwnsRootFSDisk:    true,
		OwnsWorkspaceDisk: false,
	})
	require.NoError(t, err)
	require.True(t, rec.OwnsRootFSDisk)
	require.False(t, rec.OwnsWorkspaceDisk)
	require.Nil(t, rec.UblkDevID)

	updated, err := st.UpdateSpawnResources(ctx, rec.SandboxInstanceUID, computestore.SpawnResourcesUpdate{
		CgroupPath:   "bowl/sb-preexec",
		ChrootDir:    "/var/lib/bowl/jailer/firecracker/sb-preexec",
		UblkDevID:    new(int32(7)),
		VsockUDSPath: "/var/lib/bowl/jailer/firecracker/sb-preexec/root/v.sock",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.StateSpawning, updated.State)
	require.NotNil(t, updated.UblkDevID)
	require.Equal(t, int32(7), *updated.UblkDevID)
	require.Equal(t, "bowl/sb-preexec", updated.CgroupPath)
	require.Equal(t, "/var/lib/bowl/jailer/firecracker/sb-preexec", updated.ChrootDir)
	require.Equal(t, "/var/lib/bowl/jailer/firecracker/sb-preexec/root/v.sock", updated.VsockUDSPath)

	rec2, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-conflict",
	})
	require.NoError(t, err)
	_, err = st.UpdateSpawnResources(ctx, rec2.SandboxInstanceUID, computestore.SpawnResourcesUpdate{
		UblkDevID: new(int32(7)),
	})
	require.ErrorIs(t, err, computestore.ErrUblkDevIDInUse)
	require.NoError(t, st.Release(ctx, rec2.SandboxInstanceUID))

	require.NoError(t, st.Close())

	reopened := openTestStore(t, dir, 30000, 30010)
	require.True(t, reopened.NeedsReconciliation())
	orphans := reopened.PendingOrphans()
	require.Len(t, orphans, 1)
	require.Equal(t, rec.SandboxInstanceUID, orphans[0].SandboxInstanceUID)
	require.True(t, orphans[0].OwnsRootFSDisk)
	require.False(t, orphans[0].OwnsWorkspaceDisk)
	require.NotNil(t, orphans[0].UblkDevID)
	require.Equal(t, int32(7), *orphans[0].UblkDevID)
	require.Equal(t, "bowl/sb-preexec", orphans[0].CgroupPath)
}

func TestC5Step30_OSOrphanCleaner_GivenCgroupChrootAndUblkDevID_WhenCleaned_ThenRunsUblkAfterCgroupAndChroot(t *testing.T) {
	root := t.TempDir()
	cgroupRoot := filepath.Join(root, "cgroup")
	chrootBase := filepath.Join(root, "jailer")

	cgroupDir := filepath.Join(cgroupRoot, "bowl", "sb-ublk")
	require.NoError(t, os.MkdirAll(cgroupDir, 0o755))
	killFIFO := filepath.Join(cgroupDir, "cgroup.kill")
	require.NoError(t, syscall.Mkfifo(killFIFO, 0o600))
	procsFile := filepath.Join(cgroupDir, "cgroup.procs")
	require.NoError(t, os.WriteFile(procsFile, []byte("5150\n"), 0o600))

	go func() {
		f, openErr := os.OpenFile(killFIFO, os.O_RDONLY, 0)
		if openErr != nil {
			return
		}
		_, _ = io.ReadAll(f)
		_ = f.Close()
		_ = os.Remove(killFIFO)
		_ = os.Remove(procsFile)
	}()

	chrootDir := filepath.Join(chrootBase, "sb-ublk")
	require.NoError(t, os.MkdirAll(filepath.Join(chrootDir, "root"), 0o755))

	var cleanedDevs []int32
	var cgroupGoneAtUblk, chrootGoneAtUblk bool
	cleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		CgroupRoot:           cgroupRoot,
		AllowedChrootBaseDir: chrootBase,
		UblkCleaner: func(_ context.Context, devID int32) error {
			_, cgErr := os.Lstat(cgroupDir)
			_, chErr := os.Lstat(chrootDir)
			cgroupGoneAtUblk = errors.Is(cgErr, os.ErrNotExist)
			chrootGoneAtUblk = errors.Is(chErr, os.ErrNotExist)
			cleanedDevs = append(cleanedDevs, devID)
			return nil
		},
	})

	err := cleaner.CleanOrphan(context.Background(), computestore.SandboxRecord{
		SandboxID:  "sb-ublk",
		CgroupPath: "bowl/sb-ublk",
		ChrootDir:  chrootDir,
		UblkDevID:  new(int32(11)),
	})
	require.NoError(t, err)
	require.Equal(t, []int32{11}, cleanedDevs)
	require.True(t, cgroupGoneAtUblk)
	require.True(t, chrootGoneAtUblk)
}

func TestC5Step30_OSOrphanCleaner_GivenStuckCgroupOrFailingUblk_ThenPreservesOrderAndHoldsOrphan(t *testing.T) {
	root := t.TempDir()
	cgroupRoot := filepath.Join(root, "cgroup")
	chrootBase := filepath.Join(root, "jailer")

	cgroupDir := filepath.Join(cgroupRoot, "bowl", "sb-stuck-ublk")
	require.NoError(t, os.MkdirAll(cgroupDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(cgroupDir, "cgroup.kill"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(cgroupDir, "cgroup.procs"), []byte("8888\n"), 0o600))

	chrootDir := filepath.Join(chrootBase, "sb-stuck-ublk")
	require.NoError(t, os.MkdirAll(chrootDir, 0o755))

	ublkCalled := false
	cleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		CgroupRoot:           cgroupRoot,
		AllowedChrootBaseDir: chrootBase,
		VerifyTimeout:        40 * time.Millisecond,
		VerifyPollInterval:   10 * time.Millisecond,
		UblkCleaner: func(_ context.Context, _ int32) error {
			ublkCalled = true
			return nil
		},
	})

	err := cleaner.CleanOrphan(context.Background(), computestore.SandboxRecord{
		SandboxID:  "sb-stuck-ublk",
		CgroupPath: "bowl/sb-stuck-ublk",
		ChrootDir:  chrootDir,
		UblkDevID:  new(int32(9)),
	})
	require.Error(t, err)
	require.False(t, ublkCalled, "ublk cleaner must never run when cgroup kill/empty fails")

	failUblk := errors.New("ublk del_dev failed")
	failingCleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		CgroupRoot:           cgroupRoot,
		AllowedChrootBaseDir: chrootBase,
		UblkCleaner: func(_ context.Context, _ int32) error {
			return failUblk
		},
	})

	err = failingCleaner.CleanOrphan(context.Background(), computestore.SandboxRecord{
		SandboxID: "sb-ublk-fail",
		UblkDevID: new(int32(12)),
	})
	require.ErrorIs(t, err, failUblk)
}
