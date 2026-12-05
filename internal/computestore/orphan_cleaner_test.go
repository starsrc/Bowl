package computestore_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
)

func TestC4Step23_OSOrphanCleaner_GivenCgroupAndChroot_WhenCleaned_ThenKillsCgroupPurgesChrootAndVerifiesGone(t *testing.T) {
	root := t.TempDir()
	cgroupRoot := filepath.Join(root, "cgroup")
	chrootBase := filepath.Join(root, "jailer")

	cgroupDir := filepath.Join(cgroupRoot, "bowl", "sb-1")
	require.NoError(t, os.MkdirAll(cgroupDir, 0o755))

	killFIFO := filepath.Join(cgroupDir, "cgroup.kill")
	require.NoError(t, syscall.Mkfifo(killFIFO, 0o600))

	procsFile := filepath.Join(cgroupDir, "cgroup.procs")
	require.NoError(t, os.WriteFile(procsFile, []byte("4242\n"), 0o600))

	chrootDir := filepath.Join(chrootBase, "sb-1")
	nestedRODir := filepath.Join(chrootDir, "root", "dev")
	require.NoError(t, os.MkdirAll(nestedRODir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(nestedRODir, "ublkb0"), []byte("node"), 0o600))
	require.NoError(t, os.Chmod(nestedRODir, 0o500))

	killObserved := make(chan string, 1)
	go func() {
		f, err := os.OpenFile(killFIFO, os.O_RDONLY, 0)
		if err != nil {
			killObserved <- "open_err:" + err.Error()
			return
		}
		data, _ := io.ReadAll(f)
		_ = f.Close()
		_ = os.Remove(killFIFO)
		_ = os.Remove(procsFile)
		killObserved <- string(data)
	}()

	cleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		CgroupRoot:           cgroupRoot,
		AllowedChrootBaseDir: chrootBase,
		VerifyTimeout:        2 * time.Second,
		VerifyPollInterval:   10 * time.Millisecond,
	})

	err := cleaner.CleanOrphan(context.Background(), computestore.SandboxRecord{
		SandboxID:  "sb-1",
		CgroupPath: "bowl/sb-1",
		ChrootDir:  chrootDir,
	})
	require.NoError(t, err)
	select {
	case got := <-killObserved:
		require.Equal(t, "1", got)
	case <-time.After(time.Second):
		require.Fail(t, "timed out waiting for cgroup.kill write")
	}

	_, err = os.Lstat(cgroupDir)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Lstat(chrootDir)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestC4Step23_OSOrphanCleaner_GivenLiveProcsRemainingInCgroup_ThenReturnsErrorAndPreservesChroot(t *testing.T) {
	root := t.TempDir()
	cgroupRoot := filepath.Join(root, "cgroup")
	chrootBase := filepath.Join(root, "jailer")

	cgroupDir := filepath.Join(cgroupRoot, "bowl", "sb-stuck")
	require.NoError(t, os.MkdirAll(cgroupDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(cgroupDir, "cgroup.kill"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(cgroupDir, "cgroup.procs"), []byte("99999\n"), 0o600))

	chrootDir := filepath.Join(chrootBase, "sb-stuck")
	require.NoError(t, os.MkdirAll(chrootDir, 0o755))

	cleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		CgroupRoot:           cgroupRoot,
		AllowedChrootBaseDir: chrootBase,
		VerifyTimeout:        50 * time.Millisecond,
		VerifyPollInterval:   10 * time.Millisecond,
	})

	err := cleaner.CleanOrphan(context.Background(), computestore.SandboxRecord{
		SandboxID:  "sb-stuck",
		CgroupPath: "bowl/sb-stuck",
		ChrootDir:  chrootDir,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "cgroup.procs")

	_, statErr := os.Lstat(chrootDir)
	require.NoError(t, statErr)
}

func TestC4Step23_OSOrphanCleaner_GivenPathEscapingContainmentRoot_ThenRejectsWithoutDeleting(t *testing.T) {
	root := t.TempDir()
	cgroupRoot := filepath.Join(root, "cgroup")
	chrootBase := filepath.Join(root, "jailer")
	outsideDir := filepath.Join(root, "outside-victim")
	require.NoError(t, os.MkdirAll(cgroupRoot, 0o755))
	require.NoError(t, os.MkdirAll(chrootBase, 0o755))
	require.NoError(t, os.MkdirAll(outsideDir, 0o755))

	cleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		CgroupRoot:           cgroupRoot,
		AllowedChrootBaseDir: chrootBase,
	})

	err := cleaner.CleanOrphan(context.Background(), computestore.SandboxRecord{
		SandboxID:  "sb-escape-cgroup",
		CgroupPath: "../outside-victim",
	})
	require.Error(t, err)

	err = cleaner.CleanOrphan(context.Background(), computestore.SandboxRecord{
		SandboxID: "sb-escape-chroot",
		ChrootDir: outsideDir,
	})
	require.Error(t, err)

	_, statErr := os.Lstat(outsideDir)
	require.NoError(t, statErr)
}

func TestC4Step23_OSOrphanCleaner_GivenAlreadyMissingPaths_ThenSucceedsIdempotently(t *testing.T) {
	root := t.TempDir()
	cgroupRoot := filepath.Join(root, "cgroup")
	chrootBase := filepath.Join(root, "jailer")
	require.NoError(t, os.MkdirAll(cgroupRoot, 0o755))
	require.NoError(t, os.MkdirAll(chrootBase, 0o755))

	cleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		CgroupRoot:           cgroupRoot,
		AllowedChrootBaseDir: chrootBase,
	})

	err := cleaner.CleanOrphan(context.Background(), computestore.SandboxRecord{
		SandboxID:  "sb-gone",
		CgroupPath: "bowl/sb-gone",
		ChrootDir:  filepath.Join(chrootBase, "sb-gone"),
	})
	require.NoError(t, err)
}

func TestC4Step23_OSOrphanCleaner_GivenMissingCgroupKill_ThenFallsBackToKillingProcs(t *testing.T) {
	root := t.TempDir()
	cgroupRoot := filepath.Join(root, "cgroup")
	cgroupDir := filepath.Join(cgroupRoot, "bowl", "sb-fallback")
	require.NoError(t, os.MkdirAll(cgroupDir, 0o755))

	procsFile := filepath.Join(cgroupDir, "cgroup.procs")
	require.NoError(t, os.WriteFile(procsFile, []byte("5150\n"), 0o600))

	var killed []int
	cleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		CgroupRoot: cgroupRoot,
		KillPID: func(pid int) error {
			killed = append(killed, pid)
			return os.Remove(procsFile)
		},
	})

	err := cleaner.CleanOrphan(context.Background(), computestore.SandboxRecord{
		SandboxID:  "sb-fallback",
		CgroupPath: "bowl/sb-fallback",
	})
	require.NoError(t, err)
	require.Equal(t, []int{5150}, killed)
	_, statErr := os.Lstat(cgroupDir)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}
