//go:build linux && ublk_e2e

package blk_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/disk"
)

const (
	envCrashWorker    = "BOWL_UBLK_E2E_CRASH_WORKER"
	envCrashDataDir   = "BOWL_UBLK_E2E_CRASH_DIR"
	envCrashReadyFile = "BOWL_UBLK_E2E_READY_FILE"
)

func runCrashWorkerSubprocess(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       os.Getenv(envCrashDataDir),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)

	info, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "ublk-sigkill-worker",
		MaxBytes:         32 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 32 << 20,
	})
	require.NoError(t, err)

	mgr := blk.NewManager(node, nil)
	dev, err := mgr.Attach(ctx, blk.AttachRequest{
		DiskID: uuid.MustParse(info.DiskID),
		Branch: disk.DefaultBranchName,
	})
	require.NoError(t, err)

	devInfo := dev.Info()
	require.NoError(t, os.WriteFile(os.Getenv(envCrashReadyFile), []byte(devInfo.DevicePath), 0o600))
	select {}
}

func runHostCmd(t *testing.T, name string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	require.NoError(t, err, "%s %v failed: %s", name, args, string(out))
	return string(out)
}

func TestStep44_LinuxHardwareUblk_FullLifecycleExt4FstrimUdevAndSIGKILL(t *testing.T) {
	if os.Getenv(envCrashWorker) == "1" {
		runCrashWorkerSubprocess(t)
		return
	}

	if _, err := os.Stat("/dev/ublk-control"); err != nil {
		t.Fatalf("/dev/ublk-control is unavailable (%v); load the kernel module on Linux 6.5+ via `modprobe ublk_drv` and run as root", err)
	}

	ctx := context.Background()
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	const (
		virtSize = uint64(128 << 20)
		maxBytes = uint64(256 << 20)
	)
	created, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "hw-ublk-ext4",
		MaxBytes:         maxBytes,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: virtSize,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(created.DiskID)

	mgr := blk.NewManager(node, nil)
	t.Cleanup(func() { _ = mgr.DetachAll(context.Background()) })

	dev, err := mgr.Attach(ctx, blk.AttachRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
	})
	require.NoError(t, err)
	devInfo := dev.Info()
	require.True(t, strings.HasPrefix(devInfo.DevicePath, "/dev/ublkb"))

	fi, err := os.Stat(devInfo.DevicePath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), fi.Mode().Perm())

	runHostCmd(t, "mkfs.ext4", "-F", devInfo.DevicePath)

	mntDir := t.TempDir()
	runHostCmd(t, "mount", "-t", "ext4", devInfo.DevicePath, mntDir)
	mounted := true
	t.Cleanup(func() {
		if mounted {
			_ = exec.Command("umount", mntDir).Run()
		}
	})

	payload := bytes.Repeat([]byte("bowl-ublk-ext4-data-"), 4096)
	wantHash := sha256.Sum256(payload)
	persistPath := filepath.Join(mntDir, "persist.bin")
	require.NoError(t, os.WriteFile(persistPath, payload, 0o600))

	trimTarget := filepath.Join(mntDir, "ephemeral-trim.bin")
	require.NoError(t, os.WriteFile(trimTarget, bytes.Repeat([]byte{0xAB}, 16<<20), 0o600))
	runHostCmd(t, "sync")

	diskBeforeTrim, err := node.GetDisk(ctx, diskID)
	require.NoError(t, err)

	require.NoError(t, os.Remove(trimTarget))
	runHostCmd(t, "sync")
	runHostCmd(t, "fstrim", "-v", mntDir)

	diskAfterTrim, err := node.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.Less(t, diskAfterTrim.UsedBytes, diskBeforeTrim.UsedBytes)

	randPath := filepath.Join(mntDir, "rand4k.bin")
	randFile, err := os.OpenFile(randPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	rng := rand.New(rand.NewPCG(44, 2026))
	const randBlocks = 256
	blockBuf := make([]byte, 4096)
	for i := range randBlocks {
		off := int64(rng.IntN(randBlocks)) * 4096
		for j := range blockBuf {
			blockBuf[j] = byte((i + j) & 0xff)
		}
		_, writeErr := randFile.WriteAt(blockBuf, off)
		require.NoError(t, writeErr)
	}
	require.NoError(t, randFile.Sync())
	require.NoError(t, randFile.Close())

	runHostCmd(t, "umount", mntDir)
	mounted = false
	require.NoError(t, dev.Detach(ctx, false))

	_, err = node.Commit(ctx, diskID, disk.DefaultBranchName, "ext4-trimmed")
	require.NoError(t, err)
	_, err = node.ForkBranch(ctx, diskID, disk.DefaultBranchName, "ro-snap", uuid.Nil)
	require.NoError(t, err)

	roDev, err := mgr.Attach(ctx, blk.AttachRequest{
		DiskID:   diskID,
		Branch:   "ro-snap",
		ReadOnly: true,
	})
	require.NoError(t, err)
	roInfo := roDev.Info()

	var udevWG sync.WaitGroup
	udevErrCh := make(chan error, 8)
	for range 8 {
		udevWG.Go(func() {
			for range 16 {
				f, openErr := os.Open(roInfo.DevicePath)
				if openErr != nil {
					udevErrCh <- openErr
					return
				}
				var hdr [4096]byte
				_, readErr := f.ReadAt(hdr[:], 0)
				closeErr := f.Close()
				if readErr != nil {
					udevErrCh <- readErr
					return
				}
				if closeErr != nil {
					udevErrCh <- closeErr
					return
				}
			}
		})
	}
	udevWG.Wait()
	close(udevErrCh)
	for uErr := range udevErrCh {
		require.NoError(t, uErr)
	}

	roMntDir := t.TempDir()
	runHostCmd(t, "mount", "-o", "ro,noload", "-t", "ext4", roInfo.DevicePath, roMntDir)
	roMounted := true
	t.Cleanup(func() {
		if roMounted {
			_ = exec.Command("umount", roMntDir).Run()
		}
	})

	gotBytes, err := os.ReadFile(filepath.Join(roMntDir, "persist.bin"))
	require.NoError(t, err)
	require.Equal(t, wantHash, sha256.Sum256(gotBytes))

	runHostCmd(t, "umount", roMntDir)
	roMounted = false
	require.NoError(t, roDev.Detach(ctx, false))

	crashDir := t.TempDir()
	readyFile := filepath.Join(t.TempDir(), "ready.path")
	workerCmd := exec.Command(os.Args[0], "-test.run=^TestStep44_LinuxHardwareUblk_FullLifecycleExt4FstrimUdevAndSIGKILL$")
	workerCmd.Env = append(
		os.Environ(),
		envCrashWorker+"=1",
		envCrashDataDir+"="+crashDir,
		envCrashReadyFile+"="+readyFile,
	)
	require.NoError(t, workerCmd.Start())

	var crashedDevPath string
	require.Eventually(t, func() bool {
		raw, readErr := os.ReadFile(readyFile)
		if readErr != nil {
			return false
		}
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "" {
			return false
		}
		crashedDevPath = trimmed
		return true
	}, 15*time.Second, 50*time.Millisecond)

	require.NoError(t, workerCmd.Process.Signal(syscall.SIGKILL))
	_ = workerCmd.Wait()

	probeDone := make(chan error, 1)
	go func() {
		f, openErr := os.Open(crashedDevPath)
		if openErr != nil {
			probeDone <- openErr
			return
		}
		defer func() { _ = f.Close() }()
		var buf [4096]byte
		_, readErr := f.ReadAt(buf[:], 0)
		probeDone <- readErr
	}()

	select {
	case probeErr := <-probeDone:
		require.Error(t, probeErr, "read on %s after SIGKILL must fail fast instead of hanging", crashedDevPath)
	case <-time.After(5 * time.Second):
		t.Fatalf("read on %s hung after SIGKILL of ublk daemon", crashedDevPath)
	}
}
