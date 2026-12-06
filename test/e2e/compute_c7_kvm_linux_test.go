//go:build linux

package e2e_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/uffd"
)

func runC7KVMExec(t *testing.T, ctx context.Context, mgr *sandbox.Manager, sandboxID string, cmd ...string) (stdout, stderr string, exitCode int) {
	t.Helper()
	sess, err := mgr.ExecStream(ctx, sandboxID, sandbox.ExecRequest{
		Command: cmd,
	})
	require.NoError(t, err)
	defer func() { _ = sess.Close() }()

	var (
		outBytes []byte
		errBytes []byte
		outErr   error
		errErr   error
		wg       sync.WaitGroup
	)
	wg.Go(func() {
		outBytes, outErr = io.ReadAll(sess.Stdout)
	})
	wg.Go(func() {
		errBytes, errErr = io.ReadAll(sess.Stderr)
	})
	wg.Wait()
	require.NoError(t, outErr)
	require.NoError(t, errErr)

	waitResp, err := mgr.ProcWait(ctx, sandboxID, sess.ProcID)
	require.NoError(t, err)
	require.True(t, waitResp.Exited)

	stderrStr := string(errBytes)
	require.NotContains(t, stderrStr, "Stale file handle", "guest workspace access must not hit -ESTALE")
	require.NotContains(t, stderrStr, "ESTALE", "guest workspace access must not hit -ESTALE")
	return string(outBytes), stderrStr, waitResp.ExitCode
}

func TestC7Step55_ComputeC7KVME2E_Linux66UFFDCoForkMergeRewindHibernateWake(t *testing.T) {
	if _, err := os.Stat("/dev/kvm"); err != nil {
		t.Skipf("skipping Linux 6.6+ C7 KVM/UFFD E2E: /dev/kvm unavailable (%v)", err)
	}
	if _, err := os.Stat("/dev/ublk-control"); err != nil {
		t.Skipf("skipping Linux 6.6+ C7 KVM/UFFD E2E: /dev/ublk-control unavailable (%v)", err)
	}
	if err := probeLinuxUserfaultfd(); err != nil {
		t.Skipf("skipping Linux 6.6+ C7 KVM/UFFD E2E: userfaultfd syscall unavailable (%v)", err)
	}

	fcBin := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_FIRECRACKER_BIN"))
	jailerBin := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_JAILER_BIN"))
	kernelPath := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_KERNEL_PATH"))
	baseEROFS := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_BASE_EROFS_PATH"))
	if fcBin == "" || jailerBin == "" || kernelPath == "" || baseEROFS == "" {
		t.Skip("skipping Linux 6.6+ C7 KVM/UFFD E2E: set BOWL_COMPUTE_FIRECRACKER_BIN, BOWL_COMPUTE_JAILER_BIN, BOWL_COMPUTE_KERNEL_PATH, and BOWL_COMPUTE_BASE_EROFS_PATH")
	}
	for _, asset := range []string{jailerBin, kernelPath, baseEROFS} {
		if _, statErr := os.Stat(asset); statErr != nil {
			t.Skipf("skipping Linux 6.6+ C7 KVM/UFFD E2E: asset %q unavailable (%v)", asset, statErr)
		}
	}

	if _, preflightErr := firecracker.RunPreflight(context.Background(), firecracker.PreflightRequest{
		FirecrackerBin:    fcBin,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
	}, firecracker.DefaultHostProbe()); preflightErr != nil {
		t.Skipf("skipping Linux 6.6+ C7 KVM/UFFD E2E: host preflight failed (%v)", preflightErr)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	tmpDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir: filepath.Join(tmpDir, "node"),
		Logger:  logger,
	})
	require.NoError(t, err)

	blkMgr := blk.NewManager(node, logger)

	computeStore, err := computestore.Open(computestore.Options{
		Dir:          filepath.Join(tmpDir, "compute"),
		UIDPoolStart: 131000,
		UIDPoolEnd:   131030,
	})
	require.NoError(t, err)

	chrootBase := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_CHROOT_BASE_DIR"))
	if chrootBase == "" {
		chrootBase = filepath.Join(tmpDir, "jailer")
	}

	mgr, err := sandbox.NewManager(sandbox.ManagerOptions{
		Node:              node,
		BlkManager:        blkMgr,
		ComputeStore:      computeStore,
		FirecrackerBin:    fcBin,
		JailerBin:         jailerBin,
		KernelPath:        kernelPath,
		BaseEROFSPath:     baseEROFS,
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		DefaultVCPUs:      2,
		DefaultMemMiB:     512,
		SnapshotDir:       filepath.Join(tmpDir, "snapshots"),
		GlobalBudget:      uffd.NewGlobalBudget(128 << 20),
		RestoreBackend:    firecracker.MemBackendUffd,
		MaxForkFanout:     4,
		MaxDiffChainDepth: 4,
		Logger:            logger,
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer stopCancel()
		_ = mgr.StopAll(stopCtx)
		_ = blkMgr.DetachAll(stopCtx)
		_ = computeStore.Close()
		_ = node.Close(stopCtx)
	})

	const parentID = "sb-c7-kvm-parent"
	parentInfo, err := mgr.CreateSandbox(ctx, sandbox.CreateSandboxRequest{
		SandboxID: parentID,
	})
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, parentInfo.State)

	_, stderr, exitCode := runC7KVMExec(t, ctx, mgr, parentID, "sh", "-c", "echo base-v1 > /workspace/base.txt && sync")
	require.Equal(t, 0, exitCode, "stderr=%s", stderr)

	baseSnap, err := mgr.CheckpointSandbox(ctx, sandbox.CheckpointRequest{
		SandboxID: parentID,
		Message:   "kvm-c7-base",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotStateReady, baseSnap.State)
	require.Equal(t, computestore.SnapshotMemModeFull, baseSnap.MemMode)
	require.FileExists(t, baseSnap.VMStatePath)
	require.FileExists(t, baseSnap.MemFilePath)

	forkRes, err := mgr.ForkSandbox(ctx, sandbox.ForkSandboxRequest{
		SourceSandboxID: parentID,
		Count:           2,
		Prefix:          "sb-c7-kvm-child",
	})
	require.NoError(t, err)
	require.Len(t, forkRes.Sandboxes, 2)

	child1 := forkRes.Sandboxes[0]
	child2 := forkRes.Sandboxes[1]
	require.Equal(t, computestore.StateRunning, child1.State)
	require.Equal(t, computestore.StateRunning, child2.State)
	require.False(t, child1.OwnsRootFSDisk)
	require.False(t, child1.OwnsWorkspaceDisk)
	require.False(t, child2.OwnsRootFSDisk)
	require.False(t, child2.OwnsWorkspaceDisk)
	require.Equal(t, parentInfo.WorkspaceDiskID, child1.WorkspaceDiskID)
	require.Equal(t, parentInfo.WorkspaceDiskID, child2.WorkspaceDiskID)
	require.NotEqual(t, child1.WorkspaceBranch, child2.WorkspaceBranch)

	out, stderr, exitCode := runC7KVMExec(t, ctx, mgr, child1.SandboxID, "sh", "-c", "cat /workspace/base.txt && echo child-one > /workspace/winner.txt && sync")
	require.Equal(t, 0, exitCode, "stderr=%s", stderr)
	require.Equal(t, "base-v1", strings.TrimSpace(out))

	out, stderr, exitCode = runC7KVMExec(t, ctx, mgr, child2.SandboxID, "sh", "-c", "cat /workspace/base.txt && echo child-two > /workspace/other.txt && sync")
	require.Equal(t, 0, exitCode, "stderr=%s", stderr)
	require.Equal(t, "base-v1", strings.TrimSpace(out))

	mergeRes, err := mgr.MergeSandbox(ctx, sandbox.MergeSandboxRequest{
		SourceSandboxID: child1.SandboxID,
		TargetSandboxID: parentID,
		AutoSeal:        true,
	})
	require.NoError(t, err)
	require.True(t, mergeRes.TargetRebound)

	out, stderr, exitCode = runC7KVMExec(t, ctx, mgr, parentID, "cat", "/workspace/winner.txt")
	require.Equal(t, 0, exitCode, "stderr=%s", stderr)
	require.Equal(t, "child-one", strings.TrimSpace(out))

	rewindRes, err := mgr.RewindSandbox(ctx, sandbox.RewindSandboxRequest{
		SandboxID:        parentID,
		TargetSnapshotID: baseSnap.SnapshotID,
		Mode:             sandbox.RewindModeAuto,
		AllowVMRestart:   false,
	})
	require.NoError(t, err)
	require.Equal(t, sandbox.RewindModeFS, rewindRes.ModeUsed)
	require.False(t, rewindRes.VMRestarted)

	out, stderr, exitCode = runC7KVMExec(t, ctx, mgr, parentID, "sh", "-c", "cat /workspace/base.txt && test ! -e /workspace/winner.txt")
	require.Equal(t, 0, exitCode, "stderr=%s", stderr)
	require.Equal(t, "base-v1", strings.TrimSpace(out))

	hibInfo, err := mgr.HibernateSandbox(ctx, parentID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, hibInfo.State)
	require.NotEmpty(t, hibInfo.HibernateSnapshotID)

	wokeInfo, err := mgr.WakeSandbox(ctx, parentID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, wokeInfo.State)

	out, stderr, exitCode = runC7KVMExec(t, ctx, mgr, parentID, "cat", "/workspace/base.txt")
	require.Equal(t, 0, exitCode, "stderr=%s", stderr)
	require.Equal(t, "base-v1", strings.TrimSpace(out))

	require.NoError(t, mgr.DeleteSandbox(ctx, sandbox.DeleteSandboxRequest{SandboxID: child1.SandboxID}))
	require.NoError(t, mgr.DeleteSandbox(ctx, sandbox.DeleteSandboxRequest{SandboxID: child2.SandboxID}))
	require.NoError(t, mgr.DeleteSandbox(ctx, sandbox.DeleteSandboxRequest{SandboxID: parentID}))
}
