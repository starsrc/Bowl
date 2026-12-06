//go:build linux

package e2e_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/uffd"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

func probeLinuxUserfaultfd() error {
	fd, _, errno := unix.Syscall(unix.SYS_USERFAULTFD, uintptr(unix.O_CLOEXEC|unix.O_NONBLOCK), 0, 0)
	if errno != 0 {
		return errno
	}
	_ = unix.Close(int(fd))
	return nil
}

func dialFirecrackerGuestAgent(ctx context.Context, vsockUDSPath string) (*guestproto.Client, error) {
	controlConn, err := guestproto.DialHybridVsock(ctx, vsockUDSPath, guestproto.DefaultControlPort)
	if err != nil {
		return nil, fmt.Errorf("dial guest control port: %w", err)
	}
	dataConn, err := guestproto.DialHybridVsock(ctx, vsockUDSPath, guestproto.DefaultDataPort)
	if err != nil {
		_ = controlConn.Close()
		return nil, fmt.Errorf("dial guest data port: %w", err)
	}
	return guestproto.NewClient(controlConn, dataConn, guestproto.ClientOptions{}), nil
}

func waitForGuestPing(ctx context.Context, vsockUDSPath string, timeout time.Duration) (*guestproto.Client, error) {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		cl, err := dialFirecrackerGuestAgent(ctx, vsockUDSPath)
		if err == nil {
			pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, pingErr := cl.Ping(pingCtx)
			cancel()
			if pingErr == nil {
				return cl, nil
			}
			_ = cl.Close()
			lastErr = pingErr
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
	return nil, fmt.Errorf("guest agent did not respond on %q within %s: %w", vsockUDSPath, timeout, lastErr)
}

func TestC6Step46_ComputeSnapshotKVMProbe_Linux66UFFDAndHotRebind(t *testing.T) {
	if _, err := os.Stat("/dev/kvm"); err != nil {
		t.Skipf("skipping Linux 6.6+ KVM/UFFD snapshot probe: /dev/kvm unavailable (%v)", err)
	}
	if _, err := os.Stat("/dev/ublk-control"); err != nil {
		t.Skipf("skipping Linux 6.6+ KVM/UFFD snapshot probe: /dev/ublk-control unavailable (%v)", err)
	}
	if err := probeLinuxUserfaultfd(); err != nil {
		t.Skipf("skipping Linux 6.6+ KVM/UFFD snapshot probe: userfaultfd syscall unavailable (%v)", err)
	}

	fcBin := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_FIRECRACKER_BIN"))
	jailerBin := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_JAILER_BIN"))
	kernelPath := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_KERNEL_PATH"))
	baseEROFS := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_BASE_EROFS_PATH"))
	if fcBin == "" || jailerBin == "" || kernelPath == "" || baseEROFS == "" {
		t.Skip("skipping Linux 6.6+ KVM/UFFD snapshot probe: set BOWL_COMPUTE_FIRECRACKER_BIN, BOWL_COMPUTE_JAILER_BIN, BOWL_COMPUTE_KERNEL_PATH, and BOWL_COMPUTE_BASE_EROFS_PATH")
	}
	for _, asset := range []string{jailerBin, kernelPath, baseEROFS} {
		if _, statErr := os.Stat(asset); statErr != nil {
			t.Skipf("skipping Linux 6.6+ KVM/UFFD snapshot probe: asset %q unavailable (%v)", asset, statErr)
		}
	}

	if _, preflightErr := firecracker.RunPreflight(context.Background(), firecracker.PreflightRequest{
		FirecrackerBin:    fcBin,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
	}, firecracker.DefaultHostProbe()); preflightErr != nil {
		t.Skipf("skipping Linux 6.6+ KVM/UFFD snapshot probe: host preflight failed (%v)", preflightErr)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	tmpDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir: filepath.Join(tmpDir, "node"),
		Logger:  logger,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	blkMgr := blk.NewManager(node, logger)
	t.Cleanup(func() { _ = blkMgr.DetachAll(context.Background()) })

	store, err := computestore.Open(computestore.Options{
		Dir:          filepath.Join(tmpDir, "compute"),
		UIDPoolStart: 130000,
		UIDPoolEnd:   130010,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	chrootBase := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_CHROOT_BASE_DIR"))
	if chrootBase == "" {
		chrootBase = filepath.Join(tmpDir, "jailer")
	}

	rootfsInfo, err := node.CreateDisk(ctx, "kvm-snap-rootfs", 1<<30)
	require.NoError(t, err)
	rootfsDiskID := uuid.MustParse(rootfsInfo.DiskID)
	parentDev, err := blkMgr.Attach(ctx, blk.AttachRequest{
		DiskID: rootfsDiskID,
		Branch: disk.DefaultBranchName,
		Force:  true,
	})
	require.NoError(t, err)

	wsInfo, err := node.CreateDisk(ctx, "kvm-snap-ws", 1<<30)
	require.NoError(t, err)
	wsDiskID := uuid.MustParse(wsInfo.DiskID)

	secret := make([]byte, 32)
	_, err = rand.Read(secret)
	require.NoError(t, err)
	auth := wschan.NewHMACAuthenticator(secret, nil)

	driver := firecracker.NewDriver(firecracker.DriverOptions{})
	parentUID := uint32(130001)
	childUID := uint32(130002)

	parentSpec := firecracker.VMSpec{
		VMID:              "kvm-snap-parent",
		FirecrackerBin:    fcBin,
		JailerBin:         jailerBin,
		UID:               parentUID,
		GID:               parentUID,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		KernelPath:        kernelPath,
		BootArgs:          "console=ttyS0 reboot=k panic=1 pci=off init=/sbin/bowl-guest",
		BaseEROFSPath:     baseEROFS,
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		RootFSDevicePath:  parentDev.Info().DevicePath,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		VCPUs:             2,
		MemSizeMiB:        512,
		TrackDirtyPages:   true,
		EnableEntropy:     true,
		GuestCID:          3,
	}
	parentLayout, err := firecracker.ComputeChrootLayout(parentSpec, firecracker.DefaultCgroupRoot)
	require.NoError(t, err)

	parentWSSock := firecracker.VsockGuestControlPortPath(parentLayout.HostVsockUDSPath)
	require.NoError(t, os.MkdirAll(filepath.Dir(parentWSSock), 0o750))
	wsLn1, _, err := wschan.Listen(wschan.ListenConfig{Addr: "unix://" + parentWSSock})
	require.NoError(t, err)
	wsSrv1 := wschan.NewServer(wschan.ServerOptions{
		LeaseClient:    node,
		BackendFactory: func(id uuid.UUID, branch string) vfs.Backend { return disk.NewBranchBackend(node, id, branch) },
		Authenticator:  auth,
	})
	go func() { _ = wsSrv1.Serve(wsLn1) }()
	t.Cleanup(func() { _ = wsSrv1.Shutdown(context.Background()) })

	parentVM, err := driver.Start(ctx, parentSpec)
	require.NoError(t, err)
	t.Cleanup(func() { _ = parentVM.Stop(context.Background()) })

	parentClient, err := waitForGuestPing(ctx, parentVM.VsockUDSPath(), 20*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = parentClient.Close() })

	parentInstUID := uuid.New()
	parentToken, err := wschan.IssueToken(secret, wschan.Grant{
		DiskID:             wsDiskID,
		Branch:             disk.DefaultBranchName,
		SandboxInstanceUID: parentInstUID,
		PeerUID:            &parentUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	_, err = parentClient.MountWorkspace(ctx, guestproto.MountWorkspaceRequest{
		Endpoint:   fmt.Sprintf("vsock://host:%d", firecracker.DefaultGuestControlPort),
		DiskID:     wsDiskID.String(),
		Branch:     disk.DefaultBranchName,
		MountPoint: "/workspace",
		Token:      parentToken,
	})
	require.NoError(t, err)

	var stdout, stderr bytes.Buffer
	res, err := parentClient.Exec(ctx, guestproto.ExecStartRequest{
		Command: []string{"sh", "-c", "echo before-snap > /workspace/probe.txt && sync"},
	}, &stdout, &stderr)
	require.NoError(t, err)
	require.Equal(t, 0, res.ExitCode, "stderr=%s", stderr.String())

	qResp, err := parentClient.Quiesce(ctx, guestproto.QuiesceRequest{TimeoutMillis: 10000})
	require.NoError(t, err)
	require.True(t, qResp.Quiesced)
	require.True(t, qResp.CgroupFrozen)
	require.True(t, qResp.FSFrozen)

	wsMounts, err := node.ListMounts(ctx, wsDiskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.NotEmpty(t, wsMounts)
	wsCmt, err := node.SealOnlineCommit(disk.WithWriterEpoch(ctx, wsMounts[0].WriterEpoch), wsDiskID, disk.DefaultBranchName, disk.SealOnlineCommitOptions{Message: "kvm-probe-full"})
	require.NoError(t, err)
	rootfsCmt, err := node.SealOnlineCommit(disk.WithWriterEpoch(ctx, parentDev.Info().Epoch), rootfsDiskID, disk.DefaultBranchName, disk.SealOnlineCommitOptions{Message: "kvm-probe-rootfs"})
	require.NoError(t, err)

	snapDir := filepath.Join(tmpDir, "snapshots")
	fullVMState := filepath.Join(snapDir, "full.vmstate")
	fullMem := filepath.Join(snapDir, "full.mem")
	require.NoError(t, parentVM.CreateSnapshot(ctx, firecracker.SnapshotSpec{
		Type:            firecracker.SnapshotTypeFull,
		DestVMStatePath: fullVMState,
		DestMemFilePath: fullMem,
		ResumeAfter:     true,
	}))

	_, err = parentClient.Thaw(ctx, guestproto.ThawRequest{TimeoutMillis: 10000})
	require.NoError(t, err)

	diffVMState := filepath.Join(snapDir, "diff.vmstate")
	diffMem := filepath.Join(snapDir, "diff.mem")
	_, err = parentClient.Quiesce(ctx, guestproto.QuiesceRequest{TimeoutMillis: 10000})
	require.NoError(t, err)
	require.NoError(t, parentVM.CreateSnapshot(ctx, firecracker.SnapshotSpec{
		Type:            firecracker.SnapshotTypeDiff,
		DestVMStatePath: diffVMState,
		DestMemFilePath: diffMem,
		ResumeAfter:     false,
	}))

	_, err = node.ForkBranch(ctx, rootfsDiskID, "", "kvm-child", rootfsCmt.ID)
	require.NoError(t, err)
	childWSBranch, err := node.ForkBranch(ctx, wsDiskID, "", "kvm-child", wsCmt.ID)
	require.NoError(t, err)
	childDev, err := blkMgr.Attach(ctx, blk.AttachRequest{
		DiskID: rootfsDiskID,
		Branch: "kvm-child",
		Force:  true,
	})
	require.NoError(t, err)

	fullLayer, err := uffd.OpenFileLayer(fullMem, uffd.LayerKindFull, uffd.FileSecurityPolicy{RequireMode0600: true})
	require.NoError(t, err)
	diffLayer, err := uffd.OpenFileLayer(diffMem, uffd.LayerKindDiff, uffd.FileSecurityPolicy{RequireMode0600: true})
	require.NoError(t, err)
	chain, err := uffd.NewLayerChain(diffLayer, fullLayer)
	require.NoError(t, err)
	t.Cleanup(func() { _ = chain.Close() })

	var pager *uffd.Pager
	restoreStart := time.Now()
	childVM, err := driver.Restore(ctx, firecracker.RestoreSpec{
		VMID:              "kvm-snap-child",
		FirecrackerBin:    fcBin,
		JailerBin:         jailerBin,
		UID:               childUID,
		GID:               childUID,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		BaseEROFSPath:     baseEROFS,
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		RootFSDevicePath:  childDev.Info().DevicePath,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		VCPUs:             2,
		MemSizeMiB:        512,
		VMStatePath:       diffVMState,
		MemBackendType:    firecracker.MemBackendUffd,
		IsDiffSnapshot:    true,
		TrackDirtyPages:   true,
		ResumeVM:          true,
		PrepareUFFD: func(pCtx context.Context, l firecracker.RestoreChrootLayout) error {
			childWSSock := firecracker.VsockGuestControlPortPath(l.HostVsockUDSPath)
			wsLn2, _, lErr := wschan.Listen(wschan.ListenConfig{Addr: "unix://" + childWSSock})
			if lErr != nil {
				return lErr
			}
			wsSrv2 := wschan.NewServer(wschan.ServerOptions{
				LeaseClient:    node,
				BackendFactory: func(id uuid.UUID, branch string) vfs.Backend { return disk.NewBranchBackend(node, id, branch) },
				Authenticator:  auth,
			})
			go func() { _ = wsSrv2.Serve(wsLn2) }()
			t.Cleanup(func() { _ = wsSrv2.Shutdown(context.Background()) })

			p, pErr := uffd.NewPager(uffd.Config{
				SocketPath: l.HostUFFDSocketPath,
				PeerPolicy: uffd.PeerPolicy{UID: childUID, GID: childUID},
				Layers:     chain,
			})
			if pErr != nil {
				return pErr
			}
			pager = p
			t.Cleanup(func() { _ = pager.Close() })
			if sErr := pager.Start(pCtx); sErr != nil {
				return sErr
			}
			if cErr := os.Chown(l.HostUFFDSocketPath, int(childUID), int(childUID)); cErr != nil && !errors.Is(cErr, os.ErrNotExist) {
				return cErr
			}
			return nil
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = childVM.Stop(context.Background()) })

	childClient, err := waitForGuestPing(ctx, childVM.VsockUDSPath(), 20*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = childClient.Close() })

	childInstUID := uuid.New()
	childToken, err := wschan.IssueToken(secret, wschan.Grant{
		DiskID:             wsDiskID,
		Branch:             "kvm-child",
		SandboxInstanceUID: childInstUID,
		WriterEpoch:        childWSBranch.WriterEpoch,
		PeerUID:            &childUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	seed := make([]byte, 32)
	_, err = rand.Read(seed)
	require.NoError(t, err)

	postResp, err := childClient.PostRestore(ctx, guestproto.PostRestoreRequest{
		Workspace: &guestproto.WorkspaceRebindParams{
			Endpoint:           fmt.Sprintf("vsock://host:%d", firecracker.DefaultGuestControlPort),
			Token:              childToken,
			DiskID:             wsDiskID.String(),
			Branch:             "kvm-child",
			SandboxInstanceUID: childInstUID.String(),
			WriterEpoch:        childWSBranch.WriterEpoch,
		},
		EntropySeed:       seed,
		VMGenID:           uuid.NewString(),
		WallClockUnixNano: time.Now().UnixNano(),
		DropCaches:        true,
		TimeoutMillis:     10000,
	})
	require.NoError(t, err)
	require.True(t, postResp.Restored)
	require.True(t, postResp.WorkspaceRebound)
	restoreLatency := time.Since(restoreStart)
	t.Logf("C6 KVM/UFFD restore + hot-rebind latency: %s", restoreLatency)

	stdout.Reset()
	stderr.Reset()
	execRes, err := childClient.Exec(ctx, guestproto.ExecStartRequest{
		Command: []string{"cat", "/workspace/probe.txt"},
	}, &stdout, &stderr)
	require.NoError(t, err)
	require.Equal(t, 0, execRes.ExitCode, "stderr=%s", stderr.String())
	require.Equal(t, "before-snap", strings.TrimSpace(stdout.String()))
}
