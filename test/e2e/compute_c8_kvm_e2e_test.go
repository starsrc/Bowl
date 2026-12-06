package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/bowlvs"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/egress"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/uffd"
)

type c8KVMNetworkController struct {
	netnsPath string
	dp        *bowlvs.Controller
	sup       *egress.Supervisor
	genSeq    atomic.Uint64
}

func (c *c8KVMNetworkController) NetNSPath() string {
	return c.netnsPath
}

func (c *c8KVMNetworkController) Healthy() error {
	if c.sup == nil || c.sup.ChildPID() <= 0 {
		return errors.New("egress proxy child not running")
	}
	return nil
}

func (c *c8KVMNetworkController) Allocate(ctx context.Context, req sandbox.NetworkAllocateRequest) (sandbox.NetworkAllocation, error) {
	tapName := fmt.Sprintf("btap%x", req.SandboxInstanceUID[11:16])
	rateBPS := config.DefaultComputeEgressDefaultBPS
	if req.EgressPolicy != nil && req.EgressPolicy.RateBytesPerSec > 0 {
		rateBPS = req.EgressPolicy.RateBytesPerSec
	}
	alloc, err := c.dp.ProvisionTAP(ctx, bowlvs.ProvisionTAPRequest{
		TapName:         tapName,
		JailerUID:       req.JailerUID,
		JailerGID:       req.JailerGID,
		RateBytesPerSec: rateBPS,
	})
	if err != nil {
		return sandbox.NetworkAllocation{}, err
	}
	return sandbox.NetworkAllocation{
		SandboxInstanceUID: req.SandboxInstanceUID,
		TapName:            alloc.TapName,
		SlotIPv4:           alloc.Slot.NATIPv4.String(),
		SlotIPv6:           alloc.Slot.NATIPv6.String(),
		GuestMAC:           net.HardwareAddr(alloc.Slot.GuestMAC[:]).String(),
		Generation:         c.genSeq.Add(1),
		EgressPolicy:       req.EgressPolicy.Clone(),
	}, nil
}

func (c *c8KVMNetworkController) BatchRegister(ctx context.Context, allocs []sandbox.NetworkAllocation) error {
	if len(allocs) == 0 {
		return nil
	}
	bindings := make([]egress.SlotBinding, 0, len(allocs))
	for i := range allocs {
		a := allocs[i]
		pol := egress.Policy{
			MaxConns:  config.DefaultComputeEgressMaxConnsPerSandbox,
			MaxDNSQPS: config.DefaultComputeEgressMaxDNSQPSPerSandbox,
		}
		if a.EgressPolicy != nil {
			pol.DefaultDeny = a.EgressPolicy.DefaultDeny
			pol.AllowedCIDRs = append([]string(nil), a.EgressPolicy.AllowedCIDRs...)
			pol.DeniedCIDRs = append([]string(nil), a.EgressPolicy.DeniedCIDRs...)
			pol.AllowedDomains = append([]string(nil), a.EgressPolicy.AllowedDomains...)
			pol.DeniedDomains = append([]string(nil), a.EgressPolicy.DeniedDomains...)
			pol.AllowedPorts = append([]uint16(nil), a.EgressPolicy.AllowedPorts...)
			pol.DeniedPorts = append([]uint16(nil), a.EgressPolicy.DeniedPorts...)
			if a.EgressPolicy.MaxConns > 0 {
				pol.MaxConns = a.EgressPolicy.MaxConns
			}
			if a.EgressPolicy.MaxDNSQPS > 0 {
				pol.MaxDNSQPS = a.EgressPolicy.MaxDNSQPS
			}
		}
		bindings = append(bindings, egress.SlotBinding{
			SlotIPv4:           a.SlotIPv4,
			SlotIPv6:           a.SlotIPv6,
			SandboxInstanceUID: a.SandboxInstanceUID.String(),
			Generation:         a.Generation,
			Policy:             pol,
		})
	}
	return c.sup.BatchUpsertSlots(ctx, bindings)
}

func (c *c8KVMNetworkController) Release(ctx context.Context, alloc sandbox.NetworkAllocation) error {
	var deregErr error
	if c.sup != nil {
		err := c.sup.DeregisterSlot(ctx, egress.DeregisterSlotRequest{
			SlotIPv4:           alloc.SlotIPv4,
			SlotIPv6:           alloc.SlotIPv6,
			SandboxInstanceUID: alloc.SandboxInstanceUID.String(),
			Generation:         alloc.Generation,
		})
		if err != nil && !errors.Is(err, egress.ErrUnknownSlot) {
			deregErr = err
		}
	}
	tapErr := c.dp.ReleaseTAP(ctx, alloc.TapName, bowlvs.ReleaseOptions{})
	return errors.Join(deregErr, tapErr)
}

func (c *c8KVMNetworkController) GetDenialStats(ctx context.Context, uid uuid.UUID) (sandbox.NetworkDenialStats, error) {
	entries, err := c.sup.GetDenialStats(ctx, uid.String())
	if err != nil || len(entries) == 0 {
		return sandbox.NetworkDenialStats{}, err
	}
	best := entries[len(entries)-1]
	counts := make(map[string]uint64, len(best.Counts))
	for k, v := range best.Counts {
		counts[string(k)] = v
	}
	return sandbox.NetworkDenialStats{
		LastReason: string(best.LastReason),
		LastTarget: best.LastTarget,
		LastAt:     best.LastAt,
		Counts:     counts,
	}, nil
}

func (c *c8KVMNetworkController) CleanOrphanTAP(ctx context.Context, tapName string) error {
	return c.dp.CleanOrphanTAP(ctx, tapName)
}

func (c *c8KVMNetworkController) Close(ctx context.Context) error {
	var supErr error
	if c.sup != nil {
		supErr = c.sup.Close(ctx)
	}
	var dpErr error
	if c.dp != nil {
		dpErr = c.dp.Close()
	}
	return errors.Join(supErr, dpErr)
}

func runC8KVMExec(t *testing.T, ctx context.Context, mgr *sandbox.Manager, sandboxID string, cmd ...string) (stdout, stderr string, exitCode int) {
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
	return string(outBytes), string(errBytes), waitResp.ExitCode
}

func TestC8Step64_ComputeC8KVME2E_Linux66FirecrackerJailerNetNSBowlVSAndEgress(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("skipping Linux 6.6+ C8 KVM network E2E on non-Linux host")
	}
	if os.Getenv("BOWL_E2E_KVM") != "1" || os.Getenv("BOWL_E2E_NETWORK_PROBE") != "1" {
		t.Skip("skipping Linux 6.6+ C8 KVM network E2E: set BOWL_E2E_KVM=1 and BOWL_E2E_NETWORK_PROBE=1")
	}
	if os.Geteuid() != 0 {
		t.Skip("skipping Linux 6.6+ C8 KVM network E2E: requires root")
	}
	for _, dev := range []string{"/dev/kvm", "/dev/ublk-control", "/dev/net/tun"} {
		if _, err := os.Stat(dev); err != nil {
			t.Skipf("skipping Linux 6.6+ C8 KVM network E2E: %s unavailable (%v)", dev, err)
		}
	}

	fcBin := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_FIRECRACKER_BIN"))
	jailerBin := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_JAILER_BIN"))
	kernelPath := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_KERNEL_PATH"))
	baseEROFS := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_BASE_EROFS_PATH"))
	if fcBin == "" || jailerBin == "" || kernelPath == "" || baseEROFS == "" {
		t.Skip("skipping Linux 6.6+ C8 KVM network E2E: set BOWL_COMPUTE_FIRECRACKER_BIN, BOWL_COMPUTE_JAILER_BIN, BOWL_COMPUTE_KERNEL_PATH, and BOWL_COMPUTE_BASE_EROFS_PATH")
	}
	for _, asset := range []string{jailerBin, kernelPath, baseEROFS} {
		if _, statErr := os.Stat(asset); statErr != nil {
			t.Skipf("skipping Linux 6.6+ C8 KVM network E2E: asset %q unavailable (%v)", asset, statErr)
		}
	}

	if _, preflightErr := firecracker.RunPreflight(context.Background(), firecracker.PreflightRequest{
		FirecrackerBin:    fcBin,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
	}, firecracker.DefaultHostProbe()); preflightErr != nil {
		t.Skipf("skipping Linux 6.6+ C8 KVM network E2E: host preflight failed (%v)", preflightErr)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	tmpDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	bowldBin := filepath.Join(tmpDir, "bowld")
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", bowldBin, "../../cmd/bowld")
	buildCmd.Env = append(os.Environ(), "GOWORK=off", "CGO_ENABLED=0")
	buildOut, buildErr := buildCmd.CombinedOutput()
	require.NoError(t, buildErr, "build bowld for egress child failed: %s", string(buildOut))

	netnsName := fmt.Sprintf("bowl-c8kvm-%d", os.Getpid())
	dp, err := bowlvs.NewController(ctx, bowlvs.ControllerConfig{
		NetNSName:              netnsName,
		IPv4CIDR:               config.DefaultComputeNetworkCIDR,
		IPv6CIDR:               config.DefaultComputeNetworkIPv6CIDR,
		SlotCooldown:           2 * time.Second,
		DefaultRateBytesPerSec: config.DefaultComputeEgressDefaultBPS,
	})
	require.NoError(t, err)

	sup, err := egress.NewSupervisor(egress.SupervisorConfig{
		BinaryPath:      bowldBin,
		Args:            []string{"egress"},
		EgressUID:       config.DefaultComputeEgressUID,
		EgressGID:       config.DefaultComputeEgressGID,
		PreBoundSockets: dp.PreBoundSockets(),
		Logger:          logger,
	})
	require.NoError(t, err)
	require.NoError(t, sup.Start(ctx))

	const kvmNetNSRunDir = "/run/netns"
	netCtrl := &c8KVMNetworkController{
		netnsPath: filepath.Join(kvmNetNSRunDir, netnsName),
		dp:        dp,
		sup:       sup,
	}

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir: filepath.Join(tmpDir, "node"),
		Logger:  logger,
	})
	require.NoError(t, err)

	blkMgr := blk.NewManager(node, logger)

	computeStore, err := computestore.Open(computestore.Options{
		Dir:          filepath.Join(tmpDir, "compute"),
		UIDPoolStart: 132000,
		UIDPoolEnd:   132030,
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
		Network:           netCtrl,
		Logger:            logger,
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer stopCancel()
		_ = mgr.StopAll(stopCtx)
		_ = netCtrl.Close(stopCtx)
		_ = blkMgr.DetachAll(stopCtx)
		_ = computeStore.Close()
		_ = node.Close(stopCtx)
	})

	airgapInfo, err := mgr.CreateSandbox(ctx, sandbox.CreateSandboxRequest{
		SandboxID:   "sb-c8-kvm-none",
		NetworkMode: sandbox.NetworkModeNone,
	})
	require.NoError(t, err)
	require.Equal(t, sandbox.NetworkModeNone, airgapInfo.NetworkMode)
	_, stderr, exitCode := runC8KVMExec(t, ctx, mgr, airgapInfo.SandboxID, "sh", "-c", "test ! -e /sys/class/net/eth0")
	require.Equal(t, 0, exitCode, "air-gapped sandbox must not expose eth0; stderr=%s", stderr)
	require.NoError(t, mgr.DeleteSandbox(ctx, sandbox.DeleteSandboxRequest{SandboxID: airgapInfo.SandboxID}))

	parentInfo, err := mgr.CreateSandbox(ctx, sandbox.CreateSandboxRequest{
		SandboxID:   "sb-c8-kvm-egress",
		NetworkMode: sandbox.NetworkModeEgress,
		EgressPolicy: &sandbox.EgressPolicy{
			DefaultDeny:  true,
			AllowedPorts: []uint16{443},
		},
	})
	require.NoError(t, err)
	require.Equal(t, sandbox.NetworkModeEgress, parentInfo.NetworkMode)
	require.NotEmpty(t, parentInfo.SlotIPv4)
	require.NotEmpty(t, parentInfo.TapName)

	out, stderr, exitCode := runC8KVMExec(t, ctx, mgr, parentInfo.SandboxID, "sh", "-c", "test -d /sys/class/net/eth0 && cat /etc/resolv.conf")
	require.Equal(t, 0, exitCode, "stderr=%s", stderr)
	require.Contains(t, out, "169.254.68.5")

	forkRes, err := mgr.ForkSandbox(ctx, sandbox.ForkSandboxRequest{
		SourceSandboxID: parentInfo.SandboxID,
		Count:           2,
		Prefix:          "sb-c8-kvm-child",
	})
	require.NoError(t, err)
	require.Len(t, forkRes.Sandboxes, 2)
	require.NotEqual(t, forkRes.Sandboxes[0].TapName, forkRes.Sandboxes[1].TapName)
	require.NotEqual(t, forkRes.Sandboxes[0].SlotIPv4, forkRes.Sandboxes[1].SlotIPv4)

	for _, ch := range forkRes.Sandboxes {
		_, chStderr, chCode := runC8KVMExec(t, ctx, mgr, ch.SandboxID, "sh", "-c", "test -d /sys/class/net/eth0")
		require.Equal(t, 0, chCode, "child %s stderr=%s", ch.SandboxID, chStderr)
		require.NoError(t, mgr.DeleteSandbox(ctx, sandbox.DeleteSandboxRequest{SandboxID: ch.SandboxID}))
	}
	require.NoError(t, mgr.DeleteSandbox(ctx, sandbox.DeleteSandboxRequest{SandboxID: parentInfo.SandboxID}))
}
