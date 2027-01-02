//go:build linux

package sandbox

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/blk"
	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
)

func (c *GoldenCapturer) Capture(ctx context.Context, req env.SnapshotRequest) (env.SnapshotResult, error) {
	if req.Platform.OS != "linux" || req.Platform.Arch != runtime.GOARCH {
		return env.SnapshotResult{}, fmt.Errorf("%w: golden capturer requires linux/%s, got %s/%s",
			env.ErrIncompatible, runtime.GOARCH, req.Platform.OS, req.Platform.Arch)
	}
	if err := unix.Access("/dev/kvm", unix.R_OK|unix.W_OK); err != nil {
		return env.SnapshotResult{}, fmt.Errorf("sandbox: /dev/kvm unavailable: %w", err)
	}

	capCtx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()

	u := uuid.New()
	id := "gld-" + hex.EncodeToString(u[:8])
	runDir := filepath.Join(c.opts.WorkDir, id)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return env.SnapshotResult{}, err
	}
	keepRunDir := false
	defer func() {
		if !keepRunDir {
			_ = os.RemoveAll(runDir)
		}
	}()

	deltaPath := filepath.Join(runDir, "rootfs.delta")
	cowDisk, err := blk.OpenCOWDisk(req.BaseImage, deltaPath)
	if err != nil {
		return env.SnapshotResult{}, err
	}
	defer cowDisk.Close()

	nbdAtt, err := c.opts.NBDPool.Attach(capCtx, cowDisk)
	if err != nil {
		return env.SnapshotResult{}, err
	}
	defer nbdAtt.Detach()

	sbNet, err := c.opts.NetMgr.Setup(capCtx, sbnet.Policy{AllowInternetAccess: false})
	if err != nil {
		return env.SnapshotResult{}, err
	}
	defer sbNet.Close()

	cg, err := createCgroup(id, req.VCPU, req.MemoryMB)
	if err != nil {
		return env.SnapshotResult{}, err
	}
	defer cg.remove()

	apiSock := filepath.Join(runDir, "api.sock")
	vsockPath := filepath.Join(runDir, "vsock.sock")
	cmd, err := startFirecracker(c.opts.FirecrackerBin, apiSock, cg, sbNet.NetNSFD())
	if err != nil {
		return env.SnapshotResult{}, err
	}
	exitCh := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exitCh)
	}()
	killVM := func() {
		select {
		case <-exitCh:
		default:
			_ = cmd.Process.Kill()
			<-exitCh
		}
	}
	defer killVM()

	sockTicker := time.NewTicker(10 * time.Millisecond)
	defer sockTicker.Stop()
	for {
		if _, statErr := os.Stat(apiSock); statErr == nil {
			break
		}
		select {
		case <-exitCh:
			return env.SnapshotResult{}, errors.New("sandbox: firecracker exited before api socket ready")
		case <-capCtx.Done():
			return env.SnapshotResult{}, capCtx.Err()
		case <-sockTicker.C:
		}
	}

	if err := os.Symlink(nbdAtt.DevicePath, filepath.Join(runDir, "rootfs")); err != nil {
		return env.SnapshotResult{}, fmt.Errorf("sandbox: symlink golden rootfs: %w", err)
	}

	fc := newFirecrackerClient(apiSock)
	if err := fc.configureAndStart(capCtx, firecrackerConfig{
		KernelImagePath: c.opts.KernelImagePath,
		BootArgs:        "console=ttyS0 reboot=k panic=1 pci=off random.trust_cpu=on root=/dev/vda rw init=" + env.SystemAgentBinPath,
		RootfsPath:      "rootfs",
		VsockUDSPath:    "vsock.sock",
		VCPU:            req.VCPU,
		MemoryMB:        req.MemoryMB,
		NetIface: firecrackerNetIface{
			IfaceID:     "eth0",
			HostDevName: sbnet.TapName,
			GuestMAC:    sbnet.GuestMAC,
		},
	}); err != nil {
		return env.SnapshotResult{}, err
	}
	if err := cg.isolateVCPUs(cmd.Process.Pid, req.VCPU); err != nil {
		return env.SnapshotResult{}, err
	}

	mergedEnv := make(map[string]string, len(req.Runtime.Env)+1)
	maps.Copy(mergedEnv, req.Runtime.Env)
	if len(req.Runtime.Path) > 0 {
		joined := strings.Join(req.Runtime.Path, ":")
		if prev := mergedEnv["PATH"]; prev != "" {
			mergedEnv["PATH"] = joined + ":" + prev
		} else {
			mergedEnv["PATH"] = joined
		}
	}

	agentClient := agentproto.NewClient(vsockPath)
	defer agentClient.Close()
	initReq := agentproto.InitRequest{
		SandboxID: id,
		Env:       mergedEnv,
		Workdir:   req.Runtime.Workdir,
		User:      req.Runtime.User,
		Network: &agentproto.GuestNetConfig{
			IP:         sbnet.GuestCIDR,
			Gateway:    sbnet.TapGatewayIP,
			DNSServers: []string{sbnet.TapGatewayIP},
		},
	}
	initTicker := time.NewTicker(20 * time.Millisecond)
	defer initTicker.Stop()
	for {
		initReq.UnixTimeNano = time.Now().UnixNano()
		if err := agentClient.Init(capCtx, initReq); err == nil {
			break
		}
		select {
		case <-exitCh:
			return env.SnapshotResult{}, errors.New("sandbox: firecracker exited during golden init")
		case <-capCtx.Done():
			return env.SnapshotResult{}, capCtx.Err()
		case <-initTicker.C:
		}
	}
	_ = agentClient.Close()

	vmStatePath := filepath.Join(runDir, "vmstate")
	memPath := filepath.Join(runDir, "mem")
	if err := fc.pauseVM(capCtx); err != nil {
		return env.SnapshotResult{}, err
	}
	if err := fc.createSnapshot(capCtx, vmStatePath, memPath); err != nil {
		return env.SnapshotResult{}, err
	}

	killVM()
	if err := nbdAtt.Sync(); err != nil {
		return env.SnapshotResult{}, fmt.Errorf("sandbox: sync nbd for golden snapshot: %w", err)
	}
	if err := nbdAtt.Detach(); err != nil {
		return env.SnapshotResult{}, fmt.Errorf("sandbox: detach nbd for golden snapshot: %w", err)
	}

	diskDeltaPath := filepath.Join(runDir, "disk.delta")
	df, err := os.OpenFile(diskDeltaPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return env.SnapshotResult{}, fmt.Errorf("sandbox: create golden disk delta: %w", err)
	}
	blkRuns, exportErr := cowDisk.ExportDelta(df)
	closeErr := df.Close()
	if exportErr != nil {
		return env.SnapshotResult{}, fmt.Errorf("sandbox: export golden disk delta: %w", exportErr)
	}
	if closeErr != nil {
		return env.SnapshotResult{}, fmt.Errorf("sandbox: close golden disk delta: %w", closeErr)
	}

	_ = os.Remove(deltaPath)

	runs := make([]env.DiskDeltaRange, len(blkRuns))
	for i, r := range blkRuns {
		runs[i] = env.DiskDeltaRange{
			StartLBA:   r.StartLBA,
			BlockCount: r.BlockCount,
			Zeroed:     r.Zeroed,
		}
	}

	keepRunDir = true
	return env.SnapshotResult{
		KernelID:      c.kernelID,
		VMStatePath:   vmStatePath,
		MemPath:       memPath,
		DiskDeltaPath: diskDeltaPath,
		DiskDeltaRuns: runs,
		Cleanup:       func() error { return os.RemoveAll(runDir) },
	}, nil
}
