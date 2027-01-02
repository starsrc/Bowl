package sandbox

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"golang.org/x/crypto/ssh"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/blk"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
	"github.com/starsrc/bowl/pkg/idval"
)

type SnapshotSpec struct {
	EnvName    string
	EnvVersion string
}

type RollbackSpec struct {
	EnvName    string
	EnvVersion string
}

func (s *Store) Snapshot(ctx context.Context, id string, spec SnapshotSpec) (env.Version, error) {
	if spec.EnvName != "" {
		if err := idval.Validate(spec.EnvName, "env name", ErrInvalidInput); err != nil {
			return env.Version{}, err
		}
	}
	targetVersion := spec.EnvVersion
	if targetVersion == "" {
		u := uuid.New()
		targetVersion = "snap-" + hex.EncodeToString(u[:8])
	} else {
		if err := idval.Validate(targetVersion, "version", ErrInvalidInput); err != nil {
			return env.Version{}, err
		}
		if targetVersion == "latest" {
			return env.Version{}, fmt.Errorf("%w: version %q is reserved", ErrInvalidInput, targetVersion)
		}
	}

	var h *sandboxHandle
	s.mu.Lock()
	if _, transitioning := s.transitions[id]; transitioning {
		s.mu.Unlock()
		return env.Version{}, ErrTransitioning
	}
	if active, ok := s.active[id]; ok && !active.stopping.Load() {
		h = active
	}
	s.transitions[id] = StateSnapshotting
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.transitions, id)
		s.mu.Unlock()
	}()

	row, err := sqlcgen.New(s.opts.DB).GetInstance(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return env.Version{}, ErrNotFound
	}
	if err != nil {
		return env.Version{}, err
	}
	if h != nil {
		return s.snapshotRunning(ctx, h, row, spec.EnvName, targetVersion)
	}
	switch State(row.State) {
	case StatePausing, StateResuming:
		return env.Version{}, ErrTransitioning
	case StatePaused:
		return s.snapshotPaused(ctx, row, spec.EnvName, targetVersion)
	default:
		return env.Version{}, ErrNotRunning
	}
}

func (s *Store) snapshotRunning(ctx context.Context, h *sandboxHandle, row sqlcgen.SandboxInstance, targetEnvName, targetVersion string) (env.Version, error) {
	u := uuid.New()
	stageDir := filepath.Join(s.opts.StateDir, "snap-"+hex.EncodeToString(u[:8]))
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		return env.Version{}, fmt.Errorf("sandbox: create snapshot staging dir: %w", err)
	}
	defer os.RemoveAll(stageDir)

	vmStatePath := filepath.Join(stageDir, "vmstate")
	memPath := filepath.Join(stageDir, "mem")
	diskDeltaPath := filepath.Join(stageDir, "disk.delta")

	runs, resumeErr, err := func() (runs []env.DiskDeltaRange, resumeErr, err error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.stopping.Load() {
			return nil, nil, ErrNotRunning
		}

		fc := newFirecrackerClient(filepath.Join(h.runDir, "api.sock"))
		if err = fc.pauseVM(ctx); err != nil {
			return nil, nil, err
		}
		vmPaused := true
		resumeVM := func() error {
			if !vmPaused {
				return nil
			}
			vmPaused = false
			resCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := fc.resumeVM(resCtx); err != nil {
				return err
			}
			_ = h.agentClient.Init(resCtx, agentproto.InitRequest{UnixTimeNano: time.Now().UnixNano()})
			return nil
		}
		defer func() {
			if err := resumeVM(); err != nil {
				resumeErr = err
			}
		}()

		if err = fc.createSnapshot(ctx, vmStatePath, memPath); err != nil {
			return nil, nil, err
		}
		if err = h.nbdAtt.Sync(); err != nil {
			return nil, nil, fmt.Errorf("sandbox: sync nbd for snapshot: %w", err)
		}
		if runs, err = exportCOWDiskDelta(h.cowDisk, diskDeltaPath); err != nil {
			return nil, nil, err
		}
		if err = resumeVM(); err != nil {
			return nil, err, err
		}
		return runs, nil, nil
	}()
	if resumeErr != nil {
		if h.stopping.CompareAndSwap(false, true) {
			s.mu.Lock()
			delete(s.active, h.id)
			s.mu.Unlock()
			_ = h.cmd.Process.Kill()
			<-h.exitCh
			_ = h.cleanup(s.opts.DB, StateFailed, ReasonCrashed)
		}
		return env.Version{}, resumeErr
	}
	if err != nil {
		return env.Version{}, err
	}
	h.lastActiveNs.Store(time.Now().UTC().UnixNano())

	if targetEnvName == "" {
		targetEnvName = row.EnvName
	}
	return s.opts.Envs.PublishSnapshot(ctx, env.PublishSnapshotRequest{
		SourceEnvName:    row.EnvName,
		SourceEnvVersion: row.EnvVersion,
		Platform:         layer.DefaultPlatform(),
		TargetEnvName:    targetEnvName,
		TargetVersion:    targetVersion,
		Snapshot: env.SnapshotResult{
			KernelID:      s.kernelID,
			VMStatePath:   vmStatePath,
			MemPath:       memPath,
			DiskDeltaPath: diskDeltaPath,
			DiskDeltaRuns: runs,
		},
	})
}

func (s *Store) snapshotPaused(ctx context.Context, row sqlcgen.SandboxInstance, targetEnvName, targetVersion string) (env.Version, error) {
	u := uuid.New()
	stageDir := filepath.Join(s.opts.StateDir, "snap-"+hex.EncodeToString(u[:8]))
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		return env.Version{}, fmt.Errorf("sandbox: create snapshot staging dir: %w", err)
	}
	defer os.RemoveAll(stageDir)

	platform := layer.DefaultPlatform()
	baseImg, err := s.opts.Envs.OpenImage(ctx, row.EnvName, row.EnvVersion, platform, 0)
	if err != nil {
		return env.Version{}, err
	}
	pauseDir := s.pauseDir(row.ID)
	cowDisk, err := blk.ReopenCOWDisk(baseImg, filepath.Join(pauseDir, "rootfs.delta"), filepath.Join(pauseDir, "rootfs.bitmap"))
	if err != nil {
		return env.Version{}, err
	}
	diskDeltaPath := filepath.Join(stageDir, "disk.delta")
	runs, err := exportCOWDiskDelta(cowDisk, diskDeltaPath)
	_ = cowDisk.Close()
	if err != nil {
		return env.Version{}, err
	}

	if targetEnvName == "" {
		targetEnvName = row.EnvName
	}
	return s.opts.Envs.PublishSnapshot(ctx, env.PublishSnapshotRequest{
		SourceEnvName:    row.EnvName,
		SourceEnvVersion: row.EnvVersion,
		Platform:         platform,
		TargetEnvName:    targetEnvName,
		TargetVersion:    targetVersion,
		Snapshot: env.SnapshotResult{
			KernelID:      row.PauseKernelID,
			VMStatePath:   filepath.Join(pauseDir, "vmstate"),
			MemPath:       filepath.Join(pauseDir, "mem"),
			DiskDeltaPath: diskDeltaPath,
			DiskDeltaRuns: runs,
		},
	})
}

func exportCOWDiskDelta(cowDisk *blk.COWDisk, diskDeltaPath string) ([]env.DiskDeltaRange, error) {
	df, err := os.OpenFile(diskDeltaPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("sandbox: create snapshot disk delta: %w", err)
	}
	blkRuns, exportErr := cowDisk.ExportDelta(df)
	closeErr := df.Close()
	if exportErr != nil {
		return nil, fmt.Errorf("sandbox: export snapshot disk delta: %w", exportErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("sandbox: close snapshot disk delta: %w", closeErr)
	}
	runs := make([]env.DiskDeltaRange, len(blkRuns))
	for i, r := range blkRuns {
		runs[i] = env.DiskDeltaRange{
			StartLBA:   r.StartLBA,
			BlockCount: r.BlockCount,
			Zeroed:     r.Zeroed,
		}
	}
	return runs, nil
}

func (s *Store) Rollback(ctx context.Context, id string, spec RollbackSpec) (Sandbox, error) {
	if spec.EnvName != "" {
		if err := idval.Validate(spec.EnvName, "env name", ErrInvalidInput); err != nil {
			return Sandbox{}, err
		}
	}

	var oldHandle *sandboxHandle
	s.mu.Lock()
	if _, transitioning := s.transitions[id]; transitioning {
		s.mu.Unlock()
		return Sandbox{}, ErrTransitioning
	}
	if active, ok := s.active[id]; ok && !active.stopping.Load() {
		oldHandle = active
	}
	s.transitions[id] = StateRollingBack
	s.mu.Unlock()

	runDir := filepath.Join(s.opts.StateDir, id)
	pauseDir := s.pauseDir(id)
	var (
		dbTransitioned bool
		sbNet          *sbnet.SandboxNet
		cowDisk        *blk.COWDisk
		nbdAtt         *blk.NBDAttachment
		pager          *uffdPager
		cg             *cgroupHandle
		fifoFile       *os.File
		cmd            *exec.Cmd
		exitCh         chan struct{}
		agentClient    *agentproto.Client
		started        bool
	)
	defer func() {
		if started {
			return
		}
		if cmd != nil {
			_ = cmd.Process.Kill()
			<-exitCh
		}
		if pager != nil {
			_ = pager.Close()
		}
		if agentClient != nil {
			_ = agentClient.Close()
		}
		if fifoFile != nil {
			_ = fifoFile.Close()
		}
		if cg != nil {
			_ = cg.remove()
		}
		if sbNet != nil {
			_ = sbNet.Close()
		}
		if nbdAtt != nil {
			_ = nbdAtt.Detach()
		}
		if cowDisk != nil {
			_ = cowDisk.Close()
		}
		if dbTransitioned {
			_ = os.RemoveAll(runDir)
			_ = os.RemoveAll(pauseDir)
			_ = sqlcgen.New(s.opts.DB).UpdateInstanceStateIfActive(context.Background(), sqlcgen.UpdateInstanceStateIfActiveParams{
				ID:          id,
				State:       string(StateFailed),
				ErrorReason: string(ReasonCrashed),
				StoppedAtNs: time.Now().UTC().UnixNano(),
			})
		}
		s.mu.Lock()
		delete(s.transitions, id)
		s.mu.Unlock()
	}()

	row, err := sqlcgen.New(s.opts.DB).GetInstance(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Sandbox{}, ErrNotFound
	}
	if err != nil {
		return Sandbox{}, err
	}
	switch State(row.State) {
	case StatePausing, StateResuming:
		return Sandbox{}, ErrTransitioning
	case StateRunning, StatePaused:
	default:
		return Sandbox{}, ErrNotRunning
	}

	targetEnvName := spec.EnvName
	if targetEnvName == "" {
		targetEnvName = row.EnvName
	}
	snap, err := s.opts.Envs.OpenGoldenSnapshot(ctx, targetEnvName, spec.EnvVersion, layer.DefaultPlatform())
	if err != nil {
		if errors.Is(err, env.ErrNotFound) {
			return Sandbox{}, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		if errors.Is(err, env.ErrInvalidInput) {
			return Sandbox{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return Sandbox{}, err
	}
	envVer := snap.Version
	if envVer.GoldenSnapshot.KernelID == "" {
		return Sandbox{}, fmt.Errorf("%w: env %s:%s has no golden snapshot", env.ErrIncompatible, envVer.EnvName, envVer.Version)
	}
	if envVer.GoldenSnapshot.KernelID != s.kernelID {
		return Sandbox{}, fmt.Errorf("%w: env golden kernel %s != host kernel %s", env.ErrIncompatible, envVer.GoldenSnapshot.KernelID, s.kernelID)
	}
	vmState, err := snap.ReadVMState(ctx)
	if err != nil {
		return Sandbox{}, err
	}

	var policy sbnet.Policy
	if err := json.Unmarshal(row.NetworkJson, &policy); err != nil {
		return Sandbox{}, err
	}
	var sandboxEnv map[string]string
	if err := json.Unmarshal(row.EnvJson, &sandboxEnv); err != nil {
		return Sandbox{}, err
	}

	expectedDBState := string(StatePaused)
	if oldHandle != nil {
		expectedDBState = string(StateRunning)
	}
	affected, err := sqlcgen.New(s.opts.DB).BeginInstanceRollback(ctx, sqlcgen.BeginInstanceRollbackParams{
		ID:         id,
		State:      expectedDBState,
		EnvName:    envVer.EnvName,
		EnvVersion: envVer.Version,
	})
	if err != nil {
		return Sandbox{}, err
	}
	if affected == 0 {
		return Sandbox{}, ErrNotRunning
	}
	dbTransitioned = true

	if oldHandle != nil && oldHandle.stopping.CompareAndSwap(false, true) {
		s.mu.Lock()
		delete(s.active, id)
		s.mu.Unlock()
		_ = oldHandle.cmd.Process.Kill()
		<-oldHandle.exitCh
		oldHandle.netMu.Lock()
		_ = oldHandle.net.Close()
		oldHandle.netMu.Unlock()
		_ = oldHandle.agentClient.Close()
		_ = oldHandle.uffdPager.Close()
		_ = oldHandle.fifoFile.Close()
		_ = oldHandle.cg.remove()
		_ = oldHandle.nbdAtt.Detach()
		_ = oldHandle.cowDisk.Close()
	}
	_ = os.RemoveAll(runDir)
	_ = os.RemoveAll(pauseDir)

	sbNet, err = s.netMgr.Setup(ctx, policy)
	if err != nil {
		return Sandbox{}, err
	}
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return Sandbox{}, err
	}
	cowDisk, err = blk.OpenCOWDisk(snap.Image, filepath.Join(runDir, "rootfs.delta"))
	if err != nil {
		return Sandbox{}, err
	}
	nbdAtt, err = s.nbdPool.Attach(ctx, cowDisk)
	if err != nil {
		return Sandbox{}, err
	}
	if err := os.Symlink(nbdAtt.DevicePath, filepath.Join(runDir, "rootfs")); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: symlink rootfs: %w", err)
	}
	vmStatePath := filepath.Join(runDir, "vmstate")
	if err := os.WriteFile(vmStatePath, vmState, 0o600); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: write vmstate: %w", err)
	}
	uffdSockPath := filepath.Join(runDir, "uffd.sock")
	pager, err = startUFFDPager(uffdSockPath, snap)
	if err != nil {
		return Sandbox{}, err
	}
	cg, err = createCgroup(id, envVer.VCPU, envVer.MemoryMB)
	if err != nil {
		return Sandbox{}, err
	}
	metricsFIFOPath := filepath.Join(runDir, "metrics.fifo")
	fifoFile, err = openMetricsFIFO(metricsFIFOPath)
	if err != nil {
		return Sandbox{}, err
	}
	apiSock := filepath.Join(runDir, "api.sock")
	vsockPath := filepath.Join(runDir, "vsock.sock")

	cmd, err = startFirecracker(s.fcBin, apiSock, cg, sbNet.NetNSFD())
	if err != nil {
		return Sandbox{}, err
	}
	exitCh = make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exitCh)
	}()

	sockTicker := time.NewTicker(10 * time.Millisecond)
	defer sockTicker.Stop()
	for {
		if _, statErr := os.Stat(apiSock); statErr == nil {
			break
		}
		select {
		case <-exitCh:
			return Sandbox{}, errors.New("sandbox: firecracker exited before api socket ready")
		case <-ctx.Done():
			return Sandbox{}, ctx.Err()
		case <-sockTicker.C:
		}
	}

	fc := newFirecrackerClient(apiSock)
	if err := fc.loadSnapshot(ctx, vmStatePath, uffdSockPath, metricsFIFOPath); err != nil {
		return Sandbox{}, err
	}
	if err := cg.isolateVCPUs(cmd.Process.Pid, envVer.VCPU); err != nil {
		return Sandbox{}, err
	}
	if err := fc.resumeVM(ctx); err != nil {
		return Sandbox{}, err
	}

	agentClient = agentproto.NewClient(vsockPath)
	mergedEnv := make(map[string]string, len(envVer.Runtime.Env)+len(sandboxEnv)+1)
	maps.Copy(mergedEnv, envVer.Runtime.Env)
	if len(envVer.Runtime.Path) > 0 {
		joined := strings.Join(envVer.Runtime.Path, ":")
		if prev := mergedEnv["PATH"]; prev != "" {
			mergedEnv["PATH"] = joined + ":" + prev
		} else {
			mergedEnv["PATH"] = joined
		}
	}
	maps.Copy(mergedEnv, sandboxEnv)

	initReq := agentproto.InitRequest{
		SandboxID: id,
		Env:       mergedEnv,
		Workdir:   envVer.Runtime.Workdir,
		User:      envVer.Runtime.User,
		Network: &agentproto.GuestNetConfig{
			IP:         sbnet.GuestCIDR,
			Gateway:    sbnet.TapGatewayIP,
			DNSServers: []string{sbnet.TapGatewayIP},
		},
	}
	initTicker := time.NewTicker(20 * time.Millisecond)
	defer initTicker.Stop()
	for {
		attemptCtx, attemptCancel := context.WithTimeout(ctx, time.Second)
		initReq.UnixTimeNano = time.Now().UnixNano()
		err := agentClient.Init(attemptCtx, initReq)
		attemptCancel()
		if err == nil {
			break
		}
		select {
		case <-exitCh:
			return Sandbox{}, errors.New("sandbox: firecracker exited during guest init")
		case <-ctx.Done():
			return Sandbox{}, ctx.Err()
		case <-initTicker.C:
		}
	}

	sshKeyRows, err := sqlcgen.New(s.opts.DB).ListSSHKeys(ctx, id)
	if err != nil {
		return Sandbox{}, err
	}
	sshKeys := make(map[string][]byte, len(sshKeyRows))
	for _, kr := range sshKeyRows {
		pub, _, _, _, parseErr := ssh.ParseAuthorizedKey([]byte(kr.PublicKey))
		if parseErr != nil {
			return Sandbox{}, parseErr
		}
		sshKeys[kr.ID] = pub.Marshal()
	}

	now := time.Now().UTC()
	var expiresAt time.Time
	var expiresAtNs int64
	if row.TtlNs > 0 {
		expiresAt = now.Add(time.Duration(row.TtlNs))
		expiresAtNs = expiresAt.UnixNano()
	}
	updatedRow, err := sqlcgen.New(s.opts.DB).MarkInstanceRolledBack(ctx, sqlcgen.MarkInstanceRolledBackParams{
		ID:              id,
		EnvName:         envVer.EnvName,
		EnvVersion:      envVer.Version,
		Vcpu:            int32(envVer.VCPU),
		MemoryMb:        int32(envVer.MemoryMB),
		RootfsSizeBytes: envVer.DiskSizeBytes,
		HostIp:          sbNet.Slot.HostIP.String(),
		ExpiresAtNs:     expiresAtNs,
	})
	if err != nil {
		return Sandbox{}, err
	}

	s.mu.Lock()
	ring := s.rings[id]
	if ring == nil {
		ring = newMetricRing(s.opts.MetricsRetentionPoints)
		s.rings[id] = ring
	}
	h := &sandboxHandle{
		id:          id,
		cmd:         cmd,
		exitCh:      exitCh,
		agentClient: agentClient,
		uffdPager:   pager,
		nbdAtt:      nbdAtt,
		cowDisk:     cowDisk,
		cg:          cg,
		net:         sbNet,
		fifoFile:    fifoFile,
		runDir:      runDir,
		pauseDir:    pauseDir,
		ring:        ring,
		expiresAt:   expiresAt,
		idleTimeout: time.Duration(updatedRow.IdleTimeoutNs),
		lifecycle: LifecyclePolicy{
			OnTimeout:  TimeoutAction(updatedRow.OnTimeout),
			AutoResume: updatedRow.AutoResume,
		},
		accessToken: updatedRow.AccessToken,
		sshKeys:     sshKeys,
	}
	h.lastActiveNs.Store(now.UnixNano())
	delete(s.transitions, id)
	s.active[id] = h
	started = true
	s.mu.Unlock()

	go func() {
		<-h.exitCh
		if !h.stopping.CompareAndSwap(false, true) {
			return
		}
		reason := ReasonCrashed
		if h.cg.oomKilled() {
			reason = ReasonOOMKilled
		}
		s.mu.Lock()
		delete(s.active, h.id)
		s.mu.Unlock()
		_ = h.cleanup(s.opts.DB, StateFailed, reason)
	}()

	sb, err := sandboxFromRow(updatedRow)
	if err != nil {
		return Sandbox{}, err
	}
	sb.LastActiveAt = now
	return sb, nil
}
