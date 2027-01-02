package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/ssh"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/blk"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
)

func (s *Store) pauseDir(id string) string {
	return filepath.Join(s.opts.StateDir, pausedStateSubdir, id)
}

func cleanupOrphanPausedDirs(ctx context.Context, db *pgxpool.Pool, pausedRoot string) error {
	if err := os.MkdirAll(pausedRoot, 0o755); err != nil {
		return fmt.Errorf("sandbox: create paused dir: %w", err)
	}
	ids, err := sqlcgen.New(db).ListPausedInstanceIDs(ctx)
	if err != nil {
		return fmt.Errorf("sandbox: list paused instances: %w", err)
	}
	keep := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		keep[id] = struct{}{}
	}
	entries, err := os.ReadDir(pausedRoot)
	if err != nil {
		return fmt.Errorf("sandbox: read paused dir: %w", err)
	}
	for _, entry := range entries {
		if _, ok := keep[entry.Name()]; !ok {
			_ = os.RemoveAll(filepath.Join(pausedRoot, entry.Name()))
		}
	}
	return nil
}

func (s *Store) Pause(ctx context.Context, id string) (Sandbox, error) {
	s.mu.Lock()
	if _, transitioning := s.transitions[id]; transitioning {
		s.mu.Unlock()
		return Sandbox{}, ErrTransitioning
	}
	if h, ok := s.active[id]; ok && h.stopping.CompareAndSwap(false, true) {
		delete(s.active, id)
		s.transitions[id] = StatePausing
		s.mu.Unlock()
		return s.pauseHandle(ctx, h)
	}
	s.mu.Unlock()

	sb, err := s.Get(ctx, id)
	if err != nil {
		return Sandbox{}, err
	}
	switch sb.State {
	case StatePaused:
		return sb, nil
	case StatePausing, StateResuming, StateSnapshotting, StateRollingBack:
		return Sandbox{}, ErrTransitioning
	default:
		return Sandbox{}, ErrNotRunning
	}
}

func (s *Store) pauseHandle(ctx context.Context, h *sandboxHandle) (Sandbox, error) {
	defer func() {
		s.mu.Lock()
		delete(s.transitions, h.id)
		s.mu.Unlock()
	}()

	pauseDir := s.pauseDir(h.id)
	stageDir := pauseDir + ".tmp"
	paused := false
	defer func() {
		if paused {
			return
		}
		_ = os.RemoveAll(stageDir)
		_ = h.cmd.Process.Kill()
		<-h.exitCh
		_ = h.cleanup(s.opts.DB, StateFailed, ReasonCrashed)
	}()

	affected, err := sqlcgen.New(s.opts.DB).TransitionInstanceState(ctx, sqlcgen.TransitionInstanceStateParams{
		ID:      h.id,
		State:   string(StateRunning),
		State_2: string(StatePausing),
	})
	if err != nil {
		return Sandbox{}, err
	}
	if affected == 0 {
		return Sandbox{}, ErrNotRunning
	}

	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: create pause staging dir: %w", err)
	}

	fc := newFirecrackerClient(filepath.Join(h.runDir, "api.sock"))
	if err := fc.pauseVM(ctx); err != nil {
		return Sandbox{}, err
	}
	if err := fc.createSnapshot(ctx, filepath.Join(stageDir, "vmstate"), filepath.Join(stageDir, "mem")); err != nil {
		return Sandbox{}, err
	}

	_ = h.cmd.Process.Kill()
	<-h.exitCh

	if err := h.nbdAtt.Sync(); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: sync nbd for pause: %w", err)
	}
	if err := h.nbdAtt.Detach(); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: detach nbd for pause: %w", err)
	}
	if err := h.cowDisk.Flush(); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: flush cow disk for pause: %w", err)
	}
	if err := h.cowDisk.SaveState(filepath.Join(stageDir, "rootfs.bitmap")); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: save cow bitmap for pause: %w", err)
	}
	if err := h.cowDisk.Close(); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: close cow disk for pause: %w", err)
	}
	if err := os.Rename(filepath.Join(h.runDir, "rootfs.delta"), filepath.Join(stageDir, "rootfs.delta")); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: seal rootfs delta: %w", err)
	}

	h.netMu.Lock()
	_ = h.net.Close()
	h.netMu.Unlock()
	_ = h.agentClient.Close()
	_ = h.uffdPager.Close()
	_ = h.fifoFile.Close()
	_ = h.cg.remove()
	_ = os.RemoveAll(h.runDir)

	if err := os.RemoveAll(pauseDir); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: remove previous pause dir: %w", err)
	}
	if err := os.Rename(stageDir, pauseDir); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: commit pause dir: %w", err)
	}

	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	row, err := sqlcgen.New(s.opts.DB).MarkInstancePaused(commitCtx, sqlcgen.MarkInstancePausedParams{
		ID:            h.id,
		PausedAtNs:    time.Now().UTC().UnixNano(),
		PauseKernelID: s.kernelID,
	})
	if err != nil {
		return Sandbox{}, err
	}
	paused = true
	return sandboxFromRow(row)
}

func (s *Store) Resume(ctx context.Context, id string) (Sandbox, error) {
	s.mu.RLock()
	_, transitioning := s.transitions[id]
	_, running := s.active[id]
	s.mu.RUnlock()
	if transitioning {
		return Sandbox{}, ErrTransitioning
	}
	if running {
		return s.Get(ctx, id)
	}

	row, err := sqlcgen.New(s.opts.DB).GetInstance(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Sandbox{}, ErrNotFound
	}
	if err != nil {
		return Sandbox{}, err
	}
	switch State(row.State) {
	case StateRunning:
		return sandboxFromRow(row)
	case StatePausing, StateResuming:
		return Sandbox{}, ErrTransitioning
	case StatePaused:
	default:
		return Sandbox{}, ErrNotRunning
	}
	if row.PauseKernelID != s.kernelID {
		return Sandbox{}, fmt.Errorf("%w: paused sandbox kernel %s != host kernel %s", env.ErrIncompatible, row.PauseKernelID, s.kernelID)
	}

	s.mu.Lock()
	if _, transitioning := s.transitions[id]; transitioning {
		s.mu.Unlock()
		return Sandbox{}, ErrTransitioning
	}
	if _, ok := s.active[id]; ok {
		s.mu.Unlock()
		return s.Get(ctx, id)
	}
	s.transitions[id] = StateResuming
	s.mu.Unlock()

	pauseDir := s.pauseDir(id)
	vmStatePath := filepath.Join(pauseDir, "vmstate")
	memPath := filepath.Join(pauseDir, "mem")
	pausedDeltaPath := filepath.Join(pauseDir, "rootfs.delta")
	bitmapPath := filepath.Join(pauseDir, "rootfs.bitmap")
	runDir := filepath.Join(s.opts.StateDir, id)
	runDeltaPath := filepath.Join(runDir, "rootfs.delta")

	var (
		dbResuming  bool
		sbNet       *sbnet.SandboxNet
		deltaMoved  bool
		vmResumed   bool
		cowDisk     *blk.COWDisk
		nbdAtt      *blk.NBDAttachment
		memSrc      *fileMemSource
		pager       *uffdPager
		cg          *cgroupHandle
		fifoFile    *os.File
		cmd         *exec.Cmd
		exitCh      chan struct{}
		agentClient *agentproto.Client
		started     bool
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
		} else if memSrc != nil {
			_ = memSrc.Close()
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
		if dbResuming {
			if !vmResumed {
				if deltaMoved {
					_ = os.Rename(runDeltaPath, pausedDeltaPath)
				}
				_ = os.RemoveAll(runDir)
				_, _ = sqlcgen.New(s.opts.DB).TransitionInstanceState(context.Background(), sqlcgen.TransitionInstanceStateParams{
					ID:      id,
					State:   string(StateResuming),
					State_2: string(StatePaused),
				})
			} else {
				_ = os.RemoveAll(runDir)
				_ = os.RemoveAll(pauseDir)
				_ = sqlcgen.New(s.opts.DB).UpdateInstanceStateIfActive(context.Background(), sqlcgen.UpdateInstanceStateIfActiveParams{
					ID:          id,
					State:       string(StateFailed),
					ErrorReason: string(ReasonCrashed),
					StoppedAtNs: time.Now().UTC().UnixNano(),
				})
			}
		}
		s.mu.Lock()
		delete(s.transitions, id)
		s.mu.Unlock()
	}()

	affected, err := sqlcgen.New(s.opts.DB).TransitionInstanceState(ctx, sqlcgen.TransitionInstanceStateParams{
		ID:      id,
		State:   string(StatePaused),
		State_2: string(StateResuming),
	})
	if err != nil {
		return Sandbox{}, err
	}
	if affected == 0 {
		return Sandbox{}, ErrTransitioning
	}
	dbResuming = true

	var policy sbnet.Policy
	if err := json.Unmarshal(row.NetworkJson, &policy); err != nil {
		return Sandbox{}, err
	}
	baseImg, err := s.opts.Envs.OpenImage(ctx, row.EnvName, row.EnvVersion, layer.DefaultPlatform(), 0)
	if err != nil {
		return Sandbox{}, err
	}
	sbNet, err = s.netMgr.Setup(ctx, policy)
	if err != nil {
		return Sandbox{}, err
	}
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return Sandbox{}, err
	}
	if err := os.Rename(pausedDeltaPath, runDeltaPath); err != nil {
		return Sandbox{}, fmt.Errorf("sandbox: restore rootfs delta: %w", err)
	}
	deltaMoved = true

	cowDisk, err = blk.ReopenCOWDisk(baseImg, runDeltaPath, bitmapPath)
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
	memSrc, err = openFileMemSource(memPath)
	if err != nil {
		return Sandbox{}, err
	}
	uffdSockPath := filepath.Join(runDir, "uffd.sock")
	pager, err = startUFFDPager(uffdSockPath, memSrc)
	if err != nil {
		return Sandbox{}, err
	}
	cg, err = createCgroup(id, int(row.Vcpu), int(row.MemoryMb))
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
	if err := cg.isolateVCPUs(cmd.Process.Pid, int(row.Vcpu)); err != nil {
		return Sandbox{}, err
	}
	vmResumed = true
	if err := fc.resumeVM(ctx); err != nil {
		return Sandbox{}, err
	}

	agentClient = agentproto.NewClient(vsockPath)
	clockTicker := time.NewTicker(20 * time.Millisecond)
	defer clockTicker.Stop()
	for {
		attemptCtx, attemptCancel := context.WithTimeout(ctx, time.Second)
		err := agentClient.Init(attemptCtx, agentproto.InitRequest{UnixTimeNano: time.Now().UnixNano()})
		attemptCancel()
		if err == nil {
			break
		}
		select {
		case <-exitCh:
			return Sandbox{}, errors.New("sandbox: firecracker exited during clock sync")
		case <-ctx.Done():
			return Sandbox{}, ctx.Err()
		case <-clockTicker.C:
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
	resumedRow, err := sqlcgen.New(s.opts.DB).MarkInstanceResumed(ctx, sqlcgen.MarkInstanceResumedParams{
		ID:          id,
		HostIp:      sbNet.Slot.HostIP.String(),
		ExpiresAtNs: expiresAtNs,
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
		idleTimeout: time.Duration(resumedRow.IdleTimeoutNs),
		lifecycle: LifecyclePolicy{
			OnTimeout:  TimeoutAction(resumedRow.OnTimeout),
			AutoResume: resumedRow.AutoResume,
		},
		accessToken: resumedRow.AccessToken,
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

	sb, err := sandboxFromRow(resumedRow)
	if err != nil {
		return Sandbox{}, err
	}
	sb.LastActiveAt = now
	return sb, nil
}

func (s *Store) authorizePausedSSH(sandboxID string, match func(context.Context, sqlcgen.SandboxInstance) bool) bool {
	if s.opts.DB == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	row, err := sqlcgen.New(s.opts.DB).GetInstance(ctx, sandboxID)
	if err != nil || State(row.State) != StatePaused || !row.AutoResume {
		return false
	}
	if !match(ctx, row) {
		return false
	}
	_, err = s.Resume(ctx, sandboxID)
	return err == nil
}
