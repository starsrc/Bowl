package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

const (
	liveFreezeTimeout     = 2 * time.Second
	shutdownFreezeTimeout = 10 * time.Second
	thawTimeout           = 5 * time.Second
	minHeartbeatInterval  = 20 * time.Millisecond
)

type blockSnapshotter interface {
	Snapshot() (*volume.BlockSnapshot, error)
	AbortSnapshot(*volume.BlockSnapshot) error
}

type CommitOptions = volume.CommitOptions

type ForkOptions struct {
	NewBranch      string
	ID             ID
	ReadOnly       bool
	EgressPolicyID egress.PolicyID
	InlineEgress   *egress.Policy
	InlineSecrets  []egress.InlineSecret
	VCPUCount      int
	MemSizeMiB     int
	KernelImage    string
	KernelBootArgs string
	AgentPort      uint32
	ExposedPorts   []uint16
	Ingress        *IngressOptions
	Env            map[string]string
}

type runtimeResources struct {
	id                ID
	ingressRegistered bool
	agent             *agentproto.Client
	vm                vmm.VM
	blkServer         vhostblk.Server
	egressAttached    bool
	hbCancel          context.CancelFunc
	hbDone            chan struct{}
	blk               *volume.BlockMount
	workDir           string
	chrootInstanceDir string
	vhostSocket       string
	vsockSocket       string
	vsockCID          uint32
}

func (m *Manager) CommitActiveMount(ctx context.Context, id ID, opts volume.CommitOptions) (res volume.Commit, retErr error) {
	start := time.Now()
	defer func() {
		m.logOp(ctx, "sandbox.commit_active_mount", retErr,
			"sandbox_id", string(id),
			"commit_id", string(res.ID),
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}()

	if ctx == nil {
		return volume.Commit{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return volume.Commit{}, err
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return volume.Commit{}, err
	}
	if inst.readOnly {
		return volume.Commit{}, ErrReadOnly
	}

	inst.commitMu.Lock()
	defer inst.commitMu.Unlock()
	if inst.isDestroyed() {
		return volume.Commit{}, ErrNotRunning
	}

	snap, err := m.quiesceAndSnapshot(ctx, inst, liveFreezeTimeout)
	if err != nil {
		return volume.Commit{}, wrapSubpackageErr("commit", err)
	}

	return inst.blk.Commit(ctx, snap, opts)
}

func (m *Manager) quiesceAndSnapshot(ctx context.Context, inst *instance, freezeTimeout time.Duration) (*volume.BlockSnapshot, error) {
	return m.quiesceAndSnapshotWith(ctx, inst.id, inst.agent, inst.blk, freezeTimeout)
}

func (m *Manager) quiesceAndSnapshotWith(
	ctx context.Context,
	id ID,
	agent *agentproto.Client,
	blk blockSnapshotter,
	freezeTimeout time.Duration,
) (*volume.BlockSnapshot, error) {
	if _, err := agent.FreezeWithTimeout(ctx, "/", freezeTimeout); err != nil {
		if !errors.Is(err, agentproto.ErrClosed) {
			thawCtx, thawCancel := context.WithTimeout(context.Background(), thawTimeout)
			_, thawErr := agent.Thaw(thawCtx, "/")
			thawCancel()
			if thawErr != nil {
				m.log().Warn("sandbox.freeze_fallback_thaw_failed",
					"sandbox_id", string(id),
					"freeze_error", err,
					"thaw_error", thawErr,
				)
			}
		}
		return nil, err
	}

	snap, snapErr := blk.Snapshot()

	thawCtx, thawCancel := context.WithTimeout(context.Background(), thawTimeout)
	thawResp, thawErr := agent.Thaw(thawCtx, "/")
	thawCancel()

	if snapErr != nil {
		if thawErr != nil {
			m.log().Warn("sandbox.quiesce_thaw_failed", "sandbox_id", string(id), "error", thawErr)
		}
		return nil, snapErr
	}
	if thawErr != nil {
		_ = blk.AbortSnapshot(snap)
		return nil, thawErr
	}
	if thawResp.AlreadyThawed {
		_ = blk.AbortSnapshot(snap)
		return nil, fmt.Errorf("%w: guest filesystem thawed before snapshot completed", ErrUpstream)
	}
	return snap, nil
}

func (m *Manager) Fork(ctx context.Context, id ID, opts ForkOptions) (res Sandbox, retErr error) {
	start := time.Now()
	defer func() {
		m.logOp(ctx, "sandbox.fork", retErr,
			"sandbox_id", string(id),
			"child_sandbox_id", string(res.ID),
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}()

	if ctx == nil {
		return Sandbox{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Sandbox{}, err
	}
	if err := volume.ValidateRefName(opts.NewBranch); err != nil {
		return Sandbox{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return Sandbox{}, err
	}

	fromRef := inst.branch
	if fromRef == "" {
		fromRef = string(inst.commitID)
	}
	if fromRef == "" {
		return Sandbox{}, fmt.Errorf("%w: sandbox %s has no source branch or commit", ErrInvalidInput, id)
	}

	if _, err := m.volumes.CreateBranch(ctx, inst.volumeID, opts.NewBranch, fromRef); err != nil {
		return Sandbox{}, err
	}

	child, err := m.Create(ctx, CreateOptions{
		ID: opts.ID,
		Existing: &ExistingVolumeSpec{
			VolumeID: inst.volumeID,
			Branch:   opts.NewBranch,
			ReadOnly: opts.ReadOnly,
		},
		EgressPolicyID: opts.EgressPolicyID,
		InlineEgress:   opts.InlineEgress,
		InlineSecrets:  opts.InlineSecrets,
		VCPUCount:      opts.VCPUCount,
		MemSizeMiB:     opts.MemSizeMiB,
		KernelImage:    opts.KernelImage,
		KernelBootArgs: opts.KernelBootArgs,
		AgentPort:      opts.AgentPort,
		ExposedPorts:   opts.ExposedPorts,
		Ingress:        opts.Ingress,
		Env:            opts.Env,
	})
	if err != nil {
		cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		if delErr := m.volumes.DeleteBranch(cleanCtx, inst.volumeID, opts.NewBranch); delErr != nil {
			m.log().Warn("sandbox.fork_rollback_branch_failed",
				"sandbox_id", string(id),
				"volume_id", string(inst.volumeID),
				"branch", opts.NewBranch,
				"error", delErr,
			)
		}
		cancel()
		return Sandbox{}, wrapSubpackageErr("fork", err)
	}
	return child, nil
}

func (m *Manager) Destroy(ctx context.Context, id ID) (retErr error) {
	start := time.Now()
	defer func() {
		m.logOp(ctx, "sandbox.destroy", retErr,
			"sandbox_id", string(id),
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}()

	if ctx == nil {
		return ErrNilContext
	}
	if err := id.Validate(); err != nil {
		return err
	}

	m.mu.Lock()
	inst, ok := m.sandboxes[id]
	_, creating := m.creating[id]
	if !ok {
		m.mu.Unlock()
		if creating {
			return ErrNotFound
		}
		return m.lookupPersistedNotRunning(ctx, id)
	}
	delete(m.sandboxes, id)
	m.mu.Unlock()

	return wrapSubpackageErr("destroy", m.teardownInstance(ctx, inst))
}

func (m *Manager) teardownInstance(ctx context.Context, inst *instance) error {
	stoppedAt := time.Now().UTC()
	if !inst.markDestroyed(stoppedAt) {
		return nil
	}

	if inst.flushCancel != nil {
		inst.flushCancel()
		<-inst.flushDone
	}
	if inst.blk != nil {
		inst.blk.SetDirtyThresholdCallback(0, nil)
	}

	inst.commitMu.Lock()

	var (
		errs []error
		snap *volume.BlockSnapshot
	)
	if !inst.readOnly && inst.blk != nil && inst.agent != nil {
		freezeCtx, freezeCancel := context.WithTimeout(context.Background(), shutdownFreezeTimeout)
		_, freezeErr := inst.agent.FreezeWithTimeout(freezeCtx, "/", shutdownFreezeTimeout)
		freezeCancel()
		if freezeErr != nil {
			m.flushStats.shutdownFlushSkipped.Add(1)
			m.log().Warn("sandbox.shutdown_freeze_failed",
				"sandbox_id", string(inst.id),
				"error", freezeErr,
			)
		} else {
			var snapErr error
			snap, snapErr = inst.blk.Snapshot()
			if snapErr != nil {
				m.flushStats.shutdownFlushErrors.Add(1)
				m.log().Warn("sandbox.shutdown_snapshot_failed",
					"sandbox_id", string(inst.id),
					"error", snapErr,
				)
				errs = append(errs, snapErr)
			}
		}
	}

	stopCleanCtx, stopCleanCancel := context.WithTimeout(context.Background(), cleanupTimeout)
	stopCtx := ctx
	if stopCtx.Err() != nil {
		stopCtx = stopCleanCtx
	}

	res := runtimeResources{
		id:                inst.id,
		ingressRegistered: inst.ingressRegistered,
		agent:             inst.agent,
		vm:                inst.vm,
		blkServer:         inst.blkServer,
		egressAttached:    inst.egressAtt != nil,
		hbCancel:          inst.hbCancel,
		hbDone:            inst.hbDone,
		blk:               inst.blk,
		workDir:           inst.workDir,
		chrootInstanceDir: inst.chrootInstanceDir,
		vhostSocket:       inst.vhostSocket,
		vsockSocket:       inst.vsockSocket,
		vsockCID:          inst.vsockCID,
	}
	onErr := func(_ string, err error) {
		errs = append(errs, err)
	}

	m.stopRuntimeIO(stopCtx, stopCleanCtx, res, onErr)
	stopCleanCancel()

	if snap != nil {
		flushCtx, flushCancel := context.WithTimeout(context.Background(), m.effectiveShutdownFlushTimeout())
		flushStart := time.Now()
		flushErr := inst.blk.FlushSnapshot(flushCtx, snap)
		flushDur := time.Since(flushStart)
		flushCancel()
		m.flushStats.shutdownFlushTotalDurationNs.Add(flushDur.Nanoseconds())
		if flushErr != nil {
			m.flushStats.shutdownFlushErrors.Add(1)
			m.log().Warn("sandbox.shutdown_flush_failed",
				"sandbox_id", string(inst.id),
				"duration_ms", flushDur.Milliseconds(),
				"error", flushErr,
			)
			errs = append(errs, flushErr)
		} else {
			m.flushStats.shutdownFlushCount.Add(1)
		}
	}

	inst.commitMu.Unlock()

	releaseCleanCtx, releaseCleanCancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer releaseCleanCancel()

	m.releaseRuntimeResources(releaseCleanCtx, res, onErr)

	if err := m.markPersistedStopped(releaseCleanCtx, inst.id, stoppedAt); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (m *Manager) cleanupRuntimeResources(
	stopCtx, cleanCtx context.Context,
	res runtimeResources,
	onErr func(step string, err error),
) {
	m.stopRuntimeIO(stopCtx, cleanCtx, res, onErr)
	m.releaseRuntimeResources(cleanCtx, res, onErr)
}

func (m *Manager) stopRuntimeIO(
	stopCtx, cleanCtx context.Context,
	res runtimeResources,
	onErr func(step string, err error),
) {
	if res.ingressRegistered && m.ingressStore != nil {
		m.ingressStore.Unregister(string(res.id))
	}
	if res.agent != nil {
		if err := res.agent.Close(); err != nil {
			onErr("close_agent", err)
		}
	}
	if res.vm != nil {
		if err := res.vm.Stop(stopCtx); err != nil {
			onErr("stop_vm", err)
		}
	}
	if res.blkServer != nil {
		if err := res.blkServer.Close(); err != nil {
			onErr("close_block_server", err)
		}
	}
	if res.egressAttached && m.egressMgr != nil {
		if err := m.egressMgr.Detach(cleanCtx, string(res.id)); err != nil {
			onErr("detach_egress", err)
		}
	}
}

func (m *Manager) releaseRuntimeResources(
	cleanCtx context.Context,
	res runtimeResources,
	onErr func(step string, err error),
) {
	if res.hbCancel != nil {
		res.hbCancel()
		<-res.hbDone
	}
	if res.blk != nil {
		if err := res.blk.Close(cleanCtx); err != nil {
			onErr("close_block_mount", err)
		}
	}
	if res.vhostSocket != "" {
		_ = os.Remove(res.vhostSocket)
	}
	if res.vsockSocket != "" {
		_ = os.Remove(res.vsockSocket)
	}
	if res.workDir != "" {
		if err := os.RemoveAll(res.workDir); err != nil {
			onErr("remove_work_dir", err)
		}
	}
	if res.chrootInstanceDir != "" {
		if err := os.RemoveAll(res.chrootInstanceDir); err != nil {
			onErr("remove_chroot_dir", err)
		}
	}
	if res.vsockCID >= minGuestVsockCID {
		m.cids.release(res.vsockCID)
	}
}

func (m *Manager) autoFlushLoop(ctx context.Context, done chan struct{}, inst *instance) {
	defer close(done)
	var lastAttempt time.Time
	minInterval := m.effectiveBlockFlushMinInterval()
	for {
		select {
		case <-ctx.Done():
			return
		case <-inst.flushNotify:
		}
		if ctx.Err() != nil {
			return
		}
		if !lastAttempt.IsZero() {
			if wait := minInterval - time.Since(lastAttempt); wait > 0 {
				if !waitContext(ctx, wait) {
					return
				}
			}
		}
		if ctx.Err() != nil {
			return
		}

		attempted, _ := m.tryAutoFlush(ctx, inst)
		if attempted {
			lastAttempt = time.Now()
		}
		if ctx.Err() != nil {
			return
		}
		if inst.blk.ActiveDirtyBytes() >= m.blockFlushThresholdBytes {
			select {
			case inst.flushNotify <- struct{}{}:
			default:
			}
		}
	}
}

func (m *Manager) tryAutoFlush(ctx context.Context, inst *instance) (bool, error) {
	inst.commitMu.Lock()
	defer inst.commitMu.Unlock()

	if ctx.Err() != nil || inst.isDestroyed() {
		return false, nil
	}
	if inst.blk.ActiveDirtyBytes() < m.blockFlushThresholdBytes {
		return false, nil
	}

	start := time.Now()
	snap, err := m.quiesceAndSnapshot(ctx, inst, liveFreezeTimeout)
	if err != nil {
		if ctx.Err() != nil {
			return true, err
		}
		dur := time.Since(start)
		m.flushStats.autoFlushErrors.Add(1)
		m.flushStats.autoFlushTotalDurationNs.Add(dur.Nanoseconds())
		m.log().Warn("sandbox.auto_flush_failed",
			"sandbox_id", string(inst.id),
			"duration_ms", dur.Milliseconds(),
			"error", err,
		)
		return true, err
	}

	err = inst.blk.FlushSnapshot(ctx, snap)
	dur := time.Since(start)
	if err != nil {
		if ctx.Err() != nil {
			return true, err
		}
		m.flushStats.autoFlushErrors.Add(1)
		m.flushStats.autoFlushTotalDurationNs.Add(dur.Nanoseconds())
		m.log().Warn("sandbox.auto_flush_failed",
			"sandbox_id", string(inst.id),
			"duration_ms", dur.Milliseconds(),
			"error", err,
		)
		return true, err
	}

	m.flushStats.autoFlushCount.Add(1)
	m.flushStats.autoFlushTotalDurationNs.Add(dur.Nanoseconds())
	m.log().Info("sandbox.auto_flush",
		"sandbox_id", string(inst.id),
		"duration_ms", dur.Milliseconds(),
	)
	return true, nil
}

func waitContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (m *Manager) heartbeatLoop(ctx context.Context, done chan struct{}, id ID, blk *volume.BlockMount) {
	defer close(done)
	if blk == nil {
		return
	}
	interval := max(m.leaseTTL/3, minHeartbeatInterval)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hbCtx, cancel := context.WithTimeout(ctx, interval)
			if _, err := blk.Heartbeat(hbCtx, m.leaseTTL); err != nil && ctx.Err() == nil {
				m.log().Warn("sandbox.heartbeat_failed", "sandbox_id", string(id), "error", err)
			}
			cancel()
		}
	}
}

func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	insts := make([]*instance, 0, len(m.sandboxes))
	for _, inst := range m.sandboxes {
		insts = append(insts, inst)
	}
	clear(m.sandboxes)
	m.mu.Unlock()

	var errs []error
	for _, inst := range insts {
		stopCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		if err := m.teardownInstance(stopCtx, inst); err != nil {
			errs = append(errs, err)
		}
		cancel()
	}
	return errors.Join(errs...)
}
