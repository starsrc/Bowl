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
	liveFreezeTimeout    = 2 * time.Second
	thawTimeout          = 5 * time.Second
	minHeartbeatInterval = 20 * time.Millisecond
)

type blockSnapshotter interface {
	Snapshot() (*volume.BlockSnapshot, error)
	AbortSnapshot(*volume.BlockSnapshot) error
}

type CommitOptions struct {
	Message string
	Author  string
}

type ForkOptions struct {
	NewBranch        string
	ID               ID
	CommitBeforeFork bool
	CommitOptions    CommitOptions
	ReadOnly         bool
	EgressPolicyID   egress.PolicyID
	InlineEgress     *egress.Policy
	InlineSecrets    []egress.InlineSecret
	VCPUCount        int
	MemSizeMiB       int
	KernelImage      string
	KernelBootArgs   string
	AgentPort        uint32
	ExposedPorts     []uint16
	Ingress          *IngressOptions
	Env              map[string]string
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

func (m *Manager) Commit(ctx context.Context, id ID, opts CommitOptions) (res volume.Commit, retErr error) {
	start := time.Now()
	defer func() {
		m.logOp(ctx, "sandbox.commit", retErr,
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

	commit, err := inst.blk.Commit(ctx, snap, volume.CommitOptions{
		ExpectedParent: inst.blk.BaseCommitID(),
		Message:        opts.Message,
		Author:         opts.Author,
	})
	if err != nil {
		_ = inst.blk.AbortSnapshot(snap)
		return commit, err
	}
	return commit, nil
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

	var fromRef string
	if opts.CommitBeforeFork {
		commit, err := m.Commit(ctx, id, opts.CommitOptions)
		if err != nil {
			return Sandbox{}, wrapSubpackageErr("fork", err)
		}
		fromRef = string(commit.ID)
	} else {
		headCommit, err := m.volumes.ResolveRef(ctx, inst.volumeID, inst.branch)
		if err != nil {
			return Sandbox{}, err
		}
		fromRef = string(headCommit.ID)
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
	inst.commitMu.Lock()
	inst.commitMu.Unlock()

	cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	stopCtx := ctx
	if stopCtx.Err() != nil {
		stopCtx = cleanCtx
	}

	var errs []error
	m.cleanupRuntimeResources(stopCtx, cleanCtx, runtimeResources{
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
	}, func(_ string, err error) {
		errs = append(errs, err)
	})

	if err := m.markPersistedStopped(cleanCtx, inst.id, stoppedAt); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (m *Manager) cleanupRuntimeResources(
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

	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	var errs []error
	for _, inst := range insts {
		if err := m.teardownInstance(ctx, inst); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
