package sandbox

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/volume"
)

const thawTimeout = 5 * time.Second

func (m *Manager) Commit(ctx context.Context, id SandboxID, opts CommitOptions) (res volume.Commit, retErr error) {
	start := time.Now()
	defer func() {
		logCtx := nonNilContext(ctx)
		if retErr != nil {
			m.log().ErrorContext(logCtx, "sandbox.commit",
				"sandbox_id", string(id),
				"commit_id", string(res.ID),
				"duration_ms", time.Since(start).Milliseconds(),
				"error", errString(retErr),
			)
			return
		}
		m.log().InfoContext(logCtx, "sandbox.commit",
			"sandbox_id", string(id),
			"commit_id", string(res.ID),
			"duration_ms", time.Since(start).Milliseconds(),
			"error", "",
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
	if inst.destroyed {
		return volume.Commit{}, ErrNotRunning
	}

	if _, err := inst.agent.Freeze(ctx, "/"); err != nil {
		return volume.Commit{}, err
	}
	snap, snapErr := inst.blk.Snapshot()

	thawCtx, thawCancel := context.WithTimeout(context.Background(), thawTimeout)
	_, thawErr := inst.agent.Thaw(thawCtx, "/")
	thawCancel()

	if snapErr != nil {
		return volume.Commit{}, snapErr
	}
	if thawErr != nil {
		_ = inst.blk.AbortSnapshot(snap)
		return volume.Commit{}, thawErr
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

func (m *Manager) Fork(ctx context.Context, id SandboxID, opts ForkOptions) (res Sandbox, retErr error) {
	start := time.Now()
	defer func() {
		logCtx := nonNilContext(ctx)
		if retErr != nil {
			m.log().ErrorContext(logCtx, "sandbox.fork",
				"sandbox_id", string(id),
				"child_sandbox_id", string(res.ID),
				"duration_ms", time.Since(start).Milliseconds(),
				"error", errString(retErr),
			)
			return
		}
		m.log().InfoContext(logCtx, "sandbox.fork",
			"sandbox_id", string(id),
			"child_sandbox_id", string(res.ID),
			"duration_ms", time.Since(start).Milliseconds(),
			"error", "",
		)
	}()

	if ctx == nil {
		return Sandbox{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Sandbox{}, err
	}
	if err := volume.ValidateRefName(opts.NewBranch); err != nil {
		return Sandbox{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return Sandbox{}, err
	}

	var fromRef string
	if opts.CommitBeforeFork {
		commit, err := m.Commit(ctx, id, opts.CommitOptions)
		if err != nil {
			return Sandbox{}, err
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
		ID: opts.SandboxID,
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
			m.log().Warn("sandbox.fork_rollback_branch_failed", "sandbox_id", string(id), "volume_id", string(inst.volumeID), "branch", opts.NewBranch, "error", delErr)
		}
		cancel()
		return Sandbox{}, err
	}
	return child, nil
}

func (m *Manager) Destroy(ctx context.Context, id SandboxID) (retErr error) {
	start := time.Now()
	defer func() {
		logCtx := nonNilContext(ctx)
		if retErr != nil {
			m.log().ErrorContext(logCtx, "sandbox.destroy",
				"sandbox_id", string(id),
				"duration_ms", time.Since(start).Milliseconds(),
				"error", errString(retErr),
			)
			return
		}
		m.log().InfoContext(logCtx, "sandbox.destroy",
			"sandbox_id", string(id),
			"duration_ms", time.Since(start).Milliseconds(),
			"error", "",
		)
	}()

	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateSandboxID(id); err != nil {
		return err
	}

	m.mu.Lock()
	inst, ok := m.sandboxes[id]
	if !ok {
		m.mu.Unlock()
		return m.lookupPersistedNotRunning(ctx, id)
	}
	if inst == nil {
		m.mu.Unlock()
		return ErrNotFound
	}
	delete(m.sandboxes, id)
	m.mu.Unlock()

	return m.teardownInstance(ctx, inst)
}

func (m *Manager) teardownInstance(ctx context.Context, inst *instance) error {
	stoppedAt := time.Now().UTC()
	inst.commitMu.Lock()
	if inst.destroyed {
		inst.commitMu.Unlock()
		return nil
	}
	inst.destroyed = true
	inst.stoppedAt = stoppedAt
	inst.commitMu.Unlock()

	if inst.ingressRegistered && m.ingressStore != nil {
		m.ingressStore.Unregister(string(inst.id))
	}

	cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	stopCtx := ctx
	if stopCtx.Err() != nil {
		stopCtx = cleanCtx
	}

	var firstErr error
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if inst.agent != nil {
		recordErr(inst.agent.Close())
	}
	if inst.vm != nil {
		recordErr(inst.vm.Stop(stopCtx))
	}
	if inst.blkServer != nil {
		recordErr(inst.blkServer.Close())
	}
	if m.egressMgr != nil && inst.egressAtt != nil {
		recordErr(m.egressMgr.Detach(cleanCtx, string(inst.id)))
	}
	if inst.hbCancel != nil {
		inst.hbCancel()
		<-inst.hbDone
	}
	if inst.blk != nil {
		recordErr(inst.blk.Close(cleanCtx))
	}
	if inst.workDir != "" {
		recordErr(os.RemoveAll(inst.workDir))
	}
	if inst.vhostSocket != "" {
		_ = os.Remove(inst.vhostSocket)
	}
	if inst.vsockSocket != "" {
		_ = os.Remove(inst.vsockSocket)
	}
	if inst.vsockCID >= 3 && m.cids != nil {
		m.cids.release(inst.vsockCID)
	}
	if m.queries != nil {
		if _, err := m.queries.MarkSandboxStopped(cleanCtx, sqlcgen.MarkSandboxStoppedParams{
			ID:          string(inst.id),
			StoppedAtNs: stoppedAt.UnixNano(),
		}); err != nil {
			recordErr(err)
		}
	}
	return firstErr
}

func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	insts := make([]*instance, 0, len(m.sandboxes))
	for id, inst := range m.sandboxes {
		if inst != nil {
			insts = append(insts, inst)
		}
		delete(m.sandboxes, id)
	}
	m.mu.Unlock()

	var firstErr error
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	for _, inst := range insts {
		if err := m.teardownInstance(ctx, inst); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
