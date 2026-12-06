package sandbox

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/guestproto"
)

func (m *Manager) sealQuiescedWorkspaceLocked(
	ctx context.Context,
	inst *activeSandbox,
	quiesceResp guestproto.QuiesceResponse,
	message string,
) error {
	if inst == nil || inst.wsReadOnly {
		return nil
	}
	wsBM, err := m.branchMeta(ctx, inst.wsDiskID, inst.wsBranch)
	if err != nil {
		return fmt.Errorf("lookup workspace branch epoch for %s: %w", inst.sandboxID, err)
	}
	var srvPinned []uint64
	if inst.wsServer != nil {
		srvPinned = inst.wsServer.SessionPinnedOpenInos(inst.wsDiskID, inst.wsBranch)
	}
	pinnedInos := mergePinnedInos(quiesceResp.PinnedOpenInos, srvPinned)
	wsCtx := disk.WithWriterEpoch(ctx, wsBM.WriterEpoch)
	if _, err := m.opts.Node.SealOnlineCommit(wsCtx, inst.wsDiskID, inst.wsBranch, disk.SealOnlineCommitOptions{
		Message:        message,
		PinnedOpenInos: pinnedInos,
	}); err != nil {
		return fmt.Errorf("seal online workspace commit for %s: %w", inst.sandboxID, err)
	}
	return nil
}

func (m *Manager) sealOfflineWorkspaceIfDirty(ctx context.Context, diskID uuid.UUID, branch, message string) error {
	bm, err := m.branchMeta(ctx, diskID, branch)
	if err != nil {
		return err
	}
	if bm.WorkOwnedBytes == 0 {
		return nil
	}
	_, err = m.opts.Node.Commit(ctx, diskID, branch, message)
	return err
}

func (m *Manager) rebindLiveWorkspace(ctx context.Context, inst *activeSandbox, dropCaches bool) error {
	if inst == nil {
		return nil
	}
	wsBM, err := m.branchMeta(ctx, inst.wsDiskID, inst.wsBranch)
	if err != nil {
		m.failClosedVM(ctx, inst, err)
		return fmt.Errorf("%w: lookup post-merge workspace epoch: %w", ErrThawFailed, err)
	}
	rebindParams, err := m.buildWorkspaceRebindParams(inst, wsBM.WriterEpoch)
	if err != nil {
		m.failClosedVM(ctx, inst, err)
		return fmt.Errorf("%w: %w", ErrThawFailed, err)
	}
	if _, postErr := inst.guest.PostRestore(ctx, guestproto.PostRestoreRequest{
		Workspace:  rebindParams,
		DropCaches: dropCaches,
	}); postErr != nil {
		m.failClosedVM(ctx, inst, postErr)
		return fmt.Errorf("%w: %w", ErrThawFailed, postErr)
	}
	inst.touchActivity(m.now())
	return nil
}

func (m *Manager) thawQuiescedGuest(ctx context.Context, inst *activeSandbox) error {
	if inst == nil {
		return nil
	}
	thawCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.RollbackTimeout)
	_, err := inst.guest.Thaw(thawCtx, guestproto.ThawRequest{})
	cancel()
	if err != nil {
		m.failClosedVM(ctx, inst, err)
		return fmt.Errorf("%w: %w", ErrThawFailed, err)
	}
	return nil
}

func (m *Manager) MergeSandbox(ctx context.Context, req MergeSandboxRequest) (MergeSandboxResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return MergeSandboxResult{}, err
	}

	srcID := strings.TrimSpace(req.SourceSandboxID)
	tgtID := strings.TrimSpace(req.TargetSandboxID)
	if srcID == "" || tgtID == "" {
		return MergeSandboxResult{}, fmt.Errorf("%w: source_sandbox_id and target_sandbox_id are required", ErrInvalidRequest)
	}
	if srcID == tgtID {
		return MergeSandboxResult{}, fmt.Errorf("%w: source and target sandbox must differ", ErrInvalidRequest)
	}

	unlock := m.lockTwoSandboxOps(srcID, tgtID)
	defer unlock()

	srcRec, err := m.opts.ComputeStore.GetBySandboxID(ctx, srcID)
	if err != nil {
		if errors.Is(err, computestore.ErrNotFound) {
			return MergeSandboxResult{}, fmt.Errorf("%w: source sandbox %s", ErrNotFound, srcID)
		}
		return MergeSandboxResult{}, err
	}
	tgtRec, err := m.opts.ComputeStore.GetBySandboxID(ctx, tgtID)
	if err != nil {
		if errors.Is(err, computestore.ErrNotFound) {
			return MergeSandboxResult{}, fmt.Errorf("%w: target sandbox %s", ErrNotFound, tgtID)
		}
		return MergeSandboxResult{}, err
	}
	if srcRec.WorkspaceDiskID == uuid.Nil || tgtRec.WorkspaceDiskID == uuid.Nil || srcRec.WorkspaceDiskID != tgtRec.WorkspaceDiskID {
		return MergeSandboxResult{}, fmt.Errorf("%w: source and target sandboxes must share the same workspace disk", ErrInvalidRequest)
	}
	wsDiskID := tgtRec.WorkspaceDiskID

	stripPrivBits := true
	if req.StripPrivBits != nil {
		stripPrivBits = *req.StripPrivBits
	}

	m.mu.Lock()
	srcInst := m.active[srcID]
	tgtInst := m.active[tgtID]
	m.mu.Unlock()

	msg := strings.TrimSpace(req.Message)
	if msg == "" {
		msg = fmt.Sprintf("merge %s into %s", srcID, tgtID)
	}

	mergeOpts := disk.MergeOptions{
		SourceBranch:   srcRec.WorkspaceBranch,
		TargetBranch:   tgtRec.WorkspaceBranch,
		Strategy:       req.Strategy,
		PathStrategies: req.Resolve,
		DryRun:         req.DryRun,
		NoFastForward:  req.NoFastForward,
		Message:        msg,
		StripPrivBits:  stripPrivBits,
	}

	if req.DryRun {
		if req.AutoSeal {
			if srcInst != nil {
				if _, sErr := m.sealWorkspaceOnlineLocked(ctx, srcInst, "auto-seal-merge-source"); sErr != nil {
					return MergeSandboxResult{}, sErr
				}
			} else if sErr := m.sealOfflineWorkspaceIfDirty(ctx, wsDiskID, srcRec.WorkspaceBranch, "auto-seal-merge-source"); sErr != nil {
				return MergeSandboxResult{}, sErr
			}
			if tgtInst != nil {
				if _, sErr := m.sealWorkspaceOnlineLocked(ctx, tgtInst, "auto-seal-merge-target"); sErr != nil {
					return MergeSandboxResult{}, sErr
				}
			} else if sErr := m.sealOfflineWorkspaceIfDirty(ctx, wsDiskID, tgtRec.WorkspaceBranch, "auto-seal-merge-target"); sErr != nil {
				return MergeSandboxResult{}, sErr
			}
		}
		res, mErr := m.opts.Node.MergeBranch(ctx, wsDiskID, mergeOpts)
		if mErr != nil {
			return MergeSandboxResult{}, mErr
		}
		return mergeSandboxResultFromDisk(res, false), nil
	}

	var (
		srcQuiesced bool
		srcEvicted  bool
		tgtQuiesced bool
		tgtEvicted  bool
	)

	recoverLive := func(cause error) (MergeSandboxResult, error) {
		var recErr error
		if tgtInst != nil {
			if tgtEvicted {
				recErr = errors.Join(recErr, m.rebindLiveWorkspace(context.WithoutCancel(ctx), tgtInst, true))
			} else if tgtQuiesced {
				recErr = errors.Join(recErr, m.thawQuiescedGuest(ctx, tgtInst))
			}
		}
		if srcInst != nil {
			if srcEvicted {
				recErr = errors.Join(recErr, m.rebindLiveWorkspace(context.WithoutCancel(ctx), srcInst, false))
			} else if srcQuiesced {
				recErr = errors.Join(recErr, m.thawQuiescedGuest(ctx, srcInst))
			}
		}
		return MergeSandboxResult{}, errors.Join(cause, recErr)
	}

	if srcInst != nil {
		qResp, qErr := srcInst.guest.Quiesce(ctx, guestproto.QuiesceRequest{})
		if qErr != nil {
			return MergeSandboxResult{}, fmt.Errorf("quiesce source sandbox %s: %w", srcID, qErr)
		}
		srcQuiesced = true
		if req.AutoSeal {
			if sErr := m.sealQuiescedWorkspaceLocked(ctx, srcInst, qResp, "auto-seal-merge-source"); sErr != nil {
				return recoverLive(sErr)
			}
		}
		if _, evErr := m.opts.Node.EvictMounts(ctx, wsDiskID, srcRec.WorkspaceBranch, uuid.Nil); evErr != nil {
			return recoverLive(fmt.Errorf("evict source workspace mounts: %w", evErr))
		}
		srcEvicted = true
	} else if req.AutoSeal {
		if sErr := m.sealOfflineWorkspaceIfDirty(ctx, wsDiskID, srcRec.WorkspaceBranch, "auto-seal-merge-source"); sErr != nil {
			return MergeSandboxResult{}, sErr
		}
	}

	if tgtInst != nil {
		qResp, qErr := tgtInst.guest.Quiesce(ctx, guestproto.QuiesceRequest{})
		if qErr != nil {
			return recoverLive(fmt.Errorf("quiesce target sandbox %s: %w", tgtID, qErr))
		}
		tgtQuiesced = true
		if req.AutoSeal {
			if sErr := m.sealQuiescedWorkspaceLocked(ctx, tgtInst, qResp, "auto-seal-merge-target"); sErr != nil {
				return recoverLive(sErr)
			}
		}
		if _, evErr := m.opts.Node.EvictMounts(ctx, wsDiskID, tgtRec.WorkspaceBranch, uuid.Nil); evErr != nil {
			return recoverLive(fmt.Errorf("evict target workspace mounts: %w", evErr))
		}
		tgtEvicted = true
	} else if req.AutoSeal {
		if sErr := m.sealOfflineWorkspaceIfDirty(ctx, wsDiskID, tgtRec.WorkspaceBranch, "auto-seal-merge-target"); sErr != nil {
			return recoverLive(sErr)
		}
	}

	res, mergeErr := m.opts.Node.MergeBranch(ctx, wsDiskID, mergeOpts)
	if mergeErr != nil {
		return recoverLive(mergeErr)
	}

	var rebindErr error
	targetRebound := false
	if tgtInst != nil {
		if rErr := m.rebindLiveWorkspace(ctx, tgtInst, true); rErr != nil {
			rebindErr = errors.Join(rebindErr, rErr)
		} else {
			targetRebound = true
		}
	}
	if srcInst != nil {
		if rErr := m.rebindLiveWorkspace(ctx, srcInst, false); rErr != nil {
			rebindErr = errors.Join(rebindErr, rErr)
		}
	}
	if rebindErr != nil {
		return MergeSandboxResult{}, rebindErr
	}

	return mergeSandboxResultFromDisk(res, targetRebound), nil
}

func mergeSandboxResultFromDisk(res disk.MergeBranchResult, targetRebound bool) MergeSandboxResult {
	return MergeSandboxResult{
		CommitID:       res.CommitID,
		BaseCommitID:   res.BaseCommitID,
		TargetCommitID: res.TargetCommitID,
		SourceCommitID: res.SourceCommitID,
		FastForward:    res.FastForward,
		UpToDate:       res.UpToDate,
		WriterEpoch:    res.WriterEpoch,
		Summary:        res.Summary,
		StrippedCount:  res.StrippedCount,
		TargetRebound:  targetRebound,
	}
}
