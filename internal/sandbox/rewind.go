package sandbox

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/wschan"
)

func (m *Manager) buildWorkspaceRebindParams(inst *activeSandbox, writerEpoch uint64) (*guestproto.WorkspaceRebindParams, error) {
	if inst == nil || len(inst.wsSecret) == 0 {
		return nil, fmt.Errorf("%w: sandbox workspace session secret unavailable", ErrInvalidRequest)
	}
	effEpoch := writerEpoch
	if inst.wsReadOnly {
		effEpoch = 0
	} else if effEpoch == 0 {
		effEpoch = 1
	}
	peerUID := inst.jailerUID
	vmPID := int32(inst.vm.PID())
	grant := wschan.Grant{
		DiskID:             inst.wsDiskID,
		Branch:             inst.wsBranch,
		ReadOnly:           inst.wsReadOnly,
		SandboxInstanceUID: inst.instanceUID,
		WriterEpoch:        effEpoch,
		PeerUID:            &peerUID,
		PeerPID:            &vmPID,
		ExpiresAt:          m.now().UTC().Add(m.opts.WorkspaceGrantTTL),
	}
	token, err := wschan.IssueToken(inst.wsSecret, grant)
	if err != nil {
		return nil, fmt.Errorf("issue workspace rebind grant token: %w", err)
	}
	return &guestproto.WorkspaceRebindParams{
		Endpoint:           fmt.Sprintf("vsock://host:%d", firecracker.DefaultGuestControlPort),
		Token:              token,
		DiskID:             inst.wsDiskID.String(),
		Branch:             inst.wsBranch,
		ReadOnly:           inst.wsReadOnly,
		SandboxInstanceUID: inst.instanceUID.String(),
		WriterEpoch:        effEpoch,
	}, nil
}

func (m *Manager) sealWorkspaceOnlineLocked(ctx context.Context, inst *activeSandbox, message string) (uuid.UUID, error) {
	if inst.wsReadOnly {
		bm, err := m.branchMeta(ctx, inst.wsDiskID, inst.wsBranch)
		if err != nil {
			return uuid.Nil, err
		}
		return bm.HeadCommitID, nil
	}

	quiesceResp, err := inst.guest.Quiesce(ctx, guestproto.QuiesceRequest{})
	if err != nil {
		return uuid.Nil, fmt.Errorf("quiesce guest for workspace seal: %w", err)
	}

	wsBM, bmErr := m.branchMeta(ctx, inst.wsDiskID, inst.wsBranch)
	if bmErr != nil {
		_, thawErr := inst.guest.Thaw(context.WithoutCancel(ctx), guestproto.ThawRequest{})
		if thawErr != nil {
			m.failClosedVM(ctx, inst, thawErr)
			return uuid.Nil, errors.Join(bmErr, fmt.Errorf("%w: %w", ErrThawFailed, thawErr))
		}
		return uuid.Nil, bmErr
	}

	var srvPinned []uint64
	if inst.wsServer != nil {
		srvPinned = inst.wsServer.SessionPinnedOpenInos(inst.wsDiskID, inst.wsBranch)
	}
	pinnedInos := mergePinnedInos(quiesceResp.PinnedOpenInos, srvPinned)

	wsCtx := disk.WithWriterEpoch(ctx, wsBM.WriterEpoch)
	cmt, sealErr := m.opts.Node.SealOnlineCommit(wsCtx, inst.wsDiskID, inst.wsBranch, disk.SealOnlineCommitOptions{
		Message:        message,
		PinnedOpenInos: pinnedInos,
	})
	if sealErr != nil {
		_, thawErr := inst.guest.Thaw(context.WithoutCancel(ctx), guestproto.ThawRequest{})
		if thawErr != nil {
			m.failClosedVM(ctx, inst, thawErr)
			return uuid.Nil, errors.Join(sealErr, fmt.Errorf("%w: %w", ErrThawFailed, thawErr))
		}
		return uuid.Nil, sealErr
	}

	if _, thawErr := inst.guest.Thaw(ctx, guestproto.ThawRequest{}); thawErr != nil {
		m.failClosedVM(ctx, inst, thawErr)
		return uuid.Nil, fmt.Errorf("%w: %w", ErrThawFailed, thawErr)
	}
	return cmt.ID, nil
}

func (m *Manager) RewindSandbox(ctx context.Context, req RewindSandboxRequest) (RewindSandboxResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RewindSandboxResult{}, err
	}

	sandboxID := strings.TrimSpace(req.SandboxID)
	if sandboxID == "" {
		return RewindSandboxResult{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		mode = RewindModeAuto
	}
	switch mode {
	case RewindModeAuto, RewindModeFS, RewindModeVM:
	default:
		return RewindSandboxResult{}, fmt.Errorf("%w: unsupported rewind mode %q", ErrInvalidRequest, req.Mode)
	}

	targetSnapID := strings.TrimSpace(req.TargetSnapshotID)
	if targetSnapID == "" && req.TargetWorkspaceCommitID == uuid.Nil {
		return RewindSandboxResult{}, fmt.Errorf("%w: target_snapshot_id or target_workspace_commit_id is required", ErrInvalidRequest)
	}
	if mode == RewindModeVM && targetSnapID == "" {
		return RewindSandboxResult{}, fmt.Errorf("%w: vm rewind requires target_snapshot_id", ErrInvalidRequest)
	}

	unlock := m.lockSandboxOp(sandboxID)
	defer unlock()

	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return RewindSandboxResult{}, err
	}

	var (
		targetWSCommitID     = req.TargetWorkspaceCommitID
		targetRootFSCommitID uuid.UUID
		lineage              []computestore.SnapshotRecord
	)
	if targetSnapID != "" {
		lineage, err = m.opts.ComputeStore.SnapshotLineage(ctx, targetSnapID)
		if err != nil {
			if errors.Is(err, computestore.ErrSnapshotNotFound) {
				return RewindSandboxResult{}, ErrSnapshotNotFound
			}
			return RewindSandboxResult{}, err
		}
		for i := range lineage {
			if lineage[i].State != computestore.SnapshotStateReady {
				return RewindSandboxResult{}, fmt.Errorf("%w: snapshot %s is in state %s", computestore.ErrSnapshotNotReady, lineage[i].SnapshotID, lineage[i].State)
			}
		}
		leaf := lineage[0]
		if leaf.WorkspaceDiskID != inst.wsDiskID || leaf.RootFSDiskID != inst.rootfsDiskID {
			return RewindSandboxResult{}, fmt.Errorf("%w: snapshot %s disks do not match sandbox %s", ErrInvalidRequest, targetSnapID, sandboxID)
		}
		targetWSCommitID = leaf.WorkspaceCommitID
		targetRootFSCommitID = leaf.RootFSCommitID
	}

	if mode != RewindModeVM {
		needVMRestart := false
		if targetRootFSCommitID != uuid.Nil {
			rootBM, bmErr := m.branchMeta(ctx, inst.rootfsDiskID, inst.rootfsBranch)
			if bmErr != nil {
				return RewindSandboxResult{}, fmt.Errorf("inspect rootfs branch state: %w", bmErr)
			}
			if rootBM.HeadCommitID != targetRootFSCommitID || rootBM.WorkOwnedBytes > 0 {
				if mode == RewindModeFS || !req.AllowVMRestart {
					return RewindSandboxResult{}, &RewindRestartRequiredError{
						SandboxID: sandboxID,
						Reason:    RewindReasonRootFSChanged,
					}
				}
				needVMRestart = true
			}
		}

		if !needVMRestart {
			res, conflictErr, onlineErr := m.tryWorkspaceOnlineRewindLocked(ctx, inst, targetWSCommitID, targetRootFSCommitID)
			if onlineErr == nil && conflictErr == nil {
				return res, nil
			}
			if conflictErr != nil {
				if mode == RewindModeFS || !req.AllowVMRestart || targetSnapID == "" {
					return RewindSandboxResult{}, &RewindRestartRequiredError{
						SandboxID:       sandboxID,
						Reason:          RewindReasonOpenInodeConflict,
						ConflictingInos: append([]uint64(nil), conflictErr.ConflictingInos...),
					}
				}
			} else {
				return RewindSandboxResult{}, onlineErr
			}
		}
	}

	if targetSnapID == "" || len(lineage) == 0 {
		return RewindSandboxResult{}, fmt.Errorf("%w: full vm rewind requires target_snapshot_id", ErrInvalidRequest)
	}

	return m.fullVMRewindLocked(ctx, inst, lineage)
}

func (m *Manager) tryWorkspaceOnlineRewindLocked(
	ctx context.Context,
	inst *activeSandbox,
	targetWSCommitID uuid.UUID,
	targetRootFSCommitID uuid.UUID,
) (RewindSandboxResult, *disk.PinnedInodeConflictError, error) {
	quiesceResp, err := inst.guest.Quiesce(ctx, guestproto.QuiesceRequest{})
	if err != nil {
		return RewindSandboxResult{}, nil, fmt.Errorf("quiesce guest before workspace rewind: %w", err)
	}

	thawClean := func(cause error) error {
		thawCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.RollbackTimeout)
		_, thawErr := inst.guest.Thaw(thawCtx, guestproto.ThawRequest{})
		cancel()
		if thawErr != nil {
			m.failClosedVM(ctx, inst, thawErr)
			return errors.Join(cause, fmt.Errorf("%w: %w", ErrThawFailed, thawErr))
		}
		return cause
	}

	wsBM, err := m.branchMeta(ctx, inst.wsDiskID, inst.wsBranch)
	if err != nil {
		return RewindSandboxResult{}, nil, thawClean(fmt.Errorf("lookup workspace branch epoch: %w", err))
	}

	var srvPinned []uint64
	if inst.wsServer != nil {
		srvPinned = inst.wsServer.SessionPinnedOpenInos(inst.wsDiskID, inst.wsBranch)
	}
	pinnedInos := mergePinnedInos(quiesceResp.PinnedOpenInos, srvPinned)

	resetBM, resetErr := m.opts.Node.ResetBranchOnline(
		disk.WithWriterEpoch(ctx, wsBM.WriterEpoch),
		inst.wsDiskID,
		inst.wsBranch,
		targetWSCommitID,
		disk.ResetBranchOnlineOptions{PinnedOpenInos: pinnedInos},
	)
	if resetErr != nil {
		if pinConflict, ok := errors.AsType[*disk.PinnedInodeConflictError](resetErr); ok {
			if thawErr := thawClean(nil); thawErr != nil {
				return RewindSandboxResult{}, nil, thawErr
			}
			return RewindSandboxResult{}, pinConflict, nil
		}
		return RewindSandboxResult{}, nil, thawClean(fmt.Errorf("online reset workspace branch: %w", resetErr))
	}

	rebindParams, err := m.buildWorkspaceRebindParams(inst, resetBM.WriterEpoch)
	if err != nil {
		m.failClosedVM(ctx, inst, err)
		return RewindSandboxResult{}, nil, fmt.Errorf("%w: %w", ErrThawFailed, err)
	}

	if _, postErr := inst.guest.PostRestore(ctx, guestproto.PostRestoreRequest{
		Workspace:  rebindParams,
		DropCaches: true,
	}); postErr != nil {
		m.failClosedVM(ctx, inst, postErr)
		return RewindSandboxResult{}, nil, fmt.Errorf("%w: %w", ErrThawFailed, postErr)
	}

	inst.touchActivity(m.now())
	info, gErr := m.GetSandbox(ctx, inst.sandboxID)
	if gErr != nil {
		return RewindSandboxResult{}, nil, gErr
	}
	return RewindSandboxResult{
		Sandbox:           info,
		ModeUsed:          RewindModeFS,
		VMRestarted:       false,
		WorkspaceCommitID: targetWSCommitID,
		RootFSCommitID:    targetRootFSCommitID,
	}, nil, nil
}

func (m *Manager) fullVMRewindLocked(
	ctx context.Context,
	inst *activeSandbox,
	lineage []computestore.SnapshotRecord,
) (RewindSandboxResult, error) {
	sandboxID := inst.sandboxID
	oldRec, err := m.opts.ComputeStore.GetBySandboxID(ctx, sandboxID)
	if err != nil {
		return RewindSandboxResult{}, err
	}
	oldInstanceUID := inst.instanceUID
	wsReadOnly := inst.wsReadOnly
	wsMountPoint := inst.wsMountPoint
	leaf := lineage[0]

	inst.stopWatcher()
	if stopErr := m.stopInstance(ctx, inst); stopErr != nil {
		return RewindSandboxResult{}, fmt.Errorf("stop sandbox before vm rewind: %w", stopErr)
	}

	if _, rErr := m.opts.Node.ResetBranch(ctx, oldRec.RootFSDiskID, oldRec.RootFSBranch, leaf.RootFSCommitID); rErr != nil {
		return RewindSandboxResult{}, fmt.Errorf("reset rootfs branch for vm rewind: %w", rErr)
	}
	if _, rErr := m.opts.Node.ResetBranch(ctx, oldRec.WorkspaceDiskID, oldRec.WorkspaceBranch, leaf.WorkspaceCommitID); rErr != nil {
		return RewindSandboxResult{}, fmt.Errorf("reset workspace branch for vm rewind: %w", rErr)
	}

	rewindNetMode := effectiveNetworkMode(oldRec.NetworkMode, leaf.NetworkMode)
	rewindPolicy := oldRec.EgressPolicy.Clone()
	if rewindPolicy == nil {
		rewindPolicy = leaf.EgressPolicy.Clone()
	}

	spawnRec, err := m.opts.ComputeStore.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:         sandboxID,
		RootFSDiskID:      oldRec.RootFSDiskID,
		RootFSBranch:      oldRec.RootFSBranch,
		WorkspaceDiskID:   oldRec.WorkspaceDiskID,
		WorkspaceBranch:   oldRec.WorkspaceBranch,
		OwnsRootFSDisk:    oldRec.OwnsRootFSDisk,
		OwnsWorkspaceDisk: oldRec.OwnsWorkspaceDisk,
		SourceSnapshotID:  leaf.SnapshotID,
		ParentSandboxID:   oldRec.ParentSandboxID,
		NetworkMode:       rewindNetMode,
		EgressPolicy:      rewindPolicy,
	})
	if err != nil {
		return RewindSandboxResult{}, fmt.Errorf("reserve spawn intent for vm rewind: %w", err)
	}

	_, runningRec, err := m.restoreSandboxFromSnapshot(ctx, restoreSandboxParams{
		sandboxID:    sandboxID,
		rec:          spawnRec,
		lineage:      lineage,
		wsReadOnly:   wsReadOnly,
		wsMountPoint: wsMountPoint,
		networkMode:  rewindNetMode,
		egressPolicy: rewindPolicy,
		onFailStore: func(rbCtx context.Context) error {
			relErr := m.opts.ComputeStore.Release(rbCtx, spawnRec.SandboxInstanceUID)
			if errors.Is(relErr, computestore.ErrNotFound) {
				return nil
			}
			return relErr
		},
	})
	if err != nil {
		return RewindSandboxResult{}, err
	}

	_ = m.opts.ComputeStore.DeleteSandboxRecord(context.WithoutCancel(ctx), oldInstanceUID)

	return RewindSandboxResult{
		Sandbox:           infoFromRecord(runningRec),
		ModeUsed:          RewindModeVM,
		VMRestarted:       true,
		WorkspaceCommitID: leaf.WorkspaceCommitID,
		RootFSCommitID:    leaf.RootFSCommitID,
	}, nil
}
