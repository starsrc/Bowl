package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
)

func (m *Manager) snapshotRootDir() (string, error) {
	dir := strings.TrimSpace(m.opts.SnapshotDir)
	if dir == "" {
		return "", fmt.Errorf("%w: snapshot_dir must be configured", ErrInvalidOptions)
	}
	return filepath.Clean(dir), nil
}

func validateSnapshotIDValue(raw string) (string, error) {
	id := strings.TrimSpace(raw)
	if id == "" || strings.Contains(id, "\x00") || strings.Contains(id, "/") || strings.Contains(id, "\\") || id == "." || id == ".." {
		return "", fmt.Errorf("%w: invalid snapshot_id %q", ErrInvalidRequest, raw)
	}
	return id, nil
}

func isPathContained(root, target string) bool {
	if root == "" || target == "" {
		return false
	}
	cleanRoot := filepath.Clean(root)
	cleanTarget := filepath.Clean(target)
	rel, err := filepath.Rel(cleanRoot, cleanTarget)
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func (m *Manager) snapshotArtifactPaths(snapshotID string) (snapDir, vmStatePath, memPath, reapPath string, err error) {
	root, err := m.snapshotRootDir()
	if err != nil {
		return "", "", "", "", err
	}
	id, err := validateSnapshotIDValue(snapshotID)
	if err != nil {
		return "", "", "", "", err
	}
	snapDir = filepath.Join(root, id)
	if !isPathContained(root, snapDir) {
		return "", "", "", "", fmt.Errorf("%w: snapshot_id %q escapes snapshot_dir", ErrInvalidRequest, snapshotID)
	}
	vmStatePath = filepath.Join(snapDir, "vmstate")
	memPath = filepath.Join(snapDir, "mem")
	reapPath = filepath.Join(snapDir, "reap")
	return snapDir, vmStatePath, memPath, reapPath, nil
}

func (m *Manager) removeSnapshotArtifacts(rec computestore.SnapshotRecord) error {
	rawRoot := strings.TrimSpace(m.opts.SnapshotDir)
	if rawRoot == "" {
		return nil
	}
	root := filepath.Clean(rawRoot)
	var errs error
	for _, p := range []string{rec.VMStatePath, rec.MemFilePath, rec.REAPPath} {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" || !isPathContained(root, trimmed) {
			continue
		}
		if rmErr := os.Remove(trimmed); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			errs = errors.Join(errs, rmErr)
		}
	}
	if rec.SnapshotID != "" {
		snapDir := filepath.Join(root, rec.SnapshotID)
		if isPathContained(root, snapDir) {
			if rmErr := os.Remove(snapDir); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				if rmAllErr := os.RemoveAll(snapDir); rmAllErr != nil && !errors.Is(rmAllErr, os.ErrNotExist) {
					errs = errors.Join(errs, rmAllErr)
				}
			}
		}
	}
	return errs
}

func (m *Manager) branchMeta(ctx context.Context, diskID uuid.UUID, branch string) (disk.BranchMeta, error) {
	branches, err := m.opts.Node.ListBranches(ctx, diskID)
	if err != nil {
		return disk.BranchMeta{}, err
	}
	for i := range branches {
		if branches[i].Name == branch {
			return branches[i], nil
		}
	}
	return disk.BranchMeta{}, fmt.Errorf("%w: branch %q on disk %s", disk.ErrNotFound, branch, diskID)
}

func mergePinnedInos(a, b []uint64) []uint64 {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	seen := make(map[uint64]struct{}, len(a)+len(b))
	out := make([]uint64, 0, len(a)+len(b))
	for _, ino := range a {
		if ino == 0 {
			continue
		}
		if _, ok := seen[ino]; !ok {
			seen[ino] = struct{}{}
			out = append(out, ino)
		}
	}
	for _, ino := range b {
		if ino == 0 {
			continue
		}
		if _, ok := seen[ino]; !ok {
			seen[ino] = struct{}{}
			out = append(out, ino)
		}
	}
	slices.Sort(out)
	return out
}

func (m *Manager) failClosedVM(ctx context.Context, inst *activeSandbox, cause error) {
	if inst == nil {
		return
	}
	inst.stopWatcher()
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.RollbackTimeout)
	defer cancel()

	acquired, acqErr := m.beginTeardown(cleanCtx, inst)
	if acqErr != nil || !acquired {
		return
	}

	_, _ = m.opts.ComputeStore.MarkStopping(cleanCtx, inst.instanceUID)
	vmStopped, _ := m.stopVMOnly(cleanCtx, inst)
	_ = shutdownWSChan(cleanCtx, inst.wsServer, inst.wsListener, inst.wsServeDone)
	_ = m.releaseInstancePager(inst)

	var (
		blkErr error
		netErr error
	)
	if vmStopped {
		if inst.blkDev != nil {
			blkErr = callWithRecover("detach ublk "+inst.sandboxID, func() error {
				return inst.blkDev.Detach(cleanCtx, true)
			})
		}
		netErr = m.releaseInstanceNetwork(cleanCtx, inst)
	}
	reason := "fail-closed vm termination"
	if cause != nil {
		reason = cause.Error()
	}
	if vmStopped && blkErr == nil && netErr == nil {
		_, _ = m.opts.ComputeStore.MarkFailed(cleanCtx, inst.instanceUID, reason)
	}
	m.finishTeardown(inst, vmStopped && blkErr == nil && netErr == nil)
}

func (m *Manager) resolveSnapshotMode(
	ctx context.Context,
	inst *activeSandbox,
	requested computestore.SnapshotMemMode,
) (computestore.SnapshotMemMode, string, error) {
	if requested != "" && !requested.IsValid() {
		return "", "", fmt.Errorf("%w: invalid snapshot mem_mode %q", ErrInvalidRequest, requested)
	}
	if requested == computestore.SnapshotMemModeFull {
		return computestore.SnapshotMemModeFull, "", nil
	}

	inst.snapMu.Lock()
	lastSnapID := inst.lastSnapshotID
	diffValid := inst.diffBaselineValid
	inst.snapMu.Unlock()

	if lastSnapID == "" || !diffValid {
		return computestore.SnapshotMemModeFull, "", nil
	}

	parentRec, parentErr := m.opts.ComputeStore.GetSnapshot(ctx, lastSnapID)
	if parentErr == nil && parentRec.State == computestore.SnapshotStateReady {
		depth, depthErr := m.opts.ComputeStore.DiffChainDepth(ctx, lastSnapID)
		if depthErr == nil && depth < m.opts.MaxDiffChainDepth {
			return computestore.SnapshotMemModeDiff, lastSnapID, nil
		}
	}

	return computestore.SnapshotMemModeFull, "", nil
}

func (m *Manager) captureSnapshotLocked(
	ctx context.Context,
	inst *activeSandbox,
	req CheckpointRequest,
	resumeAfter bool,
) (SnapshotInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SnapshotInfo{}, err
	}
	kind := req.Kind
	if kind == "" {
		kind = computestore.SnapshotKindCheckpoint
	}
	if !kind.IsValid() {
		return SnapshotInfo{}, fmt.Errorf("%w: invalid snapshot kind %q", ErrInvalidRequest, kind)
	}

	snapID := strings.TrimSpace(req.SnapshotID)
	if snapID == "" {
		snapID = "snap-" + uuid.NewString()
	}
	snapDir, vmStatePath, memPath, reapPath, err := m.snapshotArtifactPaths(snapID)
	if err != nil {
		return SnapshotInfo{}, err
	}

	memMode, parentSnapID, err := m.resolveSnapshotMode(ctx, inst, req.MemMode)
	if err != nil {
		return SnapshotInfo{}, err
	}

	quiesceResp, err := inst.guest.Quiesce(ctx, guestproto.QuiesceRequest{})
	if err != nil {
		return SnapshotInfo{}, fmt.Errorf("quiesce guest before snapshot: %w", err)
	}

	var intentCreated bool
	cleanupIntent := func() {
		if !intentCreated {
			return
		}
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.RollbackTimeout)
		defer cancel()
		rec, mErr := m.opts.ComputeStore.MarkSnapshotDeleting(cleanCtx, snapID)
		if mErr == nil {
			_ = m.removeSnapshotArtifacts(rec)
			_ = m.opts.ComputeStore.DeleteSnapshot(cleanCtx, snapID)
			return
		}
		_ = os.RemoveAll(snapDir)
	}

	failWithThaw := func(cause error) (SnapshotInfo, error) {
		cleanupIntent()
		thawCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.RollbackTimeout)
		_, thawErr := inst.guest.Thaw(thawCtx, guestproto.ThawRequest{})
		cancel()
		if thawErr != nil {
			m.failClosedVM(ctx, inst, thawErr)
			return SnapshotInfo{}, errors.Join(cause, fmt.Errorf("%w: %w", ErrThawFailed, thawErr))
		}
		return SnapshotInfo{}, cause
	}

	msg := strings.TrimSpace(req.Message)
	if msg == "" {
		msg = fmt.Sprintf("snapshot:%s:%s", kind, snapID)
	}

	rootfsEpoch := inst.blkDev.Info().Epoch
	rootfsCtx := disk.WithWriterEpoch(ctx, rootfsEpoch)
	rootfsCmt, err := m.opts.Node.SealOnlineCommit(rootfsCtx, inst.rootfsDiskID, inst.rootfsBranch, disk.SealOnlineCommitOptions{
		Message: msg,
	})
	if err != nil {
		return failWithThaw(fmt.Errorf("seal rootfs online commit: %w", err))
	}

	var wsCommitID uuid.UUID
	if inst.wsReadOnly {
		bm, bmErr := m.branchMeta(ctx, inst.wsDiskID, inst.wsBranch)
		if bmErr != nil {
			return failWithThaw(fmt.Errorf("read readonly workspace branch: %w", bmErr))
		}
		wsCommitID = bm.HeadCommitID
	} else {
		wsBM, bmErr := m.branchMeta(ctx, inst.wsDiskID, inst.wsBranch)
		if bmErr != nil {
			return failWithThaw(fmt.Errorf("read workspace branch epoch: %w", bmErr))
		}
		var srvPinned []uint64
		if inst.wsServer != nil {
			srvPinned = inst.wsServer.SessionPinnedOpenInos(inst.wsDiskID, inst.wsBranch)
		}
		pinnedInos := mergePinnedInos(quiesceResp.PinnedOpenInos, srvPinned)
		wsCtx := disk.WithWriterEpoch(ctx, wsBM.WriterEpoch)
		wsCmt, sealErr := m.opts.Node.SealOnlineCommit(wsCtx, inst.wsDiskID, inst.wsBranch, disk.SealOnlineCommitOptions{
			Message:        msg,
			PinnedOpenInos: pinnedInos,
		})
		if sealErr != nil {
			return failWithThaw(fmt.Errorf("seal workspace online commit: %w", sealErr))
		}
		wsCommitID = wsCmt.ID
	}

	baseMountMode := inst.vm.BaseMountMode()
	if baseMountMode == "" {
		baseMountMode = m.opts.BaseMountMode
	}
	cpuTemplate := inst.vm.ResolvedCPUTemplate()
	if cpuTemplate == "" {
		cpuTemplate = m.opts.CPUTemplatePolicy
	}

	snapNetMode := effectiveNetworkMode(inst.networkMode)
	var (
		snapSlotIPv4 string
		snapSlotIPv6 string
		snapTapName  string
		snapGuestMAC string
		snapNetGen   uint64
	)
	if inst.networkAlloc != nil {
		snapSlotIPv4 = inst.networkAlloc.SlotIPv4
		snapSlotIPv6 = inst.networkAlloc.SlotIPv6
		snapTapName = inst.networkAlloc.TapName
		snapGuestMAC = inst.networkAlloc.GuestMAC
		snapNetGen = inst.networkAlloc.Generation
	}

	if _, intentErr := m.opts.ComputeStore.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:         snapID,
		ParentSnapshotID:   parentSnapID,
		SandboxID:          inst.sandboxID,
		SandboxInstanceUID: inst.instanceUID,
		Kind:               kind,
		MemMode:            memMode,
		RootFSDiskID:       inst.rootfsDiskID,
		RootFSBranch:       inst.rootfsBranch,
		RootFSCommitID:     rootfsCmt.ID,
		WorkspaceDiskID:    inst.wsDiskID,
		WorkspaceBranch:    inst.wsBranch,
		WorkspaceCommitID:  wsCommitID,
		VMStatePath:        vmStatePath,
		MemFilePath:        memPath,
		MemSizeMiB:         inst.memSizeMiB,
		VCPUs:              inst.vcpus,
		BaseMountMode:      baseMountMode,
		CPUTemplate:        cpuTemplate,
		NetworkMode:        snapNetMode,
		SlotIPv4:           snapSlotIPv4,
		SlotIPv6:           snapSlotIPv6,
		TapName:            snapTapName,
		GuestMAC:           snapGuestMAC,
		NetworkGeneration:  snapNetGen,
		EgressPolicy:       inst.egressPolicy.Clone(),
	}); intentErr != nil {
		return failWithThaw(fmt.Errorf("create snapshot intent: %w", intentErr))
	}
	intentCreated = true

	fcSnapType := firecracker.SnapshotTypeFull
	if memMode == computestore.SnapshotMemModeDiff {
		fcSnapType = firecracker.SnapshotTypeDiff
	}
	if snapErr := inst.vm.CreateSnapshot(ctx, firecracker.SnapshotSpec{
		Type:            fcSnapType,
		DestVMStatePath: vmStatePath,
		DestMemFilePath: memPath,
		ResumeAfter:     resumeAfter,
	}); snapErr != nil {
		return failWithThaw(fmt.Errorf("create firecracker snapshot: %w", snapErr))
	}

	var savedREAPPath string
	if inst.pager != nil {
		if rec := inst.pager.REAPRecorder(); rec != nil && len(rec.Offsets()) > 0 {
			if saveErr := rec.SaveFile(reapPath); saveErr != nil {
				m.logger.Warn("save reap profile failed",
					"sandbox_id", inst.sandboxID,
					"snapshot_id", snapID,
					"error", saveErr,
				)
			} else {
				savedREAPPath = reapPath
			}
		}
	}

	readyRec, err := m.opts.ComputeStore.MarkSnapshotReady(ctx, snapID, computestore.SnapshotReadyUpdate{
		RootFSDiskID:      inst.rootfsDiskID,
		RootFSBranch:      inst.rootfsBranch,
		RootFSCommitID:    rootfsCmt.ID,
		WorkspaceDiskID:   inst.wsDiskID,
		WorkspaceBranch:   inst.wsBranch,
		WorkspaceCommitID: wsCommitID,
		VMStatePath:       vmStatePath,
		MemFilePath:       memPath,
		REAPPath:          savedREAPPath,
		MemSizeMiB:        inst.memSizeMiB,
		VCPUs:             inst.vcpus,
		BaseMountMode:     baseMountMode,
		CPUTemplate:       cpuTemplate,
		NetworkMode:       snapNetMode,
		SlotIPv4:          snapSlotIPv4,
		SlotIPv6:          snapSlotIPv6,
		TapName:           snapTapName,
		GuestMAC:          snapGuestMAC,
		NetworkGeneration: snapNetGen,
		EgressPolicy:      inst.egressPolicy.Clone(),
	})
	if err != nil {
		return failWithThaw(fmt.Errorf("mark snapshot ready: %w", err))
	}

	inst.snapMu.Lock()
	inst.lastSnapshotID = readyRec.SnapshotID
	inst.diffBaselineValid = true
	inst.snapMu.Unlock()

	if resumeAfter {
		if _, thawErr := inst.guest.Thaw(ctx, guestproto.ThawRequest{}); thawErr != nil {
			m.failClosedVM(ctx, inst, thawErr)
			return SnapshotInfo{}, fmt.Errorf("%w: %w", ErrThawFailed, thawErr)
		}
	}

	inst.touchActivity(m.now())
	return snapshotInfoFromRecord(readyRec), nil
}

func (m *Manager) CheckpointSandbox(ctx context.Context, req CheckpointRequest) (SnapshotInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	id := strings.TrimSpace(req.SandboxID)
	if id == "" {
		return SnapshotInfo{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	unlock := m.lockSandboxOp(id)
	defer unlock()

	inst, err := m.runningInstanceOrStateErr(ctx, id)
	if err != nil {
		return SnapshotInfo{}, err
	}

	return m.captureSnapshotLocked(ctx, inst, req, true)
}

func (m *Manager) ListSnapshots(ctx context.Context, filter computestore.SnapshotFilter) ([]SnapshotInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	recs, err := m.opts.ComputeStore.ListSnapshots(ctx, filter)
	if err != nil {
		return nil, err
	}
	out := make([]SnapshotInfo, 0, len(recs))
	for i := range recs {
		out = append(out, snapshotInfoFromRecord(recs[i]))
	}
	return out, nil
}

func (m *Manager) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	id, err := validateSnapshotIDValue(snapshotID)
	if err != nil {
		return err
	}

	liveLeases := m.activeLeaseHolders(id)
	storeErr := m.opts.ComputeStore.CheckSnapshotDeletable(ctx, id)
	if errors.Is(storeErr, computestore.ErrSnapshotNotFound) {
		return ErrSnapshotNotFound
	}

	storeBlocked, hasStoreBlocked := errors.AsType[*computestore.SnapshotBlockedError](storeErr)
	if hasStoreBlocked || len(liveLeases) > 0 {
		merged := &SnapshotBlockedError{
			SnapshotID: id,
		}
		if hasStoreBlocked {
			merged.ChildSnapshotIDs = slices.Clone(storeBlocked.ChildSnapshotIDs)
			merged.HibernatedSandboxIDs = slices.Clone(storeBlocked.HibernatedSandboxIDs)
			merged.ActiveLeaseIDs = slices.Clone(storeBlocked.ActiveLeaseIDs)
		}
		if len(liveLeases) > 0 {
			leaseSet := make(map[string]struct{}, len(merged.ActiveLeaseIDs)+len(liveLeases))
			for _, h := range merged.ActiveLeaseIDs {
				leaseSet[h] = struct{}{}
			}
			for _, h := range liveLeases {
				leaseSet[h] = struct{}{}
			}
			merged.ActiveLeaseIDs = make([]string, 0, len(leaseSet))
			for h := range leaseSet {
				merged.ActiveLeaseIDs = append(merged.ActiveLeaseIDs, h)
			}
			slices.Sort(merged.ActiveLeaseIDs)
		}
		return fmt.Errorf("%w: %w", ErrSnapshotBlocked, merged)
	}
	if storeErr != nil {
		return storeErr
	}

	rec, err := m.opts.ComputeStore.MarkSnapshotDeleting(ctx, id)
	if err != nil {
		if errors.Is(err, computestore.ErrSnapshotNotFound) {
			return ErrSnapshotNotFound
		}
		if blocked, ok := errors.AsType[*computestore.SnapshotBlockedError](err); ok {
			return fmt.Errorf("%w: %w", ErrSnapshotBlocked, blocked)
		}
		return err
	}

	if rmErr := m.removeSnapshotArtifacts(rec); rmErr != nil {
		return fmt.Errorf("remove snapshot artifacts for %s: %w", id, rmErr)
	}

	if delErr := m.opts.ComputeStore.DeleteSnapshot(ctx, id); delErr != nil && !errors.Is(delErr, computestore.ErrSnapshotNotFound) {
		return delErr
	}
	return nil
}

func (m *Manager) runningInstanceOrStateErr(ctx context.Context, sandboxID string) (*activeSandbox, error) {
	id := strings.TrimSpace(sandboxID)
	if id == "" {
		return nil, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}
	m.mu.Lock()
	inst := m.active[id]
	m.mu.Unlock()
	if inst != nil {
		return inst, nil
	}
	rec, err := m.opts.ComputeStore.GetBySandboxID(ctx, id)
	if err == nil && rec.State == computestore.StateHibernated {
		return nil, fmt.Errorf("%w: %s", ErrHibernated, id)
	}
	return nil, fmt.Errorf("%w: %s", ErrNotRunning, id)
}
