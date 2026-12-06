package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

type restoreSandboxParams struct {
	sandboxID    string
	rec          computestore.SandboxRecord
	lineage      []computestore.SnapshotRecord
	wsReadOnly   bool
	wsMountPoint string
	onFailStore  func(ctx context.Context) error
}

func snapshotLineageIDs(lineage []computestore.SnapshotRecord) []string {
	ids := make([]string, 0, len(lineage))
	for i := range lineage {
		if lineage[i].SnapshotID != "" {
			ids = append(ids, lineage[i].SnapshotID)
		}
	}
	return ids
}

func (m *Manager) restoreSandboxFromSnapshot(
	ctx context.Context,
	params restoreSandboxParams,
) (*activeSandbox, computestore.SandboxRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, computestore.SandboxRecord{}, err
	}
	if m.runtime.restorer == nil {
		return nil, computestore.SandboxRecord{}, fmt.Errorf("%w: vm restorer is not configured", ErrInvalidOptions)
	}
	if len(params.lineage) == 0 {
		return nil, computestore.SandboxRecord{}, fmt.Errorf("%w: empty snapshot lineage", ErrInvalidRequest)
	}

	leaf := params.lineage[0]
	sandboxID := params.sandboxID
	rec := params.rec

	var (
		rollbacks             []func(context.Context) error
		vmStopFailed          bool
		resourceCleanupFailed bool
	)
	pushRollback := func(fn func(context.Context) error) {
		rollbacks = append(rollbacks, fn)
	}
	failRestore := func(cause error) (*activeSandbox, computestore.SandboxRecord, error) {
		rbCtx, rbCancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.RollbackTimeout)
		defer rbCancel()
		var errs error
		for _, fn := range slices.Backward(rollbacks) {
			if rbErr := fn(rbCtx); rbErr != nil {
				errs = errors.Join(errs, rbErr)
			}
		}
		if params.onFailStore != nil && !resourceCleanupFailed {
			if sErr := params.onFailStore(rbCtx); sErr != nil {
				errs = errors.Join(errs, sErr)
			}
		}
		return nil, computestore.SandboxRecord{}, errors.Join(cause, errs)
	}

	blkDev, err := m.opts.BlkManager.Attach(ctx, blk.AttachRequest{
		DiskID: rec.RootFSDiskID,
		Branch: rec.RootFSBranch,
	})
	if err != nil {
		return failRestore(fmt.Errorf("attach restored rootfs ublk: %w", err))
	}
	pushRollback(func(rbCtx context.Context) error {
		if vmStopFailed {
			return nil
		}
		detErr := blkDev.Detach(rbCtx, true)
		if detErr != nil {
			resourceCleanupFailed = true
		}
		return detErr
	})

	blkInfo := blkDev.Info()
	ublkDevID := int32(blkInfo.DeviceID)

	vcpus := leaf.VCPUs
	if vcpus <= 0 {
		vcpus = m.opts.DefaultVCPUs
	}
	memMiB := leaf.MemSizeMiB
	if memMiB <= 0 {
		memMiB = m.opts.DefaultMemMiB
	}
	baseMountMode := leaf.BaseMountMode
	if baseMountMode == "" {
		baseMountMode = m.opts.BaseMountMode
	}
	cpuPolicy := m.opts.CPUTemplatePolicy
	if cpuPolicy == "" {
		cpuPolicy = firecracker.CPUTemplateAuto
	}

	restoreSpec := firecracker.RestoreSpec{
		VMID:              sandboxID,
		FirecrackerBin:    m.opts.FirecrackerBin,
		JailerBin:         m.opts.JailerBin,
		UID:               rec.JailerUID,
		GID:               rec.JailerGID,
		ChrootBaseDir:     m.opts.ChrootBaseDir,
		ParentCgroup:      m.opts.ParentCgroup,
		BaseEROFSPath:     m.opts.BaseEROFSPath,
		BaseMountMode:     baseMountMode,
		RootFSDevicePath:  blkInfo.DevicePath,
		CPUTemplatePolicy: cpuPolicy,
		VCPUs:             vcpus,
		MemSizeMiB:        memMiB,
		VMStatePath:       leaf.VMStatePath,
		MemBackendType:    m.opts.RestoreBackend,
		MemFilePath:       leaf.MemFilePath,
		IsDiffSnapshot:    leaf.MemMode == computestore.SnapshotMemModeDiff,
		TrackDirtyPages:   true,
		ResumeVM:          true,
	}

	layout, err := firecracker.ComputeRestoreChrootLayout(restoreSpec, m.opts.CgroupRoot)
	if err != nil {
		return failRestore(fmt.Errorf("compute restore chroot layout: %w", err))
	}

	rec, err = m.opts.ComputeStore.UpdateSpawnResources(ctx, rec.SandboxInstanceUID, computestore.SpawnResourcesUpdate{
		CgroupPath:   layout.RelativeCgroupPath,
		ChrootDir:    layout.ChrootDir,
		UblkDevID:    &ublkDevID,
		VsockUDSPath: layout.HostVsockUDSPath,
	})
	if err != nil {
		return failRestore(fmt.Errorf("persist restore spawn resources: %w", err))
	}

	wsSecret, err := randomSecret(32)
	if err != nil {
		return failRestore(fmt.Errorf("generate wschan secret: %w", err))
	}
	wsAuth := wschan.NewHMACAuthenticatorWithOptions(wsSecret, wschan.HMACAuthenticatorOptions{
		Now:    m.now,
		MaxTTL: m.opts.WorkspaceGrantTTL + m.opts.RollbackTimeout,
	})
	peerUID := rec.JailerUID
	peerPolicy := &wschan.PeerPolicy{ExpectedUID: &peerUID}
	wsServer := wschan.NewServer(wschan.ServerOptions{
		LeaseClient: m.opts.Node,
		BackendFactory: func(diskID uuid.UUID, branch string) vfs.Backend {
			return disk.NewBranchBackend(m.opts.Node, diskID, branch)
		},
		DiskInfoGetter: m.opts.Node,
		Authenticator:  wsAuth,
		PeerPolicy:     peerPolicy,
		Logger:         m.logger,
		Now:            m.now,
	})

	wsSockPath := firecracker.VsockGuestControlPortPath(layout.HostVsockUDSPath)
	rootUID := 0
	jailerGID := int(rec.JailerGID)
	wsLn, _, err := wschan.Listen(wschan.ListenConfig{
		Addr:        "unix://" + wsSockPath,
		SocketMode:  0o660,
		SocketUID:   &rootUID,
		SocketGID:   &jailerGID,
		SocketChown: m.runtime.socketChown,
		PeerPolicy:  peerPolicy,
	})
	if err != nil {
		return failRestore(fmt.Errorf("pre-bind restore wschan listener: %w", err))
	}
	wsServeDone := make(chan struct{})
	go func() {
		defer close(wsServeDone)
		_ = wsServer.Serve(wsLn)
	}()
	pushRollback(func(rbCtx context.Context) error {
		shutErr := shutdownWSChan(rbCtx, wsServer, wsLn, wsServeDone)
		if shutErr != nil {
			resourceCleanupFailed = true
		}
		return shutErr
	})

	pinnedIDs := snapshotLineageIDs(params.lineage)
	m.pinSnapshots(sandboxID, pinnedIDs)
	pushRollback(func(_ context.Context) error {
		m.unpinSnapshots(sandboxID, pinnedIDs)
		return nil
	})

	var (
		pagerMu sync.Mutex
		pager   pagerHandle
	)
	if m.opts.RestoreBackend == firecracker.MemBackendUffd {
		restoreSpec.PrepareUFFD = func(pCtx context.Context, rLayout firecracker.RestoreChrootLayout) error {
			ph, pErr := m.runtime.pagerStarter.Start(pCtx, pagerStartRequest{
				SocketPath:        rLayout.HostUFFDSocketPath,
				PeerUID:           rec.JailerUID,
				PeerGID:           rec.JailerGID,
				Lineage:           params.lineage,
				REAPPath:          leaf.REAPPath,
				PerVMREAPMaxBytes: m.opts.PerVMREAPMaxBytes,
				GlobalBudget:      m.opts.GlobalBudget,
				Logger:            m.logger,
				SocketChown:       m.runtime.socketChown,
			})
			if pErr != nil {
				return pErr
			}
			pagerMu.Lock()
			pager = ph
			pagerMu.Unlock()
			return nil
		}
		pushRollback(func(_ context.Context) error {
			pagerMu.Lock()
			ph := pager
			pagerMu.Unlock()
			if ph != nil {
				return ph.Close()
			}
			return nil
		})
	}

	vm, err := m.runtime.restorer.Restore(ctx, restoreSpec)
	if err != nil {
		return failRestore(fmt.Errorf("restore firecracker vm: %w", err))
	}
	pushRollback(func(rbCtx context.Context) error {
		stopErr := callWithRecover("stop restored vm "+sandboxID, func() error {
			return vm.Stop(rbCtx)
		})
		if stopErr != nil {
			vmStopFailed = true
			resourceCleanupFailed = true
		}
		return stopErr
	})

	dialCtx, dialCancel := context.WithTimeout(ctx, m.opts.GuestReadyTimeout)
	guestCli, err := m.runtime.dialer.Dial(dialCtx, vm, guestproto.ClientOptions{
		MaxConcurrentProcWaits: m.opts.MaxProcWaitsPerVM,
	})
	dialCancel()
	if err != nil {
		return failRestore(fmt.Errorf("dial restored guest agent: %w", err))
	}
	pushRollback(func(_ context.Context) error {
		return guestCli.Close()
	})

	var wsEpoch uint64
	if !params.wsReadOnly {
		wsBM, bmErr := m.branchMeta(ctx, rec.WorkspaceDiskID, rec.WorkspaceBranch)
		if bmErr != nil {
			return failRestore(fmt.Errorf("lookup restored workspace branch epoch: %w", bmErr))
		}
		wsEpoch = wsBM.WriterEpoch
		if wsEpoch == 0 {
			wsEpoch = 1
		}
	}

	vmPID := int32(vm.PID())
	grant := wschan.Grant{
		DiskID:             rec.WorkspaceDiskID,
		Branch:             rec.WorkspaceBranch,
		ReadOnly:           params.wsReadOnly,
		SandboxInstanceUID: rec.SandboxInstanceUID,
		WriterEpoch:        wsEpoch,
		PeerUID:            &peerUID,
		PeerPID:            &vmPID,
		ExpiresAt:          m.now().UTC().Add(m.opts.WorkspaceGrantTTL),
	}
	token, err := wschan.IssueToken(wsSecret, grant)
	if err != nil {
		return failRestore(fmt.Errorf("issue restored workspace grant token: %w", err))
	}

	entropySeed, err := randomSecret(32)
	if err != nil {
		return failRestore(fmt.Errorf("generate post-restore entropy seed: %w", err))
	}

	if _, postErr := guestCli.PostRestore(ctx, guestproto.PostRestoreRequest{
		Workspace: &guestproto.WorkspaceRebindParams{
			Endpoint:           fmt.Sprintf("vsock://host:%d", firecracker.DefaultGuestControlPort),
			Token:              token,
			DiskID:             rec.WorkspaceDiskID.String(),
			Branch:             rec.WorkspaceBranch,
			ReadOnly:           params.wsReadOnly,
			SandboxInstanceUID: rec.SandboxInstanceUID.String(),
			WriterEpoch:        wsEpoch,
		},
		EntropySeed:       entropySeed,
		VMGenID:           uuid.NewString(),
		WallClockUnixNano: m.now().UTC().UnixNano(),
		DropCaches:        true,
	}); postErr != nil {
		return failRestore(fmt.Errorf("post-restore guest handoff: %w", postErr))
	}

	runningRec, err := m.opts.ComputeStore.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{
		VMPID:        vm.PID(),
		UblkDevID:    &ublkDevID,
		VsockUDSPath: layout.HostVsockUDSPath,
	})
	if err != nil {
		return failRestore(fmt.Errorf("mark restored sandbox running: %w", err))
	}

	pagerMu.Lock()
	activePager := pager
	pagerMu.Unlock()

	mountPoint := strings.TrimSpace(params.wsMountPoint)
	if mountPoint == "" {
		mountPoint = m.opts.WorkspaceMountPoint
	}

	inst := &activeSandbox{
		sandboxID:         sandboxID,
		instanceUID:       runningRec.SandboxInstanceUID,
		vm:                vm,
		guest:             guestCli,
		wsServer:          wsServer,
		wsListener:        wsLn,
		wsServeDone:       wsServeDone,
		wsSecret:          wsSecret,
		wsDiskID:          rec.WorkspaceDiskID,
		wsBranch:          rec.WorkspaceBranch,
		wsReadOnly:        params.wsReadOnly,
		wsMountPoint:      mountPoint,
		rootfsDiskID:      rec.RootFSDiskID,
		rootfsBranch:      rec.RootFSBranch,
		jailerUID:         runningRec.JailerUID,
		jailerGID:         runningRec.JailerGID,
		vcpus:             vcpus,
		memSizeMiB:        memMiB,
		blkDev:            blkDev,
		pager:             activePager,
		pinnedSnapshots:   pinnedIDs,
		procWaitSem:       make(chan struct{}, m.opts.MaxProcWaitsPerVM),
		stopWatchCh:       make(chan struct{}),
		diffBaselineValid: false,
	}
	inst.touchActivity(m.now())

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return failRestore(ErrManagerClosed)
	}
	m.active[sandboxID] = inst
	m.watcherWg.Add(1)
	m.mu.Unlock()

	go m.watchVMExit(inst)
	return inst, runningRec, nil
}

func (m *Manager) resolveForkTargetIDs(req ForkSandboxRequest, sourceID string) ([]string, error) {
	if len(req.TargetSandboxIDs) > 0 {
		if req.Count > 0 && req.Count != len(req.TargetSandboxIDs) {
			return nil, fmt.Errorf("%w: count (%d) conflicts with target_sandbox_ids length (%d)", ErrInvalidRequest, req.Count, len(req.TargetSandboxIDs))
		}
		if len(req.TargetSandboxIDs) > m.opts.MaxForkFanout {
			return nil, fmt.Errorf("%w: fork fanout %d exceeds max_fork_fanout %d", ErrInvalidRequest, len(req.TargetSandboxIDs), m.opts.MaxForkFanout)
		}
		seen := make(map[string]struct{}, len(req.TargetSandboxIDs))
		out := make([]string, 0, len(req.TargetSandboxIDs))
		for _, raw := range req.TargetSandboxIDs {
			id := strings.TrimSpace(raw)
			if id == "" {
				return nil, fmt.Errorf("%w: target sandbox_id must not be empty", ErrInvalidRequest)
			}
			if id == sourceID {
				return nil, fmt.Errorf("%w: target sandbox_id %q must differ from source", ErrInvalidRequest, id)
			}
			if _, dup := seen[id]; dup {
				return nil, fmt.Errorf("%w: duplicate target sandbox_id %q", ErrInvalidRequest, id)
			}
			seen[id] = struct{}{}
			out = append(out, id)
		}
		return out, nil
	}

	if req.Count < 1 || req.Count > m.opts.MaxForkFanout {
		return nil, fmt.Errorf("%w: fork count must be in [1, %d], got %d", ErrInvalidRequest, m.opts.MaxForkFanout, req.Count)
	}
	prefix := strings.TrimSpace(req.Prefix)
	if prefix == "" {
		if sourceID != "" {
			prefix = sourceID + "-fork"
		} else {
			prefix = "fork"
		}
	}
	out := make([]string, 0, req.Count)
	for i := range req.Count {
		out = append(out, fmt.Sprintf("%s-%d", prefix, i+1))
	}
	return out, nil
}

type createdForkChild struct {
	sandboxID    string
	inst         *activeSandbox
	rootfsDiskID uuid.UUID
	rootfsBranch string
	wsDiskID     uuid.UUID
	wsBranch     string
}

func (m *Manager) ForkSandbox(ctx context.Context, req ForkSandboxRequest) (ForkSandboxResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ForkSandboxResult{}, err
	}

	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return ForkSandboxResult{}, ErrManagerClosed
	}

	sourceID := strings.TrimSpace(req.SourceSandboxID)
	fromSnapID := strings.TrimSpace(req.FromSnapshotID)
	if sourceID == "" && fromSnapID == "" {
		return ForkSandboxResult{}, fmt.Errorf("%w: either source_sandbox_id or from_snapshot_id is required", ErrInvalidRequest)
	}

	targetIDs, err := m.resolveForkTargetIDs(req, sourceID)
	if err != nil {
		return ForkSandboxResult{}, err
	}

	for _, tid := range targetIDs {
		m.mu.Lock()
		_, exists := m.active[tid]
		m.mu.Unlock()
		if exists {
			return ForkSandboxResult{}, fmt.Errorf("%w: %s", ErrAlreadyExists, tid)
		}
		if rec, gErr := m.opts.ComputeStore.GetBySandboxID(ctx, tid); gErr == nil {
			if rec.State.IsActive() || rec.State == computestore.StateHibernated {
				return ForkSandboxResult{}, fmt.Errorf("%w: %s", ErrAlreadyExists, tid)
			}
		}
	}

	var (
		implicitForkBase bool
		sourceInst       *activeSandbox
		prevSourceSnapID string
		prevSourceDiffOK bool
		parentSandboxID  = sourceID
		wsReadOnly       bool
		wsMountPoint     = m.opts.WorkspaceMountPoint
	)

	if fromSnapID == "" {
		unlockSrc := m.lockSandboxOp(sourceID)
		inst, rErr := m.runningInstanceOrStateErr(ctx, sourceID)
		if rErr != nil {
			unlockSrc()
			return ForkSandboxResult{}, rErr
		}
		inst.snapMu.Lock()
		prevSourceSnapID = inst.lastSnapshotID
		prevSourceDiffOK = inst.diffBaselineValid
		inst.snapMu.Unlock()
		sourceInst = inst
		wsReadOnly = inst.wsReadOnly
		wsMountPoint = inst.wsMountPoint

		snapInfo, ckptErr := m.captureSnapshotLocked(ctx, inst, CheckpointRequest{
			SandboxID: sourceID,
			Kind:      computestore.SnapshotKindForkBase,
		}, true)
		unlockSrc()
		if ckptErr != nil {
			return ForkSandboxResult{}, fmt.Errorf("capture implicit fork_base snapshot: %w", ckptErr)
		}
		fromSnapID = snapInfo.SnapshotID
		implicitForkBase = true
	}

	lineage, err := m.opts.ComputeStore.SnapshotLineage(ctx, fromSnapID)
	if err != nil {
		if implicitForkBase {
			_ = m.rollbackImplicitForkBase(ctx, fromSnapID, sourceInst, prevSourceSnapID, prevSourceDiffOK)
		}
		if errors.Is(err, computestore.ErrSnapshotNotFound) {
			return ForkSandboxResult{}, ErrSnapshotNotFound
		}
		return ForkSandboxResult{}, err
	}
	for i := range lineage {
		if lineage[i].State != computestore.SnapshotStateReady {
			if implicitForkBase {
				_ = m.rollbackImplicitForkBase(ctx, fromSnapID, sourceInst, prevSourceSnapID, prevSourceDiffOK)
			}
			return ForkSandboxResult{}, fmt.Errorf("%w: snapshot %s is in state %s", computestore.ErrSnapshotNotReady, lineage[i].SnapshotID, lineage[i].State)
		}
	}
	leaf := lineage[0]
	if parentSandboxID == "" {
		parentSandboxID = leaf.SandboxID
	}

	created := make([]createdForkChild, 0, len(targetIDs))
	results := make([]Info, 0, len(targetIDs))

	rollbackAll := func(cause error) (ForkSandboxResult, error) {
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.RollbackTimeout)
		defer cancel()
		var rbErr error
		for _, ch := range slices.Backward(created) {
			if ch.inst != nil {
				if stopErr := m.stopInstance(rbCtx, ch.inst); stopErr != nil {
					rbErr = errors.Join(rbErr, stopErr)
				}
			}
			if ch.wsDiskID != uuid.Nil && ch.wsBranch != "" {
				if brErr := m.opts.Node.DeleteBranch(rbCtx, ch.wsDiskID, ch.wsBranch); brErr != nil && !errors.Is(brErr, disk.ErrNotFound) {
					rbErr = errors.Join(rbErr, brErr)
				}
			}
			if ch.rootfsDiskID != uuid.Nil && ch.rootfsBranch != "" {
				if brErr := m.opts.Node.DeleteBranch(rbCtx, ch.rootfsDiskID, ch.rootfsBranch); brErr != nil && !errors.Is(brErr, disk.ErrNotFound) {
					rbErr = errors.Join(rbErr, brErr)
				}
			}
			if _, delErr := m.opts.ComputeStore.DeleteSandboxRecords(rbCtx, ch.sandboxID); delErr != nil && !errors.Is(delErr, computestore.ErrNotFound) {
				rbErr = errors.Join(rbErr, delErr)
			}
		}
		if implicitForkBase {
			if snapErr := m.rollbackImplicitForkBase(rbCtx, fromSnapID, sourceInst, prevSourceSnapID, prevSourceDiffOK); snapErr != nil {
				rbErr = errors.Join(rbErr, snapErr)
			}
		}
		return ForkSandboxResult{}, errors.Join(cause, rbErr)
	}

	for _, childID := range targetIDs {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return rollbackAll(ctxErr)
		}

		unlockChild := m.lockSandboxOp(childID)
		shortSuffix := uuid.NewString()[:8]
		childRootBranch := fmt.Sprintf("fork-%s-%s", childID, shortSuffix)
		childWSBranch := fmt.Sprintf("fork-%s-%s", childID, shortSuffix)

		if _, fErr := m.opts.Node.ForkBranch(ctx, leaf.RootFSDiskID, "", childRootBranch, leaf.RootFSCommitID); fErr != nil {
			unlockChild()
			return rollbackAll(fmt.Errorf("fork rootfs branch for %s: %w", childID, fErr))
		}
		if _, fErr := m.opts.Node.ForkBranch(ctx, leaf.WorkspaceDiskID, "", childWSBranch, leaf.WorkspaceCommitID); fErr != nil {
			_ = m.opts.Node.DeleteBranch(context.WithoutCancel(ctx), leaf.RootFSDiskID, childRootBranch)
			unlockChild()
			return rollbackAll(fmt.Errorf("fork workspace branch for %s: %w", childID, fErr))
		}

		spawnRec, spawnErr := m.opts.ComputeStore.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
			SandboxID:         childID,
			RootFSDiskID:      leaf.RootFSDiskID,
			RootFSBranch:      childRootBranch,
			WorkspaceDiskID:   leaf.WorkspaceDiskID,
			WorkspaceBranch:   childWSBranch,
			OwnsRootFSDisk:    false,
			OwnsWorkspaceDisk: false,
			SourceSnapshotID:  fromSnapID,
			ParentSandboxID:   parentSandboxID,
		})
		if spawnErr != nil {
			_ = m.opts.Node.DeleteBranch(context.WithoutCancel(ctx), leaf.WorkspaceDiskID, childWSBranch)
			_ = m.opts.Node.DeleteBranch(context.WithoutCancel(ctx), leaf.RootFSDiskID, childRootBranch)
			unlockChild()
			if errors.Is(spawnErr, computestore.ErrSandboxAlreadyActive) || errors.Is(spawnErr, computestore.ErrSandboxHibernated) {
				return rollbackAll(fmt.Errorf("%w: %w", ErrAlreadyExists, spawnErr))
			}
			return rollbackAll(fmt.Errorf("reserve fork spawn intent for %s: %w", childID, spawnErr))
		}

		childInst, runningRec, restoreErr := m.restoreSandboxFromSnapshot(ctx, restoreSandboxParams{
			sandboxID:    childID,
			rec:          spawnRec,
			lineage:      lineage,
			wsReadOnly:   wsReadOnly,
			wsMountPoint: wsMountPoint,
			onFailStore: func(rbCtx context.Context) error {
				relErr := m.opts.ComputeStore.Release(rbCtx, spawnRec.SandboxInstanceUID)
				if errors.Is(relErr, computestore.ErrNotFound) {
					return nil
				}
				return relErr
			},
		})
		unlockChild()
		if restoreErr != nil {
			_ = m.opts.Node.DeleteBranch(context.WithoutCancel(ctx), leaf.WorkspaceDiskID, childWSBranch)
			_ = m.opts.Node.DeleteBranch(context.WithoutCancel(ctx), leaf.RootFSDiskID, childRootBranch)
			return rollbackAll(fmt.Errorf("restore forked sandbox %s: %w", childID, restoreErr))
		}

		created = append(created, createdForkChild{
			sandboxID:    childID,
			inst:         childInst,
			rootfsDiskID: leaf.RootFSDiskID,
			rootfsBranch: childRootBranch,
			wsDiskID:     leaf.WorkspaceDiskID,
			wsBranch:     childWSBranch,
		})
		results = append(results, infoFromRecord(runningRec))
	}

	return ForkSandboxResult{
		SourceSnapshotID: fromSnapID,
		Sandboxes:        results,
	}, nil
}

func (m *Manager) rollbackImplicitForkBase(
	ctx context.Context,
	snapID string,
	sourceInst *activeSandbox,
	prevSnapID string,
	prevDiffValid bool,
) error {
	if sourceInst != nil {
		sourceInst.snapMu.Lock()
		if sourceInst.lastSnapshotID == snapID {
			sourceInst.lastSnapshotID = prevSnapID
			sourceInst.diffBaselineValid = prevDiffValid
		}
		sourceInst.snapMu.Unlock()
	}
	err := m.DeleteSnapshot(ctx, snapID)
	if errors.Is(err, ErrSnapshotNotFound) {
		return nil
	}
	return err
}
