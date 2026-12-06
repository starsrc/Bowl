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

const defaultForkConcurrency = 8

type restoreSandboxParams struct {
	sandboxID       string
	rec             computestore.SandboxRecord
	lineage         []computestore.SnapshotRecord
	wsReadOnly      bool
	wsMountPoint    string
	networkMode     NetworkMode
	egressPolicy    *EgressPolicy
	preAllocatedNet *NetworkAllocation
	onFailStore     func(ctx context.Context) error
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
	netMode := effectiveNetworkMode(params.networkMode, rec.NetworkMode, leaf.NetworkMode)
	netPolicy := params.egressPolicy.Clone()
	if netPolicy == nil {
		netPolicy = rec.EgressPolicy.Clone()
	}
	if netPolicy == nil {
		netPolicy = leaf.EgressPolicy.Clone()
	}
	hitlRules := hitlRulesFromRecords(rec.HITLRules)
	secretNames := append([]string(nil), rec.SecretNames...)
	boundSecrets, secretEnv, secErr := m.resolveGhostSecrets(ctx, secretNames)
	if secErr != nil {
		if params.onFailStore != nil {
			_ = params.onFailStore(context.WithoutCancel(ctx))
		}
		return nil, computestore.SandboxRecord{}, secErr
	}
	defer zeroizeBoundSecrets(boundSecrets)
	mitmEnabled := rec.MITMEnabled || m.opts.MITMEnabled || len(boundSecrets) > 0
	traceEnabled := rec.TraceEnabled || m.opts.TraceEnabled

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

	var (
		netAlloc            *NetworkAllocation
		needsSingleRegister bool
	)
	if netMode == NetworkModeEgress {
		if err := m.ensureEgressHealthy(); err != nil {
			if params.preAllocatedNet != nil && m.opts.Network != nil {
				allocCopy := *params.preAllocatedNet
				pushRollback(func(rbCtx context.Context) error {
					relErr := m.opts.Network.Release(rbCtx, allocCopy)
					if relErr != nil {
						resourceCleanupFailed = true
					}
					return relErr
				})
			}
			return failRestore(err)
		}
		if params.preAllocatedNet != nil {
			allocCopy := *params.preAllocatedNet
			netAlloc = &allocCopy
		} else {
			alloc, allocErr := m.opts.Network.Allocate(ctx, NetworkAllocateRequest{
				SandboxID:          sandboxID,
				SandboxInstanceUID: rec.SandboxInstanceUID,
				JailerUID:          rec.JailerUID,
				JailerGID:          rec.JailerGID,
				EgressPolicy:       netPolicy,
				Secrets:            cloneBoundSecrets(boundSecrets),
				HITLRules:          cloneHITLRules(hitlRules),
				MITMEnabled:        mitmEnabled,
			})
			if allocErr != nil {
				return failRestore(fmt.Errorf("allocate restored sandbox network: %w", allocErr))
			}
			allocCopy := alloc
			if len(allocCopy.Secrets) == 0 && len(boundSecrets) > 0 {
				allocCopy.Secrets = cloneBoundSecrets(boundSecrets)
			}
			if len(allocCopy.HITLRules) == 0 && len(hitlRules) > 0 {
				allocCopy.HITLRules = cloneHITLRules(hitlRules)
			}
			if mitmEnabled {
				allocCopy.MITMEnabled = true
			}
			netAlloc = &allocCopy
			needsSingleRegister = true
		}
		allocToRelease := *netAlloc
		pushRollback(func(rbCtx context.Context) error {
			if vmStopFailed {
				return nil
			}
			relErr := m.opts.Network.Release(rbCtx, allocToRelease)
			if relErr != nil {
				resourceCleanupFailed = true
			}
			return relErr
		})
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
	spawnUpdate := computestore.SpawnResourcesUpdate{
		UblkDevID:    &ublkDevID,
		NetworkMode:  netMode,
		EgressPolicy: netPolicy,
	}
	if netAlloc != nil {
		restoreSpec.NetNSPath = m.opts.Network.NetNSPath()
		restoreSpec.NetworkOverrides = []firecracker.NetworkOverride{
			{
				IfaceID:     firecracker.DefaultNetworkIfaceID,
				HostDevName: netAlloc.TapName,
			},
		}
		spawnUpdate.SlotIPv4 = netAlloc.SlotIPv4
		spawnUpdate.SlotIPv6 = netAlloc.SlotIPv6
		spawnUpdate.TapName = netAlloc.TapName
		spawnUpdate.GuestMAC = netAlloc.GuestMAC
		spawnUpdate.NetworkGeneration = netAlloc.Generation
	}

	layout, err := firecracker.ComputeRestoreChrootLayout(restoreSpec, m.opts.CgroupRoot)
	if err != nil {
		return failRestore(fmt.Errorf("compute restore chroot layout: %w", err))
	}
	spawnUpdate.CgroupPath = layout.RelativeCgroupPath
	spawnUpdate.ChrootDir = layout.ChrootDir
	spawnUpdate.VsockUDSPath = layout.HostVsockUDSPath

	rec, err = m.opts.ComputeStore.UpdateSpawnResources(ctx, rec.SandboxInstanceUID, spawnUpdate)
	if err != nil {
		return failRestore(fmt.Errorf("persist restore spawn resources: %w", err))
	}
	if needsSingleRegister && netAlloc != nil {
		if regErr := m.opts.Network.BatchRegister(ctx, []NetworkAllocation{*netAlloc}); regErr != nil {
			return failRestore(fmt.Errorf("register restored sandbox network slot: %w", regErr))
		}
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
		networkMode:       netMode,
		egressPolicy:      netPolicy.Clone(),
		networkAlloc:      netAlloc,
		secretNames:       secretNames,
		secretEnv:         secretEnv,
		hitlRules:         hitlRules,
		mitmEnabled:       mitmEnabled,
		traceEnabled:      traceEnabled,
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

type preparedForkChild struct {
	sandboxID         string
	rootfsDiskID      uuid.UUID
	rootfsBranch      string
	wsDiskID          uuid.UUID
	wsBranch          string
	spawnRec          computestore.SandboxRecord
	hasSpawnRec       bool
	netAlloc          *NetworkAllocation
	netOwnedByRestore bool
	restoreStarted    bool
	inst              *activeSandbox
	runningRec        computestore.SandboxRecord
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

	sortedLockIDs := slices.Clone(targetIDs)
	slices.Sort(sortedLockIDs)
	childUnlocks := make([]func(), 0, len(sortedLockIDs))
	for _, tid := range sortedLockIDs {
		childUnlocks = append(childUnlocks, m.lockSandboxOp(tid))
	}
	defer func() {
		for _, unlock := range slices.Backward(childUnlocks) {
			unlock()
		}
	}()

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
		if _, _, netCheckErr := m.resolveForkNetwork(
			inst.networkMode,
			inst.egressPolicy,
			req.NetworkMode,
			req.EgressPolicy,
			"sandbox "+sourceID,
		); netCheckErr != nil {
			unlockSrc()
			return ForkSandboxResult{}, netCheckErr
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

	netMode, netPolicy, err := m.resolveForkNetwork(
		leaf.NetworkMode,
		leaf.EgressPolicy,
		req.NetworkMode,
		req.EgressPolicy,
		"snapshot "+fromSnapID,
	)
	if err != nil {
		if implicitForkBase {
			_ = m.rollbackImplicitForkBase(ctx, fromSnapID, sourceInst, prevSourceSnapID, prevSourceDiffOK)
		}
		return ForkSandboxResult{}, err
	}

	prepared := make([]preparedForkChild, len(targetIDs))
	for i, childID := range targetIDs {
		prepared[i].sandboxID = childID
		prepared[i].rootfsDiskID = leaf.RootFSDiskID
		prepared[i].wsDiskID = leaf.WorkspaceDiskID
	}

	rollbackAll := func(cause error) (ForkSandboxResult, error) {
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.RollbackTimeout)
		defer cancel()
		var (
			errMu sync.Mutex
			rbErr error
		)
		addErr := func(e error) {
			if e == nil {
				return
			}
			errMu.Lock()
			rbErr = errors.Join(rbErr, e)
			errMu.Unlock()
		}

		var rbWG sync.WaitGroup
		for i := range prepared {
			ch := &prepared[i]
			rbWG.Go(func() {
				if ch.inst != nil {
					addErr(m.stopInstance(rbCtx, ch.inst))
				} else if !ch.netOwnedByRestore && ch.netAlloc != nil && m.opts.Network != nil {
					addErr(m.opts.Network.Release(rbCtx, *ch.netAlloc))
				}
				if ch.hasSpawnRec && ch.inst == nil && !ch.restoreStarted {
					if relErr := m.opts.ComputeStore.Release(rbCtx, ch.spawnRec.SandboxInstanceUID); relErr != nil && !errors.Is(relErr, computestore.ErrNotFound) {
						addErr(relErr)
					}
				}
				if ch.wsDiskID != uuid.Nil && ch.wsBranch != "" {
					if brErr := m.opts.Node.DeleteBranch(rbCtx, ch.wsDiskID, ch.wsBranch); brErr != nil && !errors.Is(brErr, disk.ErrNotFound) {
						addErr(brErr)
					}
				}
				if ch.rootfsDiskID != uuid.Nil && ch.rootfsBranch != "" {
					if brErr := m.opts.Node.DeleteBranch(rbCtx, ch.rootfsDiskID, ch.rootfsBranch); brErr != nil && !errors.Is(brErr, disk.ErrNotFound) {
						addErr(brErr)
					}
				}
				if _, delErr := m.opts.ComputeStore.DeleteSandboxRecords(rbCtx, ch.sandboxID); delErr != nil && !errors.Is(delErr, computestore.ErrNotFound) {
					addErr(delErr)
				}
			})
		}
		rbWG.Wait()

		if implicitForkBase {
			if snapErr := m.rollbackImplicitForkBase(rbCtx, fromSnapID, sourceInst, prevSourceSnapID, prevSourceDiffOK); snapErr != nil {
				rbErr = errors.Join(rbErr, snapErr)
			}
		}
		return ForkSandboxResult{}, errors.Join(cause, rbErr)
	}

	maxConc := min(len(targetIDs), defaultForkConcurrency)
	sem := make(chan struct{}, maxConc)

	prepErrs := make([]error, len(targetIDs))
	var prepWG sync.WaitGroup
	for i := range prepared {
		ch := &prepared[i]
		prepWG.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()

			if ctxErr := ctx.Err(); ctxErr != nil {
				prepErrs[i] = ctxErr
				return
			}

			shortSuffix := uuid.NewString()[:8]
			childRootBranch := fmt.Sprintf("fork-%s-%s", ch.sandboxID, shortSuffix)
			childWSBranch := fmt.Sprintf("fork-%s-%s", ch.sandboxID, shortSuffix)

			if _, fErr := m.opts.Node.ForkBranch(ctx, leaf.RootFSDiskID, "", childRootBranch, leaf.RootFSCommitID); fErr != nil {
				prepErrs[i] = fmt.Errorf("fork rootfs branch for %s: %w", ch.sandboxID, fErr)
				return
			}
			ch.rootfsBranch = childRootBranch

			if _, fErr := m.opts.Node.ForkBranch(ctx, leaf.WorkspaceDiskID, "", childWSBranch, leaf.WorkspaceCommitID); fErr != nil {
				prepErrs[i] = fmt.Errorf("fork workspace branch for %s: %w", ch.sandboxID, fErr)
				return
			}
			ch.wsBranch = childWSBranch

			spawnRec, spawnErr := m.opts.ComputeStore.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
				SandboxID:         ch.sandboxID,
				RootFSDiskID:      leaf.RootFSDiskID,
				RootFSBranch:      childRootBranch,
				WorkspaceDiskID:   leaf.WorkspaceDiskID,
				WorkspaceBranch:   childWSBranch,
				OwnsRootFSDisk:    false,
				OwnsWorkspaceDisk: false,
				SourceSnapshotID:  fromSnapID,
				ParentSandboxID:   parentSandboxID,
				NetworkMode:       netMode,
				EgressPolicy:      netPolicy,
			})
			if spawnErr != nil {
				if errors.Is(spawnErr, computestore.ErrSandboxAlreadyActive) || errors.Is(spawnErr, computestore.ErrSandboxHibernated) {
					prepErrs[i] = fmt.Errorf("%w: %w", ErrAlreadyExists, spawnErr)
				} else {
					prepErrs[i] = fmt.Errorf("reserve fork spawn intent for %s: %w", ch.sandboxID, spawnErr)
				}
				return
			}
			ch.spawnRec = spawnRec
			ch.hasSpawnRec = true

			if netMode == NetworkModeEgress {
				alloc, allocErr := m.opts.Network.Allocate(ctx, NetworkAllocateRequest{
					SandboxID:          ch.sandboxID,
					SandboxInstanceUID: spawnRec.SandboxInstanceUID,
					JailerUID:          spawnRec.JailerUID,
					JailerGID:          spawnRec.JailerGID,
					EgressPolicy:       netPolicy,
				})
				if allocErr != nil {
					prepErrs[i] = fmt.Errorf("allocate fork network for %s: %w", ch.sandboxID, allocErr)
					return
				}
				allocCopy := alloc
				ch.netAlloc = &allocCopy
			}
		})
	}
	prepWG.Wait()

	if firstPrepErr := errors.Join(prepErrs...); firstPrepErr != nil {
		return rollbackAll(firstPrepErr)
	}

	if netMode == NetworkModeEgress {
		allocs := make([]NetworkAllocation, 0, len(prepared))
		for i := range prepared {
			if prepared[i].netAlloc != nil {
				allocs = append(allocs, *prepared[i].netAlloc)
			}
		}
		if len(allocs) > 0 {
			if batchErr := m.opts.Network.BatchRegister(ctx, allocs); batchErr != nil {
				return rollbackAll(fmt.Errorf("batch register fork network slots: %w", batchErr))
			}
		}
	}

	restoreErrs := make([]error, len(prepared))
	var restoreWG sync.WaitGroup
	for i := range prepared {
		ch := &prepared[i]
		ch.restoreStarted = true
		ch.netOwnedByRestore = true
		restoreWG.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()

			childInst, runningRec, restoreErr := m.restoreSandboxFromSnapshot(ctx, restoreSandboxParams{
				sandboxID:       ch.sandboxID,
				rec:             ch.spawnRec,
				lineage:         lineage,
				wsReadOnly:      wsReadOnly,
				wsMountPoint:    wsMountPoint,
				networkMode:     netMode,
				egressPolicy:    netPolicy,
				preAllocatedNet: ch.netAlloc,
				onFailStore: func(rbCtx context.Context) error {
					relErr := m.opts.ComputeStore.Release(rbCtx, ch.spawnRec.SandboxInstanceUID)
					if errors.Is(relErr, computestore.ErrNotFound) {
						return nil
					}
					return relErr
				},
			})
			if restoreErr != nil {
				restoreErrs[i] = fmt.Errorf("restore forked sandbox %s: %w", ch.sandboxID, restoreErr)
				return
			}
			ch.inst = childInst
			ch.runningRec = runningRec
		})
	}
	restoreWG.Wait()

	if firstRestoreErr := errors.Join(restoreErrs...); firstRestoreErr != nil {
		return rollbackAll(firstRestoreErr)
	}

	results := make([]Info, len(prepared))
	for i := range prepared {
		results[i] = infoFromRecord(prepared[i].runningRec)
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
