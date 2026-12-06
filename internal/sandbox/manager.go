package sandbox

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

type activeSandbox struct {
	sandboxID    string
	instanceUID  uuid.UUID
	vm           vmHandle
	guest        *guestproto.Client
	wsServer     *wschan.Server
	wsListener   net.Listener
	wsServeDone  chan struct{}
	blkDev       *blk.Device
	procWaitSem  chan struct{}
	stopWatchCh  chan struct{}
	stopWatchMu  sync.Mutex
	watchStopped bool

	teardownMu sync.Mutex
	stopping   bool
	tornDown   bool
}

func (a *activeSandbox) stopWatcher() {
	a.stopWatchMu.Lock()
	if !a.watchStopped {
		a.watchStopped = true
		close(a.stopWatchCh)
	}
	a.stopWatchMu.Unlock()
}

type Manager struct {
	opts    ManagerOptions
	runtime sandboxRuntime
	logger  *slog.Logger
	now     func() time.Time

	mu        sync.Mutex
	closed    bool
	active    map[string]*activeSandbox
	watcherWg sync.WaitGroup
}

func NewManager(opts ManagerOptions) (*Manager, error) {
	drv := opts.Driver
	if drv == nil {
		drv = firecracker.NewDriver(firecracker.DriverOptions{
			CgroupRoot: opts.CgroupRoot,
		})
	}
	return newManagerWithRuntime(opts, sandboxRuntime{
		launcher: firecrackerVMLauncher{driver: drv},
		dialer:   hybridVsockGuestDialer{},
	})
}

func newManagerWithRuntime(opts ManagerOptions, rt sandboxRuntime) (*Manager, error) {
	if opts.Node == nil {
		return nil, fmt.Errorf("%w: node store is required", ErrInvalidOptions)
	}
	if opts.BlkManager == nil {
		return nil, fmt.Errorf("%w: blk manager is required", ErrInvalidOptions)
	}
	if opts.ComputeStore == nil {
		return nil, fmt.Errorf("%w: compute store is required", ErrInvalidOptions)
	}
	if rt.launcher == nil || rt.dialer == nil {
		return nil, fmt.Errorf("%w: vm launcher and guest dialer are required", ErrInvalidOptions)
	}
	if opts.MaxProcWaitsPerVM < 0 || opts.MaxProcWaitsPerVM >= 32 {
		return nil, fmt.Errorf("%w: max_proc_waits_per_vm must be in [0, 31], got %d", ErrInvalidOptions, opts.MaxProcWaitsPerVM)
	}
	if opts.MaxProcWaitsPerVM == 0 {
		opts.MaxProcWaitsPerVM = DefaultMaxProcWaitsPerVM
	}
	if opts.DefaultVCPUs <= 0 {
		opts.DefaultVCPUs = 2
	}
	if opts.DefaultMemMiB <= 0 {
		opts.DefaultMemMiB = 512
	}
	if opts.GuestCID < 3 {
		opts.GuestCID = DefaultGuestCID
	}
	if strings.TrimSpace(opts.BootArgs) == "" {
		opts.BootArgs = DefaultBootArgs
	}
	if opts.DefaultRootFSBytes == 0 {
		opts.DefaultRootFSBytes = DefaultRootFSBytes
	}
	if opts.DefaultRootFSMaxBytes == 0 {
		opts.DefaultRootFSMaxBytes = DefaultRootFSMaxBytes
	}
	if opts.DefaultWorkspaceMaxBytes == 0 {
		opts.DefaultWorkspaceMaxBytes = DefaultWorkspaceMaxBytes
	}
	if strings.TrimSpace(opts.WorkspaceMountPoint) == "" {
		opts.WorkspaceMountPoint = DefaultWorkspaceMountPoint
	}
	if opts.WorkspaceGrantTTL <= 0 {
		opts.WorkspaceGrantTTL = DefaultWorkspaceGrantTTL
	}
	if opts.GuestReadyTimeout <= 0 {
		opts.GuestReadyTimeout = DefaultGuestReadyTimeout
	}
	if opts.ShutdownGracePeriod <= 0 {
		opts.ShutdownGracePeriod = DefaultShutdownGracePeriod
	}
	if opts.RollbackTimeout <= 0 {
		opts.RollbackTimeout = DefaultRollbackTimeout
	}
	if strings.TrimSpace(opts.ParentCgroup) == "" {
		opts.ParentCgroup = "bowl"
	}
	if strings.TrimSpace(opts.BaseMountMode) == "" {
		opts.BaseMountMode = firecracker.BaseMountModeVirtioPmem
	}
	if strings.TrimSpace(opts.CPUTemplatePolicy) == "" {
		opts.CPUTemplatePolicy = firecracker.CPUTemplateAuto
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Manager{
		opts:    opts,
		runtime: rt,
		logger:  logger,
		now:     nowFn,
		active:  make(map[string]*activeSandbox),
	}, nil
}

func (m *Manager) CreateSandbox(ctx context.Context, req CreateSandboxRequest) (Info, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Info{}, err
	}
	sandboxID := strings.TrimSpace(req.SandboxID)
	if sandboxID == "" {
		return Info{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return Info{}, ErrManagerClosed
	}
	if _, exists := m.active[sandboxID]; exists {
		m.mu.Unlock()
		return Info{}, fmt.Errorf("%w: %s", ErrAlreadyExists, sandboxID)
	}
	m.mu.Unlock()

	var (
		rollbacks             []func(context.Context) error
		resourceCleanupFailed bool
	)
	pushRollback := func(fn func(context.Context) error) {
		rollbacks = append(rollbacks, fn)
	}
	runRollbacks := func() error {
		rbCtx, rbCancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.RollbackTimeout)
		defer rbCancel()
		var errs error
		for _, fn := range slices.Backward(rollbacks) {
			if err := fn(rbCtx); err != nil {
				errs = errors.Join(errs, err)
			}
		}
		return errs
	}
	failCreate := func(cause error) (Info, error) {
		rbErr := runRollbacks()
		if rbErr != nil {
			m.logger.Warn("sandbox create rollback encountered errors",
				"sandbox_id", sandboxID,
				"error", rbErr,
			)
		}
		return Info{}, errors.Join(cause, rbErr)
	}

	rootfsDiskID, rootfsBranch, ownsRootFS, err := m.provisionRootFSDisk(ctx, sandboxID, req)
	if err != nil {
		return failCreate(err)
	}
	if ownsRootFS {
		pushRollback(func(rbCtx context.Context) error {
			if resourceCleanupFailed {
				return nil
			}
			delErr := m.opts.Node.DeleteDisk(rbCtx, rootfsDiskID)
			if errors.Is(delErr, disk.ErrNotFound) {
				return nil
			}
			return delErr
		})
	}

	wsDiskID, wsBranch, ownsWS, err := m.provisionWorkspaceDisk(ctx, sandboxID, req)
	if err != nil {
		return failCreate(err)
	}
	if ownsWS {
		pushRollback(func(rbCtx context.Context) error {
			if resourceCleanupFailed {
				return nil
			}
			delErr := m.opts.Node.DeleteDisk(rbCtx, wsDiskID)
			if errors.Is(delErr, disk.ErrNotFound) {
				return nil
			}
			return delErr
		})
	}

	rec, err := m.opts.ComputeStore.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:         sandboxID,
		RootFSDiskID:      rootfsDiskID,
		RootFSBranch:      rootfsBranch,
		WorkspaceDiskID:   wsDiskID,
		WorkspaceBranch:   wsBranch,
		OwnsRootFSDisk:    ownsRootFS,
		OwnsWorkspaceDisk: ownsWS,
	})
	if err != nil {
		if errors.Is(err, computestore.ErrSandboxAlreadyActive) {
			return failCreate(fmt.Errorf("%w: %w", ErrAlreadyExists, err))
		}
		return failCreate(err)
	}
	pushRollback(func(rbCtx context.Context) error {
		if resourceCleanupFailed {
			return nil
		}
		relErr := m.opts.ComputeStore.Release(rbCtx, rec.SandboxInstanceUID)
		if errors.Is(relErr, computestore.ErrNotFound) {
			return nil
		}
		return relErr
	})

	blkDev, err := m.opts.BlkManager.Attach(ctx, blk.AttachRequest{
		DiskID: rootfsDiskID,
		Branch: rootfsBranch,
	})
	if err != nil {
		return failCreate(fmt.Errorf("attach rootfs ublk: %w", err))
	}
	pushRollback(func(rbCtx context.Context) error {
		detErr := blkDev.Detach(rbCtx, true)
		if detErr != nil {
			resourceCleanupFailed = true
		}
		return detErr
	})

	blkInfo := blkDev.Info()
	ublkDevID := int32(blkInfo.DeviceID)

	vmSpec := m.buildVMSpec(req, sandboxID, rec.JailerUID, rec.JailerGID, blkInfo.DevicePath)
	layout, err := firecracker.ComputeChrootLayout(vmSpec, m.opts.CgroupRoot)
	if err != nil {
		return failCreate(fmt.Errorf("compute chroot layout: %w", err))
	}

	rec, err = m.opts.ComputeStore.UpdateSpawnResources(ctx, rec.SandboxInstanceUID, computestore.SpawnResourcesUpdate{
		CgroupPath:   layout.RelativeCgroupPath,
		ChrootDir:    layout.ChrootDir,
		UblkDevID:    &ublkDevID,
		VsockUDSPath: layout.HostVsockUDSPath,
	})
	if err != nil {
		return failCreate(fmt.Errorf("persist pre-exec spawn resources: %w", err))
	}

	wsSecret, err := randomSecret(32)
	if err != nil {
		return failCreate(fmt.Errorf("generate per-vm wschan secret: %w", err))
	}
	wsAuth := wschan.NewHMACAuthenticatorWithOptions(wsSecret, wschan.HMACAuthenticatorOptions{
		Now:    m.now,
		MaxTTL: m.opts.WorkspaceGrantTTL + time.Minute,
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
		return failCreate(fmt.Errorf("pre-bind per-vm wschan listener: %w", err))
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

	vm, err := m.runtime.launcher.Start(ctx, vmSpec)
	if err != nil {
		return failCreate(fmt.Errorf("start firecracker vm: %w", err))
	}
	pushRollback(func(rbCtx context.Context) error {
		stopErr := vm.Stop(rbCtx)
		if stopErr != nil {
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
		return failCreate(fmt.Errorf("connect guest agent: %w", err))
	}
	pushRollback(func(_ context.Context) error {
		return guestCli.Close()
	})

	vmPID := int32(vm.PID())
	grant := wschan.Grant{
		DiskID:             wsDiskID,
		Branch:             wsBranch,
		ReadOnly:           req.WorkspaceReadOnly,
		SandboxInstanceUID: rec.SandboxInstanceUID,
		PeerUID:            &peerUID,
		PeerPID:            &vmPID,
		ExpiresAt:          m.now().UTC().Add(m.opts.WorkspaceGrantTTL),
	}
	token, err := wschan.IssueToken(wsSecret, grant)
	if err != nil {
		return failCreate(fmt.Errorf("issue workspace grant token: %w", err))
	}
	mountPoint := strings.TrimSpace(req.WorkspaceMountPoint)
	if mountPoint == "" {
		mountPoint = m.opts.WorkspaceMountPoint
	}
	if _, mountErr := guestCli.MountWorkspace(ctx, guestproto.MountWorkspaceRequest{
		Endpoint:   fmt.Sprintf("vsock://host:%d", firecracker.DefaultGuestControlPort),
		Token:      token,
		DiskID:     wsDiskID.String(),
		Branch:     wsBranch,
		MountPoint: mountPoint,
		ReadOnly:   req.WorkspaceReadOnly,
	}); mountErr != nil {
		return failCreate(fmt.Errorf("mount guest workspace: %w", mountErr))
	}

	runningRec, err := m.opts.ComputeStore.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{
		VMPID:        vm.PID(),
		UblkDevID:    &ublkDevID,
		VsockUDSPath: layout.HostVsockUDSPath,
	})
	if err != nil {
		return failCreate(fmt.Errorf("mark sandbox running: %w", err))
	}

	inst := &activeSandbox{
		sandboxID:   sandboxID,
		instanceUID: runningRec.SandboxInstanceUID,
		vm:          vm,
		guest:       guestCli,
		wsServer:    wsServer,
		wsListener:  wsLn,
		wsServeDone: wsServeDone,
		blkDev:      blkDev,
		procWaitSem: make(chan struct{}, m.opts.MaxProcWaitsPerVM),
		stopWatchCh: make(chan struct{}),
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return failCreate(ErrManagerClosed)
	}
	m.active[sandboxID] = inst
	m.watcherWg.Add(1)
	m.mu.Unlock()

	go m.watchVMExit(inst)

	m.logger.Info("sandbox created",
		"sandbox_id", sandboxID,
		"instance_uid", runningRec.SandboxInstanceUID.String(),
		"rootfs_disk_id", rootfsDiskID.String(),
		"owns_rootfs_disk", ownsRootFS,
		"workspace_disk_id", wsDiskID.String(),
		"owns_workspace_disk", ownsWS,
		"jailer_uid", runningRec.JailerUID,
		"ublk_dev_id", ublkDevID,
		"vm_pid", runningRec.VMPID,
	)

	return infoFromRecord(runningRec), nil
}

func (m *Manager) provisionRootFSDisk(ctx context.Context, sandboxID string, req CreateSandboxRequest) (diskID uuid.UUID, branch string, owned bool, err error) {
	branch = strings.TrimSpace(req.RootFSBranch)
	if branch == "" {
		branch = disk.DefaultBranchName
	}
	if req.RootFSDiskID == uuid.Nil {
		virtSize := req.RootFSBytes
		if virtSize == 0 {
			virtSize = m.opts.DefaultRootFSBytes
		}
		maxBytes := req.RootFSMaxBytes
		if maxBytes == 0 {
			maxBytes = m.opts.DefaultRootFSMaxBytes
		}
		info, createErr := m.opts.Node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
			Name:             "sandbox-rootfs-" + sandboxID,
			MaxBytes:         maxBytes,
			Kind:             disk.KindRootFS,
			VirtualSizeBytes: virtSize,
		})
		if createErr != nil {
			return uuid.Nil, "", false, fmt.Errorf("create managed rootfs disk: %w", createErr)
		}
		diskID, err = uuid.Parse(info.DiskID)
		if err != nil {
			return uuid.Nil, "", false, err
		}
		return diskID, branch, true, nil
	}

	info, getErr := m.opts.Node.GetDisk(ctx, req.RootFSDiskID)
	if getErr != nil {
		return uuid.Nil, "", false, fmt.Errorf("lookup rootfs disk %s: %w", req.RootFSDiskID, getErr)
	}
	if info.Kind != disk.KindRootFS {
		return uuid.Nil, "", false, fmt.Errorf("%w: rootfs disk %s has kind %s", disk.ErrDiskKindMismatch, req.RootFSDiskID, info.Kind.String())
	}
	if branchErr := m.verifyBranchExists(ctx, req.RootFSDiskID, branch); branchErr != nil {
		return uuid.Nil, "", false, branchErr
	}
	return req.RootFSDiskID, branch, false, nil
}

func (m *Manager) provisionWorkspaceDisk(ctx context.Context, sandboxID string, req CreateSandboxRequest) (diskID uuid.UUID, branch string, owned bool, err error) {
	branch = strings.TrimSpace(req.WorkspaceBranch)
	if branch == "" {
		branch = disk.DefaultBranchName
	}
	if req.WorkspaceDiskID == uuid.Nil {
		maxBytes := req.WorkspaceMaxBytes
		if maxBytes == 0 {
			maxBytes = m.opts.DefaultWorkspaceMaxBytes
		}
		info, createErr := m.opts.Node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
			Name:     "sandbox-workspace-" + sandboxID,
			MaxBytes: maxBytes,
			Kind:     disk.KindWorkspace,
		})
		if createErr != nil {
			return uuid.Nil, "", false, fmt.Errorf("create managed workspace disk: %w", createErr)
		}
		diskID, err = uuid.Parse(info.DiskID)
		if err != nil {
			return uuid.Nil, "", false, err
		}
		return diskID, branch, true, nil
	}

	info, getErr := m.opts.Node.GetDisk(ctx, req.WorkspaceDiskID)
	if getErr != nil {
		return uuid.Nil, "", false, fmt.Errorf("lookup workspace disk %s: %w", req.WorkspaceDiskID, getErr)
	}
	if info.Kind != disk.KindWorkspace {
		return uuid.Nil, "", false, fmt.Errorf("%w: workspace disk %s has kind %s", disk.ErrDiskKindMismatch, req.WorkspaceDiskID, info.Kind.String())
	}
	if branchErr := m.verifyBranchExists(ctx, req.WorkspaceDiskID, branch); branchErr != nil {
		return uuid.Nil, "", false, branchErr
	}
	return req.WorkspaceDiskID, branch, false, nil
}

func (m *Manager) verifyBranchExists(ctx context.Context, diskID uuid.UUID, branch string) error {
	branches, err := m.opts.Node.ListBranches(ctx, diskID)
	if err != nil {
		return fmt.Errorf("list branches for disk %s: %w", diskID, err)
	}
	for _, b := range branches {
		if b.Name == branch {
			return nil
		}
	}
	return fmt.Errorf("%w: branch %q on disk %s", disk.ErrNotFound, branch, diskID)
}

func (m *Manager) buildVMSpec(req CreateSandboxRequest, sandboxID string, uid, gid uint32, rootfsDevPath string) firecracker.VMSpec {
	vcpus := req.VCPUs
	if vcpus <= 0 {
		vcpus = m.opts.DefaultVCPUs
	}
	memMiB := req.MemSizeMiB
	if memMiB <= 0 {
		memMiB = m.opts.DefaultMemMiB
	}
	return firecracker.VMSpec{
		VMID:              sandboxID,
		FirecrackerBin:    m.opts.FirecrackerBin,
		JailerBin:         m.opts.JailerBin,
		UID:               uid,
		GID:               gid,
		ChrootBaseDir:     m.opts.ChrootBaseDir,
		ParentCgroup:      m.opts.ParentCgroup,
		KernelPath:        m.opts.KernelPath,
		InitrdPath:        m.opts.InitrdPath,
		BootArgs:          m.opts.BootArgs,
		BaseEROFSPath:     m.opts.BaseEROFSPath,
		BaseMountMode:     m.opts.BaseMountMode,
		RootFSDevicePath:  rootfsDevPath,
		CPUTemplatePolicy: m.opts.CPUTemplatePolicy,
		VCPUs:             vcpus,
		MemSizeMiB:        memMiB,
		GuestCID:          m.opts.GuestCID,
	}
}

func (m *Manager) watchVMExit(inst *activeSandbox) {
	defer m.watcherWg.Done()

	select {
	case <-inst.stopWatchCh:
		return
	case <-inst.vm.Done():
	}

	inst.teardownMu.Lock()
	if inst.stopping || inst.tornDown {
		inst.teardownMu.Unlock()
		return
	}
	inst.stopping = true
	inst.teardownMu.Unlock()

	reason := "vm exited unexpectedly"
	if exitErr := inst.vm.ExitErr(); exitErr != nil {
		reason = fmt.Sprintf("vm exited unexpectedly: %v", exitErr)
	}

	cleanCtx, cancel := context.WithTimeout(context.Background(), m.opts.RollbackTimeout)
	defer cancel()

	var errs error
	if inst.guest != nil {
		errs = errors.Join(errs, inst.guest.Close())
	}
	if inst.vm != nil {
		errs = errors.Join(errs, inst.vm.Stop(cleanCtx))
	}
	errs = errors.Join(errs, shutdownWSChan(cleanCtx, inst.wsServer, inst.wsListener, inst.wsServeDone))
	if inst.blkDev != nil {
		errs = errors.Join(errs, inst.blkDev.Detach(cleanCtx, true))
	}

	if errs != nil {
		m.logger.Warn("unexpected vm exit cleanup failed",
			"sandbox_id", inst.sandboxID,
			"instance_uid", inst.instanceUID.String(),
			"error", errs,
		)
	}

	if _, markErr := m.opts.ComputeStore.MarkFailed(cleanCtx, inst.instanceUID, reason); markErr != nil && !errors.Is(markErr, computestore.ErrInvalidStateTransition) && !errors.Is(markErr, computestore.ErrNotFound) {
		m.logger.Warn("mark crashed sandbox failed",
			"sandbox_id", inst.sandboxID,
			"instance_uid", inst.instanceUID.String(),
			"error", markErr,
		)
	}

	inst.teardownMu.Lock()
	inst.tornDown = true
	inst.teardownMu.Unlock()

	m.mu.Lock()
	if cur, ok := m.active[inst.sandboxID]; ok && cur == inst {
		delete(m.active, inst.sandboxID)
	}
	m.mu.Unlock()
}

func (m *Manager) GetSandbox(ctx context.Context, sandboxID string) (Info, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rec, err := m.opts.ComputeStore.GetBySandboxID(ctx, strings.TrimSpace(sandboxID))
	if err != nil {
		if errors.Is(err, computestore.ErrNotFound) {
			return Info{}, ErrNotFound
		}
		return Info{}, err
	}
	return infoFromRecord(rec), nil
}

func (m *Manager) ListSandboxes(ctx context.Context) ([]Info, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	recs, err := m.opts.ComputeStore.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Info, 0, len(recs))
	for i := range recs {
		out = append(out, infoFromRecord(recs[i]))
	}
	return out, nil
}

func (m *Manager) StopSandbox(ctx context.Context, sandboxID string) (Info, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	id := strings.TrimSpace(sandboxID)
	if id == "" {
		return Info{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	m.mu.Lock()
	inst := m.active[id]
	m.mu.Unlock()

	if inst == nil {
		rec, err := m.opts.ComputeStore.GetBySandboxID(ctx, id)
		if err != nil {
			if errors.Is(err, computestore.ErrNotFound) {
				return Info{}, ErrNotFound
			}
			return Info{}, err
		}
		return infoFromRecord(rec), nil
	}

	if err := m.stopInstance(ctx, inst); err != nil {
		return Info{}, err
	}
	return m.GetSandbox(context.WithoutCancel(ctx), id)
}

func (m *Manager) stopInstance(ctx context.Context, inst *activeSandbox) error {
	inst.stopWatcher()

	inst.teardownMu.Lock()
	if inst.tornDown {
		inst.teardownMu.Unlock()
		return nil
	}
	inst.stopping = true
	inst.teardownMu.Unlock()

	cleanCtx := context.WithoutCancel(ctx)
	_, _ = m.opts.ComputeStore.MarkStopping(cleanCtx, inst.instanceUID)

	var errs error
	errs = errors.Join(errs, m.stopVMOnly(ctx, inst))
	errs = errors.Join(errs, shutdownWSChan(cleanCtx, inst.wsServer, inst.wsListener, inst.wsServeDone))
	if inst.blkDev != nil {
		errs = errors.Join(errs, inst.blkDev.Detach(cleanCtx, false))
	}
	if _, markErr := m.opts.ComputeStore.MarkStopped(cleanCtx, inst.instanceUID); markErr != nil && !errors.Is(markErr, computestore.ErrInvalidStateTransition) && !errors.Is(markErr, computestore.ErrNotFound) {
		errs = errors.Join(errs, markErr)
	}

	inst.teardownMu.Lock()
	inst.tornDown = true
	inst.teardownMu.Unlock()

	m.mu.Lock()
	if cur, ok := m.active[inst.sandboxID]; ok && cur == inst {
		delete(m.active, inst.sandboxID)
	}
	m.mu.Unlock()

	return errs
}

func (m *Manager) stopVMOnly(ctx context.Context, inst *activeSandbox) (retErr error) {
	defer func() {
		if r := recover(); r != nil {
			retErr = errors.Join(retErr, fmt.Errorf("panic stopping vm %s: %v", inst.sandboxID, r))
		}
	}()

	var errs error
	if inst.guest != nil {
		graceCtx, cancel := context.WithTimeout(ctx, m.opts.ShutdownGracePeriod)
		_, _ = inst.guest.Shutdown(graceCtx, guestproto.ShutdownRequest{
			TimeoutMillis: m.opts.ShutdownGracePeriod.Milliseconds(),
		})
		cancel()
		errs = errors.Join(errs, inst.guest.Close())
	}
	if inst.vm != nil {
		if err := inst.vm.GracefulShutdown(ctx); err != nil {
			errs = errors.Join(errs, inst.vm.Stop(context.WithoutCancel(ctx)))
		}
	}
	return errs
}

func (m *Manager) DeleteSandbox(ctx context.Context, req DeleteSandboxRequest) error {
	if ctx == nil {
		ctx = context.Background()
	}
	id := strings.TrimSpace(req.SandboxID)
	if id == "" {
		return fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	rec, err := m.opts.ComputeStore.GetBySandboxID(ctx, id)
	if err != nil {
		if errors.Is(err, computestore.ErrNotFound) {
			return ErrNotFound
		}
		return err
	}

	m.mu.Lock()
	inst := m.active[id]
	m.mu.Unlock()
	if inst != nil {
		if stopErr := m.stopInstance(ctx, inst); stopErr != nil {
			return stopErr
		}
	}

	var errs error
	if rec.WorkspaceDiskID != uuid.Nil && (rec.OwnsWorkspaceDisk || req.ForceDeleteDisks) {
		if delErr := m.opts.Node.DeleteDisk(ctx, rec.WorkspaceDiskID); delErr != nil && !errors.Is(delErr, disk.ErrNotFound) {
			errs = errors.Join(errs, fmt.Errorf("delete workspace disk %s: %w", rec.WorkspaceDiskID, delErr))
		}
	}
	if rec.RootFSDiskID != uuid.Nil && (rec.OwnsRootFSDisk || req.ForceDeleteDisks) {
		if delErr := m.opts.Node.DeleteDisk(ctx, rec.RootFSDiskID); delErr != nil && !errors.Is(delErr, disk.ErrNotFound) {
			errs = errors.Join(errs, fmt.Errorf("delete rootfs disk %s: %w", rec.RootFSDiskID, delErr))
		}
	}
	if errs != nil {
		return errs
	}
	if relErr := m.opts.ComputeStore.Release(ctx, rec.SandboxInstanceUID); relErr != nil && !errors.Is(relErr, computestore.ErrNotFound) {
		return relErr
	}
	return nil
}

func (m *Manager) StopAll(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	m.closed = true
	instances := make([]*activeSandbox, 0, len(m.active))
	for _, inst := range m.active {
		instances = append(instances, inst)
	}
	m.mu.Unlock()

	toStop := make([]*activeSandbox, 0, len(instances))
	for _, inst := range instances {
		inst.stopWatcher()
		inst.teardownMu.Lock()
		if !inst.tornDown && !inst.stopping {
			inst.stopping = true
			toStop = append(toStop, inst)
		}
		inst.teardownMu.Unlock()
	}

	cleanCtx := context.WithoutCancel(ctx)
	var (
		errMu sync.Mutex
		errs  error
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		errs = errors.Join(errs, err)
		errMu.Unlock()
	}

	var vmWG sync.WaitGroup
	for _, inst := range toStop {
		vmWG.Go(func() {
			_, _ = m.opts.ComputeStore.MarkStopping(cleanCtx, inst.instanceUID)
			recordErr(m.stopVMOnly(ctx, inst))
		})
	}
	vmWG.Wait()

	var wsWG sync.WaitGroup
	for _, inst := range toStop {
		wsWG.Go(func() {
			defer func() {
				if r := recover(); r != nil {
					recordErr(fmt.Errorf("panic shutting down wschan for %s: %v", inst.sandboxID, r))
				}
			}()
			recordErr(shutdownWSChan(cleanCtx, inst.wsServer, inst.wsListener, inst.wsServeDone))
		})
	}
	wsWG.Wait()

	var blkWG sync.WaitGroup
	for _, inst := range toStop {
		blkWG.Go(func() {
			defer func() {
				if r := recover(); r != nil {
					recordErr(fmt.Errorf("panic detaching ublk for %s: %v", inst.sandboxID, r))
				}
			}()
			if inst.blkDev != nil {
				recordErr(inst.blkDev.Detach(cleanCtx, false))
			}
			if _, markErr := m.opts.ComputeStore.MarkStopped(cleanCtx, inst.instanceUID); markErr != nil && !errors.Is(markErr, computestore.ErrInvalidStateTransition) && !errors.Is(markErr, computestore.ErrNotFound) {
				recordErr(markErr)
			}
			inst.teardownMu.Lock()
			inst.tornDown = true
			inst.teardownMu.Unlock()
			m.mu.Lock()
			if cur, ok := m.active[inst.sandboxID]; ok && cur == inst {
				delete(m.active, inst.sandboxID)
			}
			m.mu.Unlock()
		})
	}
	blkWG.Wait()

	m.watcherWg.Wait()
	return errs
}

func (m *Manager) runningInstance(sandboxID string) (*activeSandbox, error) {
	id := strings.TrimSpace(sandboxID)
	if id == "" {
		return nil, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}
	m.mu.Lock()
	inst := m.active[id]
	m.mu.Unlock()
	if inst == nil {
		return nil, fmt.Errorf("%w: %s", ErrNotRunning, id)
	}
	return inst, nil
}

func (m *Manager) Ping(ctx context.Context, sandboxID string) (guestproto.PingResponse, error) {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return guestproto.PingResponse{}, err
	}
	return inst.guest.Ping(ctx)
}

func (m *Manager) ExecStart(ctx context.Context, sandboxID string, req ExecRequest) (guestproto.ExecStartResponse, error) {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return guestproto.ExecStartResponse{}, err
	}
	m.logger.Debug("sandbox exec start", "sandbox_id", inst.sandboxID, "request", req)
	return inst.guest.ExecStart(ctx, guestproto.ExecStartRequest{
		Command:    req.Command,
		Env:        req.Env,
		WorkDir:    req.WorkDir,
		Stdin:      req.Stdin,
		Background: req.Background,
	})
}

func (m *Manager) ExecStream(ctx context.Context, sandboxID string, req ExecRequest) (*ExecSession, error) {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return nil, err
	}
	req.Background = false
	m.logger.Debug("sandbox exec stream", "sandbox_id", inst.sandboxID, "request", req)
	started, err := inst.guest.ExecStart(ctx, guestproto.ExecStartRequest{
		Command:    req.Command,
		Env:        req.Env,
		WorkDir:    req.WorkDir,
		Stdin:      req.Stdin,
		Background: false,
	})
	if err != nil {
		return nil, err
	}
	sess := &ExecSession{
		ProcID: started.ProcID,
		PID:    started.PID,
	}
	if started.StdoutStreamID != 0 {
		sess.Stdout = newStreamReader(ctx, inst.guest.OpenDataStream(started.StdoutStreamID))
	}
	if started.StderrStreamID != 0 {
		sess.Stderr = newStreamReader(ctx, inst.guest.OpenDataStream(started.StderrStreamID))
	}
	return sess, nil
}

func (m *Manager) Exec(ctx context.Context, sandboxID string, req ExecRequest, stdout, stderr io.Writer) (guestproto.ProcWaitResponse, error) {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return guestproto.ProcWaitResponse{}, err
	}
	m.logger.Debug("sandbox exec", "sandbox_id", inst.sandboxID, "request", req)
	select {
	case inst.procWaitSem <- struct{}{}:
		defer func() { <-inst.procWaitSem }()
	default:
		return guestproto.ProcWaitResponse{}, ErrProcWaitLimitReached
	}
	resp, err := inst.guest.Exec(ctx, guestproto.ExecStartRequest{
		Command:    req.Command,
		Env:        req.Env,
		WorkDir:    req.WorkDir,
		Stdin:      req.Stdin,
		Background: false,
	}, stdout, stderr)
	if errors.Is(err, guestproto.ErrProcWaitLimitReached) {
		return resp, fmt.Errorf("%w: %w", ErrProcWaitLimitReached, err)
	}
	return resp, err
}

func (m *Manager) ProcList(ctx context.Context, sandboxID string) (guestproto.ProcListResponse, error) {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return guestproto.ProcListResponse{}, err
	}
	return inst.guest.ProcList(ctx)
}

func (m *Manager) ProcKill(ctx context.Context, sandboxID string, req guestproto.ProcKillRequest) error {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return err
	}
	return inst.guest.ProcKill(ctx, req)
}

func (m *Manager) ProcStdin(ctx context.Context, sandboxID string, req ProcStdinRequest) error {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return err
	}
	m.logger.Debug("sandbox proc stdin", "sandbox_id", inst.sandboxID, "request", req)
	return inst.guest.ProcStdin(ctx, guestproto.ProcStdinRequest{
		ProcID:   req.ProcID,
		Data:     req.Data,
		CloseEOF: req.CloseEOF,
	})
}

func (m *Manager) ProcConnect(ctx context.Context, sandboxID, procID string) (*ProcStreamSession, error) {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return nil, err
	}
	resp, outStream, errStream, err := inst.guest.ProcConnect(ctx, guestproto.ProcConnectRequest{ProcID: procID})
	if err != nil {
		return nil, err
	}
	return &ProcStreamSession{
		ProcID: resp.ProcID,
		Stdout: newStreamReader(ctx, outStream),
		Stderr: newStreamReader(ctx, errStream),
	}, nil
}

func (m *Manager) ProcWait(ctx context.Context, sandboxID, procID string) (guestproto.ProcWaitResponse, error) {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return guestproto.ProcWaitResponse{}, err
	}
	select {
	case inst.procWaitSem <- struct{}{}:
		defer func() { <-inst.procWaitSem }()
	default:
		return guestproto.ProcWaitResponse{}, ErrProcWaitLimitReached
	}
	resp, err := inst.guest.ProcWait(ctx, guestproto.ProcWaitRequest{ProcID: procID})
	if errors.Is(err, guestproto.ErrProcWaitLimitReached) {
		return resp, fmt.Errorf("%w: %w", ErrProcWaitLimitReached, err)
	}
	return resp, err
}

func (m *Manager) PTYSpawn(ctx context.Context, sandboxID string, req PTYSpawnRequest) (guestproto.PTYSpawnResponse, error) {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return guestproto.PTYSpawnResponse{}, err
	}
	m.logger.Debug("sandbox pty spawn", "sandbox_id", inst.sandboxID, "request", req)
	return inst.guest.PTYSpawn(ctx, guestproto.PTYSpawnRequest{
		Command:         req.Command,
		Env:             req.Env,
		WorkDir:         req.WorkDir,
		Cols:            req.Cols,
		Rows:            req.Rows,
		ScrollbackBytes: req.ScrollbackBytes,
	})
}

func (m *Manager) PTYAttach(ctx context.Context, sandboxID string, req guestproto.PTYAttachRequest) (*PTYSession, error) {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return nil, err
	}
	att, err := inst.guest.PTYAttach(ctx, req)
	if err != nil {
		return nil, err
	}
	return newPTYSession(ctx, req.PTYID, att), nil
}

func (m *Manager) PTYDetach(ctx context.Context, sandboxID string, req guestproto.PTYDetachRequest) error {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return err
	}
	return inst.guest.PTYDetach(ctx, req)
}

func (m *Manager) PTYResize(ctx context.Context, sandboxID string, req guestproto.PTYResizeRequest) error {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return err
	}
	return inst.guest.PTYResize(ctx, req)
}

func (m *Manager) WatchSubscribe(ctx context.Context, sandboxID string, req guestproto.WatchSubscribeRequest) (*WatchSession, error) {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return nil, err
	}
	resp, stream, err := inst.guest.WatchSubscribe(ctx, req)
	if err != nil {
		return nil, err
	}
	return &WatchSession{
		WatchID: resp.WatchID,
		Stream:  newStreamReader(ctx, stream),
	}, nil
}

func (m *Manager) WatchUnsubscribe(ctx context.Context, sandboxID, watchID string) error {
	inst, err := m.runningInstance(sandboxID)
	if err != nil {
		return err
	}
	return inst.guest.WatchUnsubscribe(ctx, guestproto.WatchUnsubscribeRequest{WatchID: watchID})
}

func shutdownWSChan(ctx context.Context, srv *wschan.Server, ln net.Listener, serveDone <-chan struct{}) error {
	var errs error
	if srv != nil {
		errs = errors.Join(errs, srv.Shutdown(ctx))
	}
	if ln != nil {
		if closeErr := ln.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			errs = errors.Join(errs, closeErr)
		}
	}
	if serveDone != nil {
		select {
		case <-serveDone:
		case <-ctx.Done():
			errs = errors.Join(errs, ctx.Err())
		}
	}
	return errs
}

func randomSecret(n int) ([]byte, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	return buf, nil
}
