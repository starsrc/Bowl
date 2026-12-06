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
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/uffd"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

type sandboxOpLock struct {
	mu   sync.Mutex
	refs int
}

type wakeCall struct {
	done chan struct{}
	info Info
	err  error
}

type activeSandbox struct {
	sandboxID       string
	instanceUID     uuid.UUID
	vm              vmHandle
	guest           *guestproto.Client
	wsServer        *wschan.Server
	wsListener      net.Listener
	wsServeDone     chan struct{}
	wsSecret        []byte
	wsDiskID        uuid.UUID
	wsBranch        string
	wsReadOnly      bool
	wsMountPoint    string
	rootfsDiskID    uuid.UUID
	rootfsBranch    string
	jailerUID       uint32
	jailerGID       uint32
	vcpus           int
	memSizeMiB      int
	networkMode     NetworkMode
	egressPolicy    *EgressPolicy
	networkAlloc    *NetworkAllocation
	secretNames     []string
	secretEnv       []string
	hitlRules       []HITLRule
	mitmEnabled     bool
	traceEnabled    bool
	blkDev          *blk.Device
	pager           pagerHandle
	pinnedSnapshots []string
	procWaitSem     chan struct{}
	stopWatchCh     chan struct{}
	stopWatchMu     sync.Mutex
	watchStopped    bool

	snapMu            sync.Mutex
	lastSnapshotID    string
	diffBaselineValid bool

	activeOps      atomic.Int64
	lastActiveNano atomic.Int64

	teardownMu   sync.Mutex
	stopping     bool
	tornDown     bool
	teardownDone chan struct{}
}

func (a *activeSandbox) stopWatcher() {
	a.stopWatchMu.Lock()
	if !a.watchStopped {
		a.watchStopped = true
		close(a.stopWatchCh)
	}
	a.stopWatchMu.Unlock()
}

func (a *activeSandbox) touchActivity(now time.Time) {
	if a == nil {
		return
	}
	a.lastActiveNano.Store(now.UTC().UnixNano())
}

func (a *activeSandbox) lastActiveAt() time.Time {
	if a == nil {
		return time.Time{}
	}
	return time.Unix(0, a.lastActiveNano.Load()).UTC()
}

func (a *activeSandbox) beginActiveOp(now time.Time) func() {
	if a == nil {
		return func() {}
	}
	a.activeOps.Add(1)
	a.touchActivity(now)
	var once sync.Once
	return func() {
		once.Do(func() {
			a.activeOps.Add(-1)
		})
	}
}

type Manager struct {
	opts    ManagerOptions
	runtime sandboxRuntime
	logger  *slog.Logger
	now     func() time.Time

	mu        sync.Mutex
	closed    bool
	closedCh  chan struct{}
	active    map[string]*activeSandbox
	watcherWg sync.WaitGroup

	opLocksMu sync.Mutex
	opLocks   map[string]*sandboxOpLock

	leaseMu        sync.Mutex
	snapshotLeases map[string]map[string]struct{}

	wakeMu       sync.Mutex
	wakeInFlight map[string]*wakeCall

	reaperMu     sync.Mutex
	reaperCancel context.CancelFunc
	reaperDone   chan struct{}

	forensicMu       sync.Mutex
	forensicInFlight map[uuid.UUID][]string
	forensicWg       sync.WaitGroup

	hitlMu    sync.Mutex
	approvals map[string]*hitlEntry
}

func NewManager(opts ManagerOptions) (*Manager, error) {
	drv := opts.Driver
	if drv == nil {
		drv = firecracker.NewDriver(firecracker.DriverOptions{
			CgroupRoot: opts.CgroupRoot,
		})
	}
	fcLauncher := firecrackerVMLauncher{driver: drv}
	return newManagerWithRuntime(opts, sandboxRuntime{
		launcher:     fcLauncher,
		restorer:     fcLauncher,
		pagerStarter: defaultUFFDPagerStarter{listenerFactory: opts.UFFDListenerFactory},
		dialer:       hybridVsockGuestDialer{},
		socketChown:  opts.SocketChown,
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
	if rt.restorer == nil {
		if r, ok := rt.launcher.(vmRestorer); ok {
			rt.restorer = r
		}
	}
	if rt.pagerStarter == nil {
		rt.pagerStarter = defaultUFFDPagerStarter{}
	}
	if opts.MaxProcWaitsPerVM < 0 || opts.MaxProcWaitsPerVM >= 32 {
		return nil, fmt.Errorf("%w: max_proc_waits_per_vm must be in [0, 31], got %d", ErrInvalidOptions, opts.MaxProcWaitsPerVM)
	}
	if opts.MaxProcWaitsPerVM == 0 {
		opts.MaxProcWaitsPerVM = DefaultMaxProcWaitsPerVM
	}
	if opts.MaxForkFanout < 0 || opts.MaxForkFanout > MaxForkFanoutCap {
		return nil, fmt.Errorf("%w: max_fork_fanout must be in [0, %d], got %d", ErrInvalidOptions, MaxForkFanoutCap, opts.MaxForkFanout)
	}
	if opts.MaxForkFanout == 0 {
		opts.MaxForkFanout = DefaultMaxForkFanout
	}
	if opts.IdleTimeout < 0 {
		return nil, fmt.Errorf("%w: idle_timeout must be >= 0, got %s", ErrInvalidOptions, opts.IdleTimeout)
	}
	if opts.IdleReaperInterval < 0 {
		return nil, fmt.Errorf("%w: idle_reaper_interval must be >= 0, got %s", ErrInvalidOptions, opts.IdleReaperInterval)
	}
	if opts.IdleReaperInterval == 0 {
		opts.IdleReaperInterval = DefaultIdleReaperInterval
	}
	if opts.MaxDiffChainDepth < 0 {
		return nil, fmt.Errorf("%w: max_diff_chain_depth must be >= 0, got %d", ErrInvalidOptions, opts.MaxDiffChainDepth)
	}
	if opts.MaxDiffChainDepth == 0 {
		opts.MaxDiffChainDepth = DefaultMaxDiffChainDepth
	}
	restoreBackend := strings.TrimSpace(opts.RestoreBackend)
	if restoreBackend == "" {
		restoreBackend = DefaultRestoreBackend
	}
	switch restoreBackend {
	case firecracker.MemBackendUffd, firecracker.MemBackendFile:
	default:
		return nil, fmt.Errorf("%w: unsupported restore_backend %q", ErrInvalidOptions, opts.RestoreBackend)
	}
	opts.RestoreBackend = restoreBackend
	if opts.PerVMREAPMaxBytes == 0 {
		opts.PerVMREAPMaxBytes = DefaultPerVMREAPMaxBytes
	}
	if opts.GlobalBudget == nil {
		opts.GlobalBudget = uffd.NewGlobalBudget(0)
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
	hitlAction := HITLAction(strings.ToLower(strings.TrimSpace(string(opts.HITLDefaultAction))))
	if hitlAction == "" {
		hitlAction = HITLActionDeny
	}
	switch hitlAction {
	case HITLActionDeny, HITLActionWait:
	default:
		return nil, fmt.Errorf("%w: invalid hitl_default_action %q", ErrInvalidOptions, opts.HITLDefaultAction)
	}
	opts.HITLDefaultAction = hitlAction
	if opts.HITLTimeout < 0 {
		return nil, fmt.Errorf("%w: hitl_timeout must be >= 0, got %s", ErrInvalidOptions, opts.HITLTimeout)
	}
	if opts.HITLTimeout == 0 {
		opts.HITLTimeout = DefaultHITLTimeout
	}
	prevVis := PreviewVisibility(strings.ToLower(strings.TrimSpace(string(opts.PreviewDefaultVisibility))))
	if prevVis == "" {
		prevVis = PreviewVisibilityPrivate
	}
	switch prevVis {
	case PreviewVisibilityPrivate, PreviewVisibilityToken:
	default:
		return nil, fmt.Errorf("%w: invalid preview_default_visibility %q", ErrInvalidOptions, opts.PreviewDefaultVisibility)
	}
	opts.PreviewDefaultVisibility = prevVis
	prevScheme := strings.ToLower(strings.TrimSpace(opts.PreviewScheme))
	if prevScheme == "" {
		prevScheme = DefaultPreviewScheme
	}
	switch prevScheme {
	case "http", "https":
	default:
		return nil, fmt.Errorf("%w: invalid preview_scheme %q", ErrInvalidOptions, opts.PreviewScheme)
	}
	opts.PreviewScheme = prevScheme
	opts.PreviewDomain = strings.ToLower(strings.TrimSpace(opts.PreviewDomain))
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Manager{
		opts:             opts,
		runtime:          rt,
		logger:           logger,
		now:              nowFn,
		closedCh:         make(chan struct{}),
		active:           make(map[string]*activeSandbox),
		opLocks:          make(map[string]*sandboxOpLock),
		snapshotLeases:   make(map[string]map[string]struct{}),
		wakeInFlight:     make(map[string]*wakeCall),
		forensicInFlight: make(map[uuid.UUID][]string),
		approvals:        make(map[string]*hitlEntry),
	}, nil
}

func (m *Manager) lockSandboxOp(sandboxID string) func() {
	m.opLocksMu.Lock()
	entry, ok := m.opLocks[sandboxID]
	if !ok {
		entry = &sandboxOpLock{}
		m.opLocks[sandboxID] = entry
	}
	entry.refs++
	m.opLocksMu.Unlock()

	entry.mu.Lock()
	var once sync.Once
	return func() {
		once.Do(func() {
			entry.mu.Unlock()
			m.opLocksMu.Lock()
			entry.refs--
			if entry.refs == 0 && m.opLocks[sandboxID] == entry {
				delete(m.opLocks, sandboxID)
			}
			m.opLocksMu.Unlock()
		})
	}
}

func (m *Manager) lockTwoSandboxOps(a, b string) func() {
	if a == b {
		return m.lockSandboxOp(a)
	}
	first, second := a, b
	if first > second {
		first, second = second, first
	}
	unlockFirst := m.lockSandboxOp(first)
	unlockSecond := m.lockSandboxOp(second)
	return func() {
		unlockSecond()
		unlockFirst()
	}
}

func (m *Manager) pinSnapshots(holderID string, snapshotIDs []string) {
	if holderID == "" || len(snapshotIDs) == 0 {
		return
	}
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	for _, snapID := range snapshotIDs {
		if snapID == "" {
			continue
		}
		holders, ok := m.snapshotLeases[snapID]
		if !ok {
			holders = make(map[string]struct{})
			m.snapshotLeases[snapID] = holders
		}
		holders[holderID] = struct{}{}
	}
}

func (m *Manager) unpinSnapshots(holderID string, snapshotIDs []string) {
	if holderID == "" || len(snapshotIDs) == 0 {
		return
	}
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	for _, snapID := range snapshotIDs {
		holders, ok := m.snapshotLeases[snapID]
		if !ok {
			continue
		}
		delete(holders, holderID)
		if len(holders) == 0 {
			delete(m.snapshotLeases, snapID)
		}
	}
}

func (m *Manager) activeLeaseHolders(snapshotID string) []string {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	holders := m.snapshotLeases[snapshotID]
	if len(holders) == 0 {
		return nil
	}
	out := make([]string, 0, len(holders))
	for h := range holders {
		out = append(out, h)
	}
	slices.Sort(out)
	return out
}

func (m *Manager) releaseInstancePager(inst *activeSandbox) error {
	if inst == nil {
		return nil
	}
	var err error
	if inst.pager != nil {
		err = callWithRecover("close uffd pager "+inst.sandboxID, inst.pager.Close)
	}
	if len(inst.pinnedSnapshots) > 0 {
		m.unpinSnapshots(inst.sandboxID, inst.pinnedSnapshots)
	}
	return err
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
	netMode, netPolicy, netErr := m.validateCreateNetwork(req.NetworkMode, req.EgressPolicy)
	if netErr != nil {
		return Info{}, netErr
	}
	secretNames, secNameErr := normalizeSecretNames(req.SecretNames)
	if secNameErr != nil {
		return Info{}, secNameErr
	}
	hitlRules, hitlErr := normalizeHITLRules(req.HITLRules)
	if hitlErr != nil {
		return Info{}, hitlErr
	}
	boundSecrets, secretEnv, secErr := m.resolveGhostSecrets(ctx, secretNames)
	if secErr != nil {
		return Info{}, secErr
	}
	mitmEnabled := req.MITMEnabled || m.opts.MITMEnabled || len(boundSecrets) > 0
	traceEnabled := req.TraceEnabled || m.opts.TraceEnabled

	unlock := m.lockSandboxOp(sandboxID)
	defer unlock()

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
		vmStopFailed          bool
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
		NetworkMode:       netMode,
		EgressPolicy:      netPolicy,
		SecretNames:       secretNames,
		HITLRules:         hitlRulesToRecords(hitlRules),
		MITMEnabled:       mitmEnabled,
		TraceEnabled:      traceEnabled,
	})
	if err != nil {
		if errors.Is(err, computestore.ErrSandboxAlreadyActive) || errors.Is(err, computestore.ErrSandboxHibernated) {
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

	vmSpec := m.buildVMSpec(req, sandboxID, rec.JailerUID, rec.JailerGID, blkInfo.DevicePath)
	var netAlloc *NetworkAllocation
	spawnUpdate := computestore.SpawnResourcesUpdate{
		UblkDevID:    &ublkDevID,
		NetworkMode:  netMode,
		EgressPolicy: netPolicy,
	}
	if netMode == NetworkModeEgress {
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
			zeroizeBoundSecrets(boundSecrets)
			return failCreate(fmt.Errorf("allocate sandbox network: %w", allocErr))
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
		pushRollback(func(rbCtx context.Context) error {
			if vmStopFailed {
				return nil
			}
			relErr := m.opts.Network.Release(rbCtx, allocCopy)
			if relErr != nil {
				resourceCleanupFailed = true
			}
			return relErr
		})
		vmSpec.NetNSPath = m.opts.Network.NetNSPath()
		vmSpec.NetworkInterface = &firecracker.NetworkInterface{
			IfaceID:     firecracker.DefaultNetworkIfaceID,
			HostDevName: allocCopy.TapName,
			GuestMAC:    allocCopy.GuestMAC,
		}
		spawnUpdate.SlotIPv4 = allocCopy.SlotIPv4
		spawnUpdate.SlotIPv6 = allocCopy.SlotIPv6
		spawnUpdate.TapName = allocCopy.TapName
		spawnUpdate.GuestMAC = allocCopy.GuestMAC
		spawnUpdate.NetworkGeneration = allocCopy.Generation
	}

	layout, err := firecracker.ComputeChrootLayout(vmSpec, m.opts.CgroupRoot)
	if err != nil {
		return failCreate(fmt.Errorf("compute chroot layout: %w", err))
	}
	spawnUpdate.CgroupPath = layout.RelativeCgroupPath
	spawnUpdate.ChrootDir = layout.ChrootDir
	spawnUpdate.VsockUDSPath = layout.HostVsockUDSPath

	rec, err = m.opts.ComputeStore.UpdateSpawnResources(ctx, rec.SandboxInstanceUID, spawnUpdate)
	if err != nil {
		return failCreate(fmt.Errorf("persist pre-exec spawn resources: %w", err))
	}
	if netAlloc != nil {
		if regErr := m.opts.Network.BatchRegister(ctx, []NetworkAllocation{*netAlloc}); regErr != nil {
			zeroizeBoundSecrets(boundSecrets)
			return failCreate(fmt.Errorf("register sandbox network slot: %w", regErr))
		}
	}
	if m.opts.Security != nil && (len(boundSecrets) > 0 || len(hitlRules) > 0 || mitmEnabled) {
		if cfgErr := m.opts.Security.ConfigureSandboxSecurity(ctx, SecurityConfig{
			SandboxID:          sandboxID,
			SandboxInstanceUID: rec.SandboxInstanceUID,
			Secrets:            cloneBoundSecrets(boundSecrets),
			HITLRules:          cloneHITLRules(hitlRules),
			MITMEnabled:        mitmEnabled,
		}); cfgErr != nil {
			zeroizeBoundSecrets(boundSecrets)
			return failCreate(fmt.Errorf("configure sandbox security: %w", cfgErr))
		}
	}
	zeroizeBoundSecrets(boundSecrets)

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
		stopErr := callWithRecover("stop vm "+sandboxID, func() error {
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
		sandboxID:         sandboxID,
		instanceUID:       runningRec.SandboxInstanceUID,
		vm:                vm,
		guest:             guestCli,
		wsServer:          wsServer,
		wsListener:        wsLn,
		wsServeDone:       wsServeDone,
		wsSecret:          wsSecret,
		wsDiskID:          wsDiskID,
		wsBranch:          wsBranch,
		wsReadOnly:        req.WorkspaceReadOnly,
		wsMountPoint:      mountPoint,
		rootfsDiskID:      rootfsDiskID,
		rootfsBranch:      rootfsBranch,
		jailerUID:         runningRec.JailerUID,
		jailerGID:         runningRec.JailerGID,
		vcpus:             vmSpec.VCPUs,
		memSizeMiB:        vmSpec.MemSizeMiB,
		networkMode:       netMode,
		egressPolicy:      netPolicy.Clone(),
		networkAlloc:      netAlloc,
		secretNames:       secretNames,
		secretEnv:         secretEnv,
		hitlRules:         hitlRules,
		mitmEnabled:       mitmEnabled,
		traceEnabled:      traceEnabled,
		blkDev:            blkDev,
		procWaitSem:       make(chan struct{}, m.opts.MaxProcWaitsPerVM),
		stopWatchCh:       make(chan struct{}),
		diffBaselineValid: true,
	}
	inst.touchActivity(m.now())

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
		TrackDirtyPages:   true,
		EnableEntropy:     true,
		GuestCID:          m.opts.GuestCID,
	}
}

func (m *Manager) beginTeardown(ctx context.Context, inst *activeSandbox) (bool, error) {
	for {
		inst.teardownMu.Lock()
		if inst.tornDown {
			inst.teardownMu.Unlock()
			return false, nil
		}
		if !inst.stopping {
			inst.stopping = true
			inst.teardownDone = make(chan struct{})
			inst.teardownMu.Unlock()
			return true, nil
		}
		waitCh := inst.teardownDone
		inst.teardownMu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

func (m *Manager) finishTeardown(inst *activeSandbox, succeeded bool) {
	inst.teardownMu.Lock()
	if succeeded {
		inst.tornDown = true
	}
	inst.stopping = false
	doneCh := inst.teardownDone
	inst.teardownDone = nil
	inst.teardownMu.Unlock()
	if doneCh != nil {
		close(doneCh)
	}
	if succeeded {
		m.mu.Lock()
		if cur, ok := m.active[inst.sandboxID]; ok && cur == inst {
			delete(m.active, inst.sandboxID)
		}
		m.mu.Unlock()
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
	inst.teardownDone = make(chan struct{})
	inst.teardownMu.Unlock()

	reason := "vm exited unexpectedly"
	if exitErr := inst.vm.ExitErr(); exitErr != nil {
		reason = fmt.Sprintf("vm exited unexpectedly: %v", exitErr)
	}

	cleanCtx, cancel := context.WithTimeout(context.Background(), m.opts.RollbackTimeout)
	defer cancel()

	_, _ = m.opts.ComputeStore.MarkStopping(cleanCtx, inst.instanceUID)

	var (
		guestErr  error
		vmStopErr error
		wsErr     error
		blkErr    error
		netErr    error
		markErr   error
	)
	if inst.guest != nil {
		guestErr = callWithRecover("close guest "+inst.sandboxID, inst.guest.Close)
	}
	if inst.vm != nil {
		vmStopErr = callWithRecover("stop vm "+inst.sandboxID, func() error {
			return inst.vm.Stop(cleanCtx)
		})
	}
	wsErr = shutdownWSChan(cleanCtx, inst.wsServer, inst.wsListener, inst.wsServeDone)
	pagerErr := m.releaseInstancePager(inst)
	if vmStopErr == nil {
		if inst.blkDev != nil {
			blkErr = callWithRecover("detach ublk "+inst.sandboxID, func() error {
				return inst.blkDev.Detach(cleanCtx, true)
			})
		}
		netErr = m.releaseInstanceNetwork(cleanCtx, inst)
	}

	if errs := errors.Join(guestErr, vmStopErr, wsErr, pagerErr, blkErr, netErr); errs != nil {
		m.logger.Warn("unexpected vm exit cleanup failed",
			"sandbox_id", inst.sandboxID,
			"instance_uid", inst.instanceUID.String(),
			"error", errs,
		)
	}

	succeeded := false
	if vmStopErr == nil && blkErr == nil && netErr == nil {
		_, mErr := m.opts.ComputeStore.MarkFailed(cleanCtx, inst.instanceUID, reason)
		if mErr != nil && !errors.Is(mErr, computestore.ErrInvalidStateTransition) && !errors.Is(mErr, computestore.ErrNotFound) {
			markErr = mErr
			m.logger.Warn("mark crashed sandbox failed",
				"sandbox_id", inst.sandboxID,
				"instance_uid", inst.instanceUID.String(),
				"error", markErr,
			)
		} else {
			succeeded = true
		}
	}

	m.finishTeardown(inst, succeeded)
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
	info := infoFromRecord(rec)
	if info.NetworkMode == NetworkModeEgress && rec.State.IsActive() && m.opts.Network != nil {
		if stats, sErr := m.opts.Network.GetDenialStats(ctx, rec.SandboxInstanceUID); sErr == nil {
			info.NetworkDenials = stats.Clone()
		} else {
			m.logger.Debug("fetch sandbox network denial stats failed",
				"sandbox_id", rec.SandboxID,
				"instance_uid", rec.SandboxInstanceUID.String(),
				"error", sErr,
			)
		}
	}
	return info, nil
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

	unlock := m.lockSandboxOp(id)
	defer unlock()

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
		if rec.State == computestore.StateHibernated {
			stoppedRec, mErr := m.opts.ComputeStore.MarkStopped(ctx, rec.SandboxInstanceUID)
			if mErr != nil {
				return Info{}, mErr
			}
			return infoFromRecord(stoppedRec), nil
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

	acquired, acqErr := m.beginTeardown(ctx, inst)
	if acqErr != nil || !acquired {
		return acqErr
	}

	cleanCtx := context.WithoutCancel(ctx)
	_, _ = m.opts.ComputeStore.MarkStopping(cleanCtx, inst.instanceUID)

	vmStopped, vmErr := m.stopVMOnly(ctx, inst)
	wsErr := shutdownWSChan(cleanCtx, inst.wsServer, inst.wsListener, inst.wsServeDone)
	pagerErr := m.releaseInstancePager(inst)

	var (
		blkErr  error
		netErr  error
		markErr error
	)
	if vmStopped {
		if inst.blkDev != nil {
			blkErr = callWithRecover("detach ublk "+inst.sandboxID, func() error {
				return inst.blkDev.Detach(cleanCtx, false)
			})
		}
		netErr = m.releaseInstanceNetwork(cleanCtx, inst)
	}
	if vmStopped && blkErr == nil && netErr == nil {
		if _, mErr := m.opts.ComputeStore.MarkStopped(cleanCtx, inst.instanceUID); mErr != nil && !errors.Is(mErr, computestore.ErrInvalidStateTransition) && !errors.Is(mErr, computestore.ErrNotFound) {
			markErr = mErr
		}
	}

	succeeded := vmStopped && blkErr == nil && netErr == nil && markErr == nil
	m.finishTeardown(inst, succeeded)

	return errors.Join(vmErr, wsErr, pagerErr, blkErr, netErr, markErr)
}

func (m *Manager) stopVMOnly(ctx context.Context, inst *activeSandbox) (bool, error) {
	var guestErr error
	if inst.guest != nil {
		guestErr = callWithRecover("shutdown guest "+inst.sandboxID, func() error {
			graceCtx, cancel := context.WithTimeout(ctx, m.opts.ShutdownGracePeriod)
			_, _ = inst.guest.Shutdown(graceCtx, guestproto.ShutdownRequest{
				TimeoutMillis: m.opts.ShutdownGracePeriod.Milliseconds(),
			})
			cancel()
			return inst.guest.Close()
		})
	}
	if inst.vm == nil {
		return true, guestErr
	}

	graceErr := callWithRecover("graceful shutdown vm "+inst.sandboxID, func() error {
		return inst.vm.GracefulShutdown(ctx)
	})
	if graceErr == nil {
		return true, guestErr
	}

	stopErr := callWithRecover("stop vm "+inst.sandboxID, func() error {
		return inst.vm.Stop(context.WithoutCancel(ctx))
	})
	if stopErr == nil {
		return true, errors.Join(guestErr, graceErr)
	}
	return false, errors.Join(guestErr, graceErr, stopErr)
}

func callWithRecover(op string, fn func() error) (retErr error) {
	defer func() {
		if r := recover(); r != nil {
			retErr = fmt.Errorf("panic during %s: %v", op, r)
		}
	}()
	return fn()
}

func (m *Manager) DeleteSandbox(ctx context.Context, req DeleteSandboxRequest) error {
	if ctx == nil {
		ctx = context.Background()
	}
	id := strings.TrimSpace(req.SandboxID)
	if id == "" {
		return fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	unlock := m.lockSandboxOp(id)
	defer unlock()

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
		rec, err = m.opts.ComputeStore.GetBySandboxID(ctx, id)
		if err != nil {
			if errors.Is(err, computestore.ErrNotFound) {
				return ErrNotFound
			}
			return err
		}
	}
	if rec.State.IsActive() {
		return fmt.Errorf("%w: sandbox %s is still %s", ErrInvalidRequest, id, rec.State)
	}

	var errs error
	if rec.WorkspaceDiskID != uuid.Nil {
		shouldDeleteWS := rec.OwnsWorkspaceDisk || req.ForceDeleteDisks
		if shouldDeleteWS {
			refs, refErr := m.opts.ComputeStore.DiskReferences(ctx, rec.WorkspaceDiskID, id)
			switch {
			case refErr != nil:
				errs = errors.Join(errs, fmt.Errorf("check workspace disk references %s: %w", rec.WorkspaceDiskID, refErr))
			case refs.Referenced():
				m.logger.Info("preserving shared workspace disk on sandbox delete",
					"sandbox_id", id,
					"disk_id", rec.WorkspaceDiskID.String(),
					"ref_sandboxes", refs.SandboxIDs,
					"ref_snapshots", refs.SnapshotIDs,
				)
				if !rec.OwnsWorkspaceDisk && rec.ParentSandboxID != "" && rec.WorkspaceBranch != "" && rec.WorkspaceBranch != disk.DefaultBranchName {
					if brErr := m.opts.Node.DeleteBranch(ctx, rec.WorkspaceDiskID, rec.WorkspaceBranch); brErr != nil && !errors.Is(brErr, disk.ErrNotFound) && !errors.Is(brErr, disk.ErrDefaultBranch) {
						errs = errors.Join(errs, fmt.Errorf("delete forked workspace branch %s: %w", rec.WorkspaceBranch, brErr))
					}
				}
			default:
				if delErr := m.opts.Node.DeleteDisk(ctx, rec.WorkspaceDiskID); delErr != nil && !errors.Is(delErr, disk.ErrNotFound) {
					errs = errors.Join(errs, fmt.Errorf("delete workspace disk %s: %w", rec.WorkspaceDiskID, delErr))
				}
			}
		} else if rec.ParentSandboxID != "" && rec.WorkspaceBranch != "" && rec.WorkspaceBranch != disk.DefaultBranchName {
			if brErr := m.opts.Node.DeleteBranch(ctx, rec.WorkspaceDiskID, rec.WorkspaceBranch); brErr != nil && !errors.Is(brErr, disk.ErrNotFound) && !errors.Is(brErr, disk.ErrDefaultBranch) {
				errs = errors.Join(errs, fmt.Errorf("delete forked workspace branch %s: %w", rec.WorkspaceBranch, brErr))
			}
		}
	}
	if rec.RootFSDiskID != uuid.Nil {
		shouldDeleteRoot := rec.OwnsRootFSDisk || req.ForceDeleteDisks
		if shouldDeleteRoot {
			refs, refErr := m.opts.ComputeStore.DiskReferences(ctx, rec.RootFSDiskID, id)
			switch {
			case refErr != nil:
				errs = errors.Join(errs, fmt.Errorf("check rootfs disk references %s: %w", rec.RootFSDiskID, refErr))
			case refs.Referenced():
				m.logger.Info("preserving shared rootfs disk on sandbox delete",
					"sandbox_id", id,
					"disk_id", rec.RootFSDiskID.String(),
					"ref_sandboxes", refs.SandboxIDs,
					"ref_snapshots", refs.SnapshotIDs,
				)
				if !rec.OwnsRootFSDisk && rec.ParentSandboxID != "" && rec.RootFSBranch != "" && rec.RootFSBranch != disk.DefaultBranchName {
					if brErr := m.opts.Node.DeleteBranch(ctx, rec.RootFSDiskID, rec.RootFSBranch); brErr != nil && !errors.Is(brErr, disk.ErrNotFound) && !errors.Is(brErr, disk.ErrDefaultBranch) {
						errs = errors.Join(errs, fmt.Errorf("delete forked rootfs branch %s: %w", rec.RootFSBranch, brErr))
					}
				}
			default:
				if delErr := m.opts.Node.DeleteDisk(ctx, rec.RootFSDiskID); delErr != nil && !errors.Is(delErr, disk.ErrNotFound) {
					errs = errors.Join(errs, fmt.Errorf("delete rootfs disk %s: %w", rec.RootFSDiskID, delErr))
				}
			}
		} else if rec.ParentSandboxID != "" && rec.RootFSBranch != "" && rec.RootFSBranch != disk.DefaultBranchName {
			if brErr := m.opts.Node.DeleteBranch(ctx, rec.RootFSDiskID, rec.RootFSBranch); brErr != nil && !errors.Is(brErr, disk.ErrNotFound) && !errors.Is(brErr, disk.ErrDefaultBranch) {
				errs = errors.Join(errs, fmt.Errorf("delete forked rootfs branch %s: %w", rec.RootFSBranch, brErr))
			}
		}
	}
	if errs != nil {
		return errs
	}
	if _, delPrevErr := m.opts.ComputeStore.DeletePreviewRoutesBySandbox(ctx, id); delPrevErr != nil {
		return delPrevErr
	}
	if _, delRecErr := m.opts.ComputeStore.DeleteSandboxRecords(ctx, id); delRecErr != nil && !errors.Is(delRecErr, computestore.ErrNotFound) {
		return delRecErr
	}
	return nil
}

func (m *Manager) StopAll(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	m.StopIdleReaper()

	m.mu.Lock()
	if !m.closed {
		m.closed = true
		close(m.closedCh)
	}
	instances := make([]*activeSandbox, 0, len(m.active))
	for _, inst := range m.active {
		instances = append(instances, inst)
	}
	m.mu.Unlock()

	m.denyAllPendingApprovals("sandbox manager closed")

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

	toStop := make([]*activeSandbox, 0, len(instances))
	for _, inst := range instances {
		inst.stopWatcher()
		acquired, acqErr := m.beginTeardown(ctx, inst)
		if acqErr != nil {
			recordErr(acqErr)
			continue
		}
		if acquired {
			toStop = append(toStop, inst)
		}
	}

	cleanCtx := context.WithoutCancel(ctx)
	vmStopped := make([]bool, len(toStop))

	var vmWG sync.WaitGroup
	for i, inst := range toStop {
		vmWG.Go(func() {
			_, _ = m.opts.ComputeStore.MarkStopping(cleanCtx, inst.instanceUID)
			stopped, vmErr := m.stopVMOnly(ctx, inst)
			vmStopped[i] = stopped
			recordErr(vmErr)
		})
	}
	vmWG.Wait()

	var wsWG sync.WaitGroup
	for _, inst := range toStop {
		wsWG.Go(func() {
			recordErr(callWithRecover("shutdown wschan "+inst.sandboxID, func() error {
				return shutdownWSChan(cleanCtx, inst.wsServer, inst.wsListener, inst.wsServeDone)
			}))
			recordErr(m.releaseInstancePager(inst))
		})
	}
	wsWG.Wait()

	var blkWG sync.WaitGroup
	for i, inst := range toStop {
		blkWG.Go(func() {
			if !vmStopped[i] {
				m.finishTeardown(inst, false)
				return
			}
			var (
				blkErr  error
				netErr  error
				markErr error
			)
			if inst.blkDev != nil {
				blkErr = callWithRecover("detach ublk "+inst.sandboxID, func() error {
					return inst.blkDev.Detach(cleanCtx, false)
				})
				recordErr(blkErr)
			}
			netErr = m.releaseInstanceNetwork(cleanCtx, inst)
			recordErr(netErr)
			if blkErr == nil && netErr == nil {
				if _, mErr := m.opts.ComputeStore.MarkStopped(cleanCtx, inst.instanceUID); mErr != nil && !errors.Is(mErr, computestore.ErrInvalidStateTransition) && !errors.Is(mErr, computestore.ErrNotFound) {
					markErr = mErr
					recordErr(markErr)
				}
			}
			m.finishTeardown(inst, blkErr == nil && netErr == nil && markErr == nil)
		})
	}
	blkWG.Wait()

	m.watcherWg.Wait()
	m.forensicWg.Wait()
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

func (m *Manager) maybeAutoCheckpoint(ctx context.Context, sandboxID string, req ExecRequest) (string, uuid.UUID, error) {
	if !req.AutoCheckpoint && !m.opts.AutoCheckpoint {
		return "", uuid.Nil, nil
	}
	mode := strings.TrimSpace(req.AutoCheckpointMode)
	switch mode {
	case "", AutoCheckpointModeWorkspace:
		unlock := m.lockSandboxOp(sandboxID)
		defer unlock()
		inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
		if err != nil {
			return "", uuid.Nil, err
		}
		cmtID, err := m.sealWorkspaceOnlineLocked(ctx, inst, "auto-checkpoint")
		if err != nil {
			return "", uuid.Nil, err
		}
		return cmtID.String(), cmtID, nil
	case AutoCheckpointModeFullVM:
		snap, err := m.CheckpointSandbox(ctx, CheckpointRequest{
			SandboxID: sandboxID,
			Kind:      computestore.SnapshotKindCheckpoint,
			Message:   "auto-checkpoint",
		})
		if err != nil {
			return "", uuid.Nil, err
		}
		return snap.SnapshotID, snap.WorkspaceCommitID, nil
	default:
		return "", uuid.Nil, fmt.Errorf("%w: unsupported auto_checkpoint_mode %q", ErrInvalidRequest, req.AutoCheckpointMode)
	}
}

func (m *Manager) ExecStartWithResult(ctx context.Context, sandboxID string, req ExecRequest) (ExecStartResult, error) {
	inst, err := m.ensureRunningForMutatingOp(ctx, sandboxID)
	if err != nil {
		return ExecStartResult{}, err
	}
	snapID, wsCommitID, err := m.maybeAutoCheckpoint(ctx, inst.sandboxID, req)
	if err != nil {
		return ExecStartResult{}, err
	}
	endOp := inst.beginActiveOp(m.now())
	defer endOp()
	m.logger.Debug("sandbox exec start", "sandbox_id", inst.sandboxID, "request", req)
	resp, err := inst.guest.ExecStart(ctx, guestproto.ExecStartRequest{
		Command:    req.Command,
		Env:        mergeSandboxEnv(inst.secretEnv, req.Env),
		WorkDir:    req.WorkDir,
		Stdin:      req.Stdin,
		Background: req.Background,
	})
	inst.touchActivity(m.now())
	if err != nil {
		return ExecStartResult{}, err
	}
	return ExecStartResult{
		ExecStartResponse: resp,
		SnapshotID:        snapID,
		WorkspaceCommitID: wsCommitID,
	}, nil
}

func (m *Manager) ExecStart(ctx context.Context, sandboxID string, req ExecRequest) (guestproto.ExecStartResponse, error) {
	res, err := m.ExecStartWithResult(ctx, sandboxID, req)
	return res.ExecStartResponse, err
}

func (m *Manager) ExecStream(ctx context.Context, sandboxID string, req ExecRequest) (*ExecSession, error) {
	inst, err := m.ensureRunningForMutatingOp(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	req.Background = false
	snapID, wsCommitID, err := m.maybeAutoCheckpoint(ctx, inst.sandboxID, req)
	if err != nil {
		return nil, err
	}
	endOp := inst.beginActiveOp(m.now())
	m.logger.Debug("sandbox exec stream", "sandbox_id", inst.sandboxID, "request", req)
	started, err := inst.guest.ExecStart(ctx, guestproto.ExecStartRequest{
		Command:    req.Command,
		Env:        mergeSandboxEnv(inst.secretEnv, req.Env),
		WorkDir:    req.WorkDir,
		Stdin:      req.Stdin,
		Background: false,
	})
	if err != nil {
		endOp()
		return nil, err
	}
	sess := &ExecSession{
		ProcID:            started.ProcID,
		PID:               started.PID,
		SnapshotID:        snapID,
		WorkspaceCommitID: wsCommitID,
		onClose: func() {
			endOp()
			inst.touchActivity(m.now())
		},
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
	inst, err := m.ensureRunningForMutatingOp(ctx, sandboxID)
	if err != nil {
		return guestproto.ProcWaitResponse{}, err
	}
	if _, _, ckptErr := m.maybeAutoCheckpoint(ctx, inst.sandboxID, req); ckptErr != nil {
		return guestproto.ProcWaitResponse{}, ckptErr
	}
	endOp := inst.beginActiveOp(m.now())
	defer func() {
		endOp()
		inst.touchActivity(m.now())
	}()
	m.logger.Debug("sandbox exec", "sandbox_id", inst.sandboxID, "request", req)
	select {
	case inst.procWaitSem <- struct{}{}:
		defer func() { <-inst.procWaitSem }()
	default:
		return guestproto.ProcWaitResponse{}, ErrProcWaitLimitReached
	}
	resp, err := inst.guest.Exec(ctx, guestproto.ExecStartRequest{
		Command:    req.Command,
		Env:        mergeSandboxEnv(inst.secretEnv, req.Env),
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
	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return guestproto.ProcListResponse{}, err
	}
	return inst.guest.ProcList(ctx)
}

func (m *Manager) ProcKill(ctx context.Context, sandboxID string, req guestproto.ProcKillRequest) error {
	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return err
	}
	inst.touchActivity(m.now())
	return inst.guest.ProcKill(ctx, req)
}

func (m *Manager) ProcStdin(ctx context.Context, sandboxID string, req ProcStdinRequest) error {
	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return err
	}
	inst.touchActivity(m.now())
	m.logger.Debug("sandbox proc stdin", "sandbox_id", inst.sandboxID, "request", req)
	return inst.guest.ProcStdin(ctx, guestproto.ProcStdinRequest{
		ProcID:   req.ProcID,
		Data:     req.Data,
		CloseEOF: req.CloseEOF,
	})
}

func (m *Manager) ProcConnect(ctx context.Context, sandboxID, procID string) (*ProcStreamSession, error) {
	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	inst.touchActivity(m.now())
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
	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return guestproto.ProcWaitResponse{}, err
	}
	endOp := inst.beginActiveOp(m.now())
	defer func() {
		endOp()
		inst.touchActivity(m.now())
	}()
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
	inst, err := m.ensureRunningForMutatingOp(ctx, sandboxID)
	if err != nil {
		return guestproto.PTYSpawnResponse{}, err
	}
	endOp := inst.beginActiveOp(m.now())
	defer func() {
		endOp()
		inst.touchActivity(m.now())
	}()
	m.logger.Debug("sandbox pty spawn", "sandbox_id", inst.sandboxID, "request", req)
	return inst.guest.PTYSpawn(ctx, guestproto.PTYSpawnRequest{
		Command:         req.Command,
		Env:             mergeSandboxEnv(inst.secretEnv, req.Env),
		WorkDir:         req.WorkDir,
		Cols:            req.Cols,
		Rows:            req.Rows,
		ScrollbackBytes: req.ScrollbackBytes,
	})
}

func (m *Manager) PTYAttach(ctx context.Context, sandboxID string, req guestproto.PTYAttachRequest) (*PTYSession, error) {
	inst, err := m.ensureRunningForMutatingOp(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	endOp := inst.beginActiveOp(m.now())
	att, err := inst.guest.PTYAttach(ctx, req)
	if err != nil {
		endOp()
		return nil, err
	}
	sess := newPTYSession(ctx, req.PTYID, att)
	sess.onClose = func() {
		endOp()
		inst.touchActivity(m.now())
	}
	return sess, nil
}

func (m *Manager) PTYDetach(ctx context.Context, sandboxID string, req guestproto.PTYDetachRequest) error {
	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return err
	}
	inst.touchActivity(m.now())
	return inst.guest.PTYDetach(ctx, req)
}

func (m *Manager) PTYResize(ctx context.Context, sandboxID string, req guestproto.PTYResizeRequest) error {
	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return err
	}
	inst.touchActivity(m.now())
	return inst.guest.PTYResize(ctx, req)
}

func (m *Manager) WatchSubscribe(ctx context.Context, sandboxID string, req guestproto.WatchSubscribeRequest) (*WatchSession, error) {
	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	endOp := inst.beginActiveOp(m.now())
	resp, stream, err := inst.guest.WatchSubscribe(ctx, req)
	if err != nil {
		endOp()
		return nil, err
	}
	return &WatchSession{
		WatchID: resp.WatchID,
		Stream:  newStreamReader(ctx, stream),
		onClose: func() {
			endOp()
			inst.touchActivity(m.now())
		},
	}, nil
}

func (m *Manager) WatchUnsubscribe(ctx context.Context, sandboxID, watchID string) error {
	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return err
	}
	inst.touchActivity(m.now())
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
