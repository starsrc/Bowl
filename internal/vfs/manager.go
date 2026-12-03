package vfs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/disk"
)

const minLeaseRenewInterval = 25 * time.Millisecond

type fuseServer interface {
	Serve()
	WaitMount() error
	Unmount() error
}

type serverFactory func(fs fuse.RawFileSystem, mountPoint string, opts *fuse.MountOptions) (fuseServer, error)

func defaultServerFactory(fs fuse.RawFileSystem, mountPoint string, opts *fuse.MountOptions) (fuseServer, error) {
	return fuse.NewServer(fs, mountPoint, opts)
}

type MountRequest struct {
	DiskID             uuid.UUID
	Branch             string
	MountPoint         string
	ReadOnly           bool
	Force              bool
	DirectIO           bool
	AllowOther         bool
	EnableStatsFile    bool
	Debug              bool
	DisableWriteback   bool
	NoSUIDNoDev        bool
	EntryTimeout       time.Duration
	AttrTimeout        time.Duration
	LeaseRenewInterval time.Duration
}

type MountInfo struct {
	MountID    uuid.UUID
	DiskID     uuid.UUID
	Branch     string
	MountPoint string
	ReadOnly   bool
	DirectIO   bool
	Epoch      uint64
	MountedAt  time.Time
	Fenced     bool
}

type Mount struct {
	manager    *Manager
	lease      LeaseClient
	backend    Backend
	logger     *slog.Logger
	fs         *RawFS
	server     fuseServer
	mountID    uuid.UUID
	diskID     uuid.UUID
	branch     string
	mountPoint string
	readOnly   bool
	directIO   bool
	epoch      uint64
	mountedAt  time.Time

	serveDone   chan struct{}
	renewCancel context.CancelFunc
	renewDone   chan struct{}

	unmounting atomic.Bool
	unmountMu  sync.Mutex
	unmounted  bool
}

func (m *Mount) Info() MountInfo {
	return MountInfo{
		MountID:    m.mountID,
		DiskID:     m.diskID,
		Branch:     m.branch,
		MountPoint: m.mountPoint,
		ReadOnly:   m.readOnly,
		DirectIO:   m.directIO,
		Epoch:      m.epoch,
		MountedAt:  m.mountedAt,
		Fenced:     m.fs.IsFenced(),
	}
}

func (m *Mount) FS() *RawFS {
	return m.fs
}

func (m *Mount) IsFenced() bool {
	return m.fs.IsFenced()
}

func (m *Mount) Wait() <-chan struct{} {
	return m.serveDone
}

func (m *Mount) runLeaseLoop(ctx context.Context, interval time.Duration) {
	defer close(m.renewDone)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-m.serveDone:
			if !m.unmounting.Load() {
				m.fs.Fence(ErrUnmounted)
			}
			return
		case <-ticker.C:
			_, err := m.lease.RenewMount(ctx, m.diskID, m.branch, m.mountID, m.readOnly, m.epoch)
			if err == nil {
				continue
			}
			if errors.Is(err, disk.ErrStaleEpoch) || errors.Is(err, disk.ErrNotFound) || errors.Is(err, disk.ErrClosed) {
				m.fs.Fence(err)
				return
			}
			if ctx.Err() != nil {
				return
			}
			if m.logger != nil {
				m.logger.Warn("vfs lease renewal failed",
					"disk_id", m.diskID.String(),
					"branch", m.branch,
					"mount_id", m.mountID.String(),
					"error", err,
				)
			}
		}
	}
}

func (m *Mount) Unmount(ctx context.Context) error {
	return m.UnmountWithForce(ctx, false)
}

func (m *Mount) UnmountWithForce(ctx context.Context, force bool) error {
	if ctx == nil {
		ctx = context.Background()
	}

	m.unmountMu.Lock()
	defer m.unmountMu.Unlock()

	if m.unmounted {
		return nil
	}

	m.unmounting.Store(true)
	lazyDetached := false
	unmountErr := m.server.Unmount()
	if unmountErr != nil && force {
		detachFn := lazyDetachMount
		if m.manager != nil && m.manager.detachMount != nil {
			detachFn = m.manager.detachMount
		}
		if detachErr := detachFn(m.mountPoint); detachErr == nil {
			unmountErr = nil
			lazyDetached = true
		}
	}
	select {
	case <-m.serveDone:
		unmountErr = nil
	default:
	}
	if unmountErr != nil {
		m.unmounting.Store(false)
		return unmountErr
	}

	if !lazyDetached {
		select {
		case <-m.serveDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	var syncErr error
	if !m.readOnly && m.backend != nil && !m.fs.IsFenced() {
		syncCtx := context.WithoutCancel(ctx)
		if m.epoch != 0 {
			syncCtx = disk.WithWriterEpoch(syncCtx, m.epoch)
		}
		syncErr = m.backend.Sync(syncCtx)
		if errors.Is(syncErr, disk.ErrClosed) || errors.Is(syncErr, disk.ErrStaleEpoch) {
			syncErr = nil
		}
	}
	if lazyDetached {
		m.fs.Fence(ErrUnmounted)
	}

	m.renewCancel()
	<-m.renewDone

	releaseCtx := context.WithoutCancel(ctx)
	releaseErr := m.lease.UnmountBranch(releaseCtx, m.diskID, m.mountID)
	if errors.Is(releaseErr, disk.ErrNotFound) || errors.Is(releaseErr, disk.ErrClosed) {
		releaseErr = nil
	}

	m.unmounted = true
	if m.manager != nil {
		m.manager.unregister(m)
	}
	return errors.Join(syncErr, releaseErr)
}

type Manager struct {
	lease          LeaseClient
	backendFactory BackendFactory
	logger         *slog.Logger
	factory        serverFactory
	detachMount    func(string) error

	mu      sync.Mutex
	byPoint map[string]*Mount
	byID    map[uuid.UUID]*Mount
	pending map[string]struct{}
}

func NewManager(node *disk.NodeStore, logger *slog.Logger) *Manager {
	var lease LeaseClient
	var backendFactory BackendFactory
	if node != nil {
		lease = node
		backendFactory = func(diskID uuid.UUID, branch string) Backend {
			return NewNodeBackend(node, diskID, branch)
		}
	}
	return NewManagerWithClient(lease, backendFactory, logger)
}

func NewManagerWithClient(lease LeaseClient, backendFactory BackendFactory, logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	return &Manager{
		lease:          lease,
		backendFactory: backendFactory,
		logger:         logger,
		factory:        defaultServerFactory,
		detachMount:    lazyDetachMount,
		byPoint:        make(map[string]*Mount),
		byID:           make(map[uuid.UUID]*Mount),
		pending:        make(map[string]struct{}),
	}
}

func (m *Manager) reserveMountPoint(point string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.byPoint[point]; exists {
		return ErrAlreadyMounted
	}
	if _, inFlight := m.pending[point]; inFlight {
		return ErrAlreadyMounted
	}
	m.pending[point] = struct{}{}
	return nil
}

func (m *Manager) releaseReservation(point string) {
	m.mu.Lock()
	delete(m.pending, point)
	m.mu.Unlock()
}

func (m *Manager) register(mnt *Mount) {
	m.mu.Lock()
	delete(m.pending, mnt.mountPoint)
	m.byPoint[mnt.mountPoint] = mnt
	m.byID[mnt.mountID] = mnt
	m.mu.Unlock()
}

func (m *Manager) unregister(mnt *Mount) {
	m.mu.Lock()
	if cur, ok := m.byPoint[mnt.mountPoint]; ok && cur == mnt {
		delete(m.byPoint, mnt.mountPoint)
	}
	if cur, ok := m.byID[mnt.mountID]; ok && cur == mnt {
		delete(m.byID, mnt.mountID)
	}
	m.mu.Unlock()
}

func (m *Manager) Mount(ctx context.Context, req MountRequest) (*Mount, error) {
	if m == nil || m.lease == nil || m.backendFactory == nil {
		return nil, disk.ErrInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if req.DiskID == uuid.Nil || req.MountPoint == "" {
		return nil, disk.ErrInvalid
	}
	branch := req.Branch
	if branch == "" {
		branch = disk.DefaultBranchName
	}
	mountPoint := filepath.Clean(req.MountPoint)
	if err := m.reserveMountPoint(mountPoint); err != nil {
		return nil, err
	}

	cleanupPending := true
	defer func() {
		if cleanupPending {
			m.releaseReservation(mountPoint)
		}
	}()

	if diskGetter, ok := m.lease.(interface {
		GetDisk(context.Context, uuid.UUID) (disk.DiskInfo, error)
	}); ok {
		info, getErr := diskGetter.GetDisk(ctx, req.DiskID)
		if getErr != nil {
			return nil, getErr
		}
		if info.Kind == disk.KindRootFS {
			return nil, fmt.Errorf(
				"%w: %w: rootfs disk %s cannot be mounted via POSIX FUSE; use 'bowl blk attach' instead",
				disk.ErrDiskKindMismatch,
				disk.ErrNotSupported,
				req.DiskID,
			)
		}
	}

	mntRes, err := m.lease.MountBranch(ctx, req.DiskID, branch, req.ReadOnly, req.Force)
	if err != nil {
		return nil, err
	}
	mountID, err := uuid.Parse(mntRes.Mount.ID)
	if err != nil {
		return nil, err
	}
	if mntRes.RootInode.Ino == 0 {
		_ = m.lease.UnmountBranch(context.Background(), req.DiskID, mountID)
		return nil, fmt.Errorf(
			"%w: %w: rootfs disk %s cannot be mounted via POSIX FUSE; use 'bowl blk attach' instead",
			disk.ErrDiskKindMismatch,
			disk.ErrNotSupported,
			req.DiskID,
		)
	}

	releaseLease := func() {
		_ = m.lease.UnmountBranch(context.Background(), req.DiskID, mountID)
	}

	cfg := FSConfig{
		DiskID:           req.DiskID,
		Branch:           branch,
		MountID:          mountID,
		Epoch:            mntRes.Mount.WriterEpoch,
		ReadOnly:         req.ReadOnly,
		DirectIO:         req.DirectIO,
		AllowOther:       req.AllowOther,
		EnableStatsFile:  req.EnableStatsFile,
		Debug:            req.Debug,
		DisableWriteback: req.DisableWriteback,
		NoSUIDNoDev:      req.NoSUIDNoDev,
		EntryTimeout:     req.EntryTimeout,
		AttrTimeout:      req.AttrTimeout,
	}
	backend := m.backendFactory(req.DiskID, branch)
	rawFS := NewRawFSWithBackend(backend, cfg)
	opts := BuildMountOptions(cfg)

	factory := m.factory
	if factory == nil {
		factory = defaultServerFactory
	}
	srv, err := factory(rawFS, mountPoint, opts)
	if err != nil {
		releaseLease()
		return nil, err
	}

	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		srv.Serve()
	}()

	if waitErr := srv.WaitMount(); waitErr != nil {
		_ = srv.Unmount()
		<-serveDone
		releaseLease()
		return nil, waitErr
	}

	renewInterval := req.LeaseRenewInterval
	if renewInterval <= 0 {
		renewInterval = max(m.lease.MountLeaseTTL()/3, minLeaseRenewInterval)
	}

	renewCtx, renewCancel := context.WithCancel(context.Background())
	mnt := &Mount{
		manager:     m,
		lease:       m.lease,
		backend:     backend,
		logger:      m.logger,
		fs:          rawFS,
		server:      srv,
		mountID:     mountID,
		diskID:      req.DiskID,
		branch:      branch,
		mountPoint:  mountPoint,
		readOnly:    req.ReadOnly,
		directIO:    req.DirectIO,
		epoch:       mntRes.Mount.WriterEpoch,
		mountedAt:   time.Unix(0, mntRes.Mount.MountedAt).UTC(),
		serveDone:   serveDone,
		renewCancel: renewCancel,
		renewDone:   make(chan struct{}),
	}

	go mnt.runLeaseLoop(renewCtx, renewInterval)

	m.register(mnt)
	cleanupPending = false
	return mnt, nil
}

func (m *Manager) Get(mountPoint string) (*Mount, bool) {
	point := filepath.Clean(mountPoint)
	m.mu.Lock()
	mnt, ok := m.byPoint[point]
	m.mu.Unlock()
	return mnt, ok
}

func (m *Manager) GetByID(mountID uuid.UUID) (*Mount, bool) {
	m.mu.Lock()
	mnt, ok := m.byID[mountID]
	m.mu.Unlock()
	return mnt, ok
}

func (m *Manager) List() []MountInfo {
	m.mu.Lock()
	out := make([]MountInfo, 0, len(m.byPoint))
	for _, mnt := range m.byPoint {
		out = append(out, mnt.Info())
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].MountPoint < out[j].MountPoint
	})
	return out
}

func (m *Manager) Unmount(ctx context.Context, mountPoint string) error {
	return m.UnmountWithForce(ctx, mountPoint, false)
}

func (m *Manager) UnmountWithForce(ctx context.Context, mountPoint string, force bool) error {
	mnt, ok := m.Get(mountPoint)
	if !ok {
		return ErrMountNotFound
	}
	return mnt.UnmountWithForce(ctx, force)
}

func (m *Manager) UnmountByID(ctx context.Context, mountID uuid.UUID) error {
	return m.UnmountByIDWithForce(ctx, mountID, false)
}

func (m *Manager) UnmountByIDWithForce(ctx context.Context, mountID uuid.UUID, force bool) error {
	mnt, ok := m.GetByID(mountID)
	if !ok {
		return ErrMountNotFound
	}
	return mnt.UnmountWithForce(ctx, force)
}

func (m *Manager) UnmountAll(ctx context.Context) error {
	m.mu.Lock()
	mounts := make([]*Mount, 0, len(m.byPoint))
	for _, mnt := range m.byPoint {
		mounts = append(mounts, mnt)
	}
	m.mu.Unlock()

	var errs []error
	for _, mnt := range mounts {
		if err := mnt.Unmount(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
