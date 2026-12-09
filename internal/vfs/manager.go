package vfs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/fsmodel"
)

const minLeaseRenewInterval = 25 * time.Millisecond

type fuseServer interface {
	Serve()
	WaitMount() error
	Unmount() error
}

type pinnedFuseServer struct {
	*fuse.Server
}

func (s pinnedFuseServer) WaitMount() error {
	return nil
}

type serverFactory func(fs fuse.RawFileSystem, mountPoint string, opts *fuse.MountOptions) (fuseServer, error)

func defaultServerFactory(fs fuse.RawFileSystem, mountPoint string, opts *fuse.MountOptions) (fuseServer, error) {
	srv, err := fuse.NewServer(fs, mountPoint, opts)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(mountPoint, "/proc/self/fd/") {
		return pinnedFuseServer{Server: srv}, nil
	}
	return srv, nil
}

type MountRequest struct {
	DiskID             uuid.UUID
	Branch             string
	MountPoint         string
	PinnedDir          *os.File
	ReadOnly           bool
	Force              bool
	DirectIO           bool
	AllowOther         bool
	EnableStatsFile    bool
	Debug              bool
	DisableWriteback   bool
	NoSUIDNoDev        bool
	NoExec             bool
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
	manager      *Manager
	lease        LeaseClient
	backend      Backend
	logger       *slog.Logger
	fs           *RawFS
	server       fuseServer
	mountID      uuid.UUID
	diskID       uuid.UUID
	branch       string
	mountPoint   string
	mountedViaFD bool
	readOnly     bool
	directIO     bool
	epoch        uint64
	mountedAt    time.Time

	serveDone   chan struct{}
	renewCancel context.CancelFunc
	renewDone   chan struct{}

	unmounting atomic.Bool
	unmountMu  sync.Mutex
	unmounted  bool
}

func (m *Mount) Info() MountInfo {
	st := m.fs.SessionState()
	return MountInfo{
		MountID:    st.MountID,
		DiskID:     m.diskID,
		Branch:     st.Branch,
		MountPoint: m.mountPoint,
		ReadOnly:   m.readOnly,
		DirectIO:   m.directIO,
		Epoch:      st.Epoch,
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
			st := m.fs.SessionState()
			_, err := m.lease.RenewMount(ctx, m.diskID, st.Branch, st.MountID, m.readOnly, st.Epoch)
			if err == nil {
				continue
			}
			if errors.Is(err, fsmodel.ErrStaleEpoch) || errors.Is(err, fsmodel.ErrNotFound) || errors.Is(err, fsmodel.ErrClosed) {
				m.fs.Fence(err)
				return
			}
			if ctx.Err() != nil {
				return
			}
			if m.logger != nil {
				m.logger.Warn("vfs lease renewal failed",
					"disk_id", m.diskID.String(),
					"branch", st.Branch,
					"mount_id", st.MountID.String(),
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
	var unmountErr error
	if m.mountedViaFD {
		unmountFn := unmountMount
		if m.manager != nil && m.manager.unmountMount != nil {
			unmountFn = m.manager.unmountMount
		}
		unmountErr = unmountFn(m.mountPoint)
	} else {
		unmountErr = m.server.Unmount()
	}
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

	st := m.fs.SessionState()
	var syncErr error
	if !m.readOnly && m.backend != nil && !m.fs.IsFenced() {
		syncCtx := context.WithoutCancel(ctx)
		if st.Epoch != 0 {
			syncCtx = fsmodel.WithWriterEpoch(syncCtx, st.Epoch)
		}
		syncErr = m.backend.Sync(syncCtx)
		if errors.Is(syncErr, fsmodel.ErrClosed) || errors.Is(syncErr, fsmodel.ErrStaleEpoch) {
			syncErr = nil
		}
	}
	if lazyDetached {
		m.fs.Fence(ErrUnmounted)
	}

	m.renewCancel()
	<-m.renewDone

	releaseCtx := context.WithoutCancel(ctx)
	releaseErr := m.lease.UnmountBranch(releaseCtx, m.diskID, st.MountID)
	if errors.Is(releaseErr, fsmodel.ErrNotFound) || errors.Is(releaseErr, fsmodel.ErrClosed) {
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
	unmountMount   func(string) error
	detachMount    func(string) error

	mu      sync.Mutex
	byPoint map[string]*Mount
	byID    map[uuid.UUID]*Mount
	pending map[string]struct{}
}

func NewManager(lease LeaseClient, backendFactory BackendFactory, logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	return &Manager{
		lease:          lease,
		backendFactory: backendFactory,
		logger:         logger,
		factory:        defaultServerFactory,
		unmountMount:   unmountMount,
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
	closePinnedDir := func() {
		if req.PinnedDir != nil {
			_ = req.PinnedDir.Close()
		}
	}
	defer closePinnedDir()

	if m == nil || m.lease == nil || m.backendFactory == nil {
		return nil, fsmodel.ErrInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if req.DiskID == uuid.Nil || req.MountPoint == "" {
		return nil, fsmodel.ErrInvalid
	}
	var (
		mountedViaFD bool
		pinnedFD     uintptr
	)
	if req.PinnedDir != nil {
		pinnedFD = req.PinnedDir.Fd()
		if pinnedFD == ^uintptr(0) {
			return nil, fsmodel.ErrInvalid
		}
		mountedViaFD = true
	}
	branch := req.Branch
	if branch == "" {
		branch = fsmodel.DefaultBranchName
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

	if diskGetter, ok := m.lease.(DiskInfoGetter); ok {
		info, getErr := diskGetter.GetDisk(ctx, req.DiskID)
		if getErr != nil {
			return nil, getErr
		}
		if info.Kind == fsmodel.KindRootFS {
			return nil, fmt.Errorf(
				"%w: %w: rootfs disk %s cannot be mounted via POSIX FUSE; use 'bowl blk attach' instead",
				fsmodel.ErrDiskKindMismatch,
				fsmodel.ErrNotSupported,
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
			fsmodel.ErrDiskKindMismatch,
			fsmodel.ErrNotSupported,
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
		NoSUIDNoDev:      true,
		NoExec:           true,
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
	mountTarget := mountPoint
	if mountedViaFD {
		mountTarget = pinnedMountTarget(mountPoint, pinnedFD)
	}
	srv, err := factory(rawFS, mountTarget, opts)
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
		if mountedViaFD {
			unmountFn := unmountMount
			if m.unmountMount != nil {
				unmountFn = m.unmountMount
			}
			_ = unmountFn(mountPoint)
		} else {
			_ = srv.Unmount()
		}
		closePinnedDir()
		<-serveDone
		releaseLease()
		return nil, waitErr
	}
	closePinnedDir()

	renewInterval := req.LeaseRenewInterval
	if renewInterval <= 0 {
		renewInterval = max(m.lease.MountLeaseTTL()/3, minLeaseRenewInterval)
	}

	renewCtx, renewCancel := context.WithCancel(context.Background())
	mnt := &Mount{
		manager:      m,
		lease:        m.lease,
		backend:      backend,
		logger:       m.logger,
		fs:           rawFS,
		server:       srv,
		mountID:      mountID,
		diskID:       req.DiskID,
		branch:       branch,
		mountPoint:   mountPoint,
		mountedViaFD: mountedViaFD,
		readOnly:     req.ReadOnly,
		directIO:     req.DirectIO,
		epoch:        mntRes.Mount.WriterEpoch,
		mountedAt:    time.Unix(0, mntRes.Mount.MountedAt).UTC(),
		serveDone:    serveDone,
		renewCancel:  renewCancel,
		renewDone:    make(chan struct{}),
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
