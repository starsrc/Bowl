package blk

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/disk"
)

const minLeaseRenewInterval = 25 * time.Millisecond

type AttachRequest struct {
	DiskID             uuid.UUID
	Branch             string
	ReadOnly           bool
	Force              bool
	QueueDepth         uint16
	MaxIOBufBytes      uint32
	NrHWQueues         uint16
	LeaseRenewInterval time.Duration
}

type DeviceInfo struct {
	MountID          uuid.UUID
	DiskID           uuid.UUID
	Branch           string
	DeviceID         uint32
	DevicePath       string
	VirtualSizeBytes uint64
	ReadOnly         bool
	Epoch            uint64
	AttachedAt       time.Time
	Fenced           bool
}

type Device struct {
	manager          *Manager
	lease            LeaseClient
	backend          BlockBackend
	logger           *slog.Logger
	mountID          uuid.UUID
	diskID           uuid.UUID
	branch           string
	virtualSizeBytes uint64
	readOnly         bool
	epoch            uint64
	attachedAt       time.Time

	handleMu   sync.Mutex
	handle     DeviceHandle
	deviceID   uint32
	devicePath string

	renewCancel context.CancelFunc
	renewDone   chan struct{}

	fenced    atomic.Bool
	fenceOnce sync.Once
	fenceErr  atomic.Pointer[error]

	asyncDetachOnce sync.Once
	detachMu        sync.Mutex
	detached        bool
	detachedCh      chan struct{}
}

func (d *Device) Info() DeviceInfo {
	d.handleMu.Lock()
	devID := d.deviceID
	devPath := d.devicePath
	d.handleMu.Unlock()
	return DeviceInfo{
		MountID:          d.mountID,
		DiskID:           d.diskID,
		Branch:           d.branch,
		DeviceID:         devID,
		DevicePath:       devPath,
		VirtualSizeBytes: d.virtualSizeBytes,
		ReadOnly:         d.readOnly,
		Epoch:            d.epoch,
		AttachedAt:       d.attachedAt,
		Fenced:           d.Fenced(),
	}
}

func (d *Device) Fenced() bool {
	return d.fenced.Load()
}

func (d *Device) FenceErr() error {
	if p := d.fenceErr.Load(); p != nil {
		return *p
	}
	return nil
}

func (d *Device) Wait() <-chan struct{} {
	return d.detachedCh
}

func (d *Device) Fence(err error) {
	if err == nil {
		err = ErrFenced
	}
	d.fenced.Store(true)
	d.fenceOnce.Do(func() {
		d.fenceErr.Store(&err)
	})
	d.triggerAsyncFenceDetach()
}

func (d *Device) triggerAsyncFenceDetach() {
	d.handleMu.Lock()
	hasHandle := d.handle != nil
	d.handleMu.Unlock()
	if !hasHandle {
		return
	}
	d.asyncDetachOnce.Do(func() {
		go func() {
			if detErr := d.Detach(context.Background(), true); detErr != nil && d.logger != nil {
				d.logger.Warn("blk fenced async detach failed",
					"disk_id", d.diskID.String(),
					"branch", d.branch,
					"mount_id", d.mountID.String(),
					"error", detErr,
				)
			}
		}()
	})
}

func isMutatingUblkOp(op uint8) bool {
	return op == UblkIOOpWrite || op == UblkIOOpDiscard || op == UblkIOOpWriteZeroes
}

func (d *Device) handleIO(ctx context.Context, req IORequest) int32 {
	if d.Fenced() {
		return -linuxEIO
	}
	if d.readOnly && isMutatingUblkOp(req.Op) {
		return -linuxEROFS
	}
	if req.StartSector > math.MaxUint64/disk.RootFSSectorSize {
		return -linuxEINVAL
	}
	offset := req.StartSector * disk.RootFSSectorSize
	length := uint64(req.NrSectors) * disk.RootFSSectorSize

	switch req.Op {
	case UblkIOOpRead:
		if uint64(len(req.Buf)) < length {
			return -linuxEINVAL
		}
		n, err := d.backend.ReadBlock(ctx, offset, req.Buf[:length])
		if err != nil {
			if isFatalLeaseError(err) {
				d.Fence(err)
				return -linuxEIO
			}
			return errorToBlkErrno(err)
		}
		return int32(n)
	case UblkIOOpWrite:
		if uint64(len(req.Buf)) < length {
			return -linuxEINVAL
		}
		n, err := d.backend.WriteBlock(ctx, offset, req.Buf[:length])
		if err != nil {
			if isFatalLeaseError(err) {
				d.Fence(err)
				return -linuxEIO
			}
			return errorToBlkErrno(err)
		}
		return int32(n)
	case UblkIOOpFlush:
		err := d.backend.FlushBlock(ctx)
		if err != nil {
			if isFatalLeaseError(err) {
				d.Fence(err)
				return -linuxEIO
			}
			return errorToBlkErrno(err)
		}
		return 0
	case UblkIOOpDiscard:
		err := d.backend.DiscardBlock(ctx, offset, length)
		if err != nil {
			if isFatalLeaseError(err) {
				d.Fence(err)
				return -linuxEIO
			}
			return errorToBlkErrno(err)
		}
		return 0
	case UblkIOOpWriteZeroes:
		err := d.backend.WriteZeroesBlock(ctx, offset, length)
		if err != nil {
			if isFatalLeaseError(err) {
				d.Fence(err)
				return -linuxEIO
			}
			return errorToBlkErrno(err)
		}
		return 0
	default:
		return -linuxEOPNOTSUPP
	}
}

func (d *Device) runLeaseLoop(ctx context.Context, interval time.Duration) {
	defer close(d.renewDone)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	d.handleMu.Lock()
	handleWait := d.handle.Wait()
	d.handleMu.Unlock()

	for {
		select {
		case <-ctx.Done():
			return
		case <-handleWait:
			return
		case <-ticker.C:
			_, err := d.lease.RenewMount(ctx, d.diskID, d.branch, d.mountID, d.readOnly, d.epoch)
			if err == nil {
				continue
			}
			if isFatalLeaseError(err) {
				d.Fence(err)
				return
			}
			if ctx.Err() != nil {
				return
			}
			if d.logger != nil {
				d.logger.Warn("blk lease renewal failed",
					"disk_id", d.diskID.String(),
					"branch", d.branch,
					"mount_id", d.mountID.String(),
					"error", err,
				)
			}
		}
	}
}

func (d *Device) Detach(ctx context.Context, force bool) error {
	if ctx == nil {
		ctx = context.Background()
	}

	d.detachMu.Lock()
	defer d.detachMu.Unlock()

	if d.detached {
		return nil
	}

	if force {
		d.fenced.Store(true)
		d.fenceOnce.Do(func() {
			err := ErrDetached
			d.fenceErr.Store(&err)
		})
	}

	d.handleMu.Lock()
	handle := d.handle
	d.handleMu.Unlock()

	var stopErr error
	if handle != nil {
		stopErr = handle.Stop(ctx)
		<-handle.Wait()
	}

	if d.renewCancel != nil {
		d.renewCancel()
	}
	if d.renewDone != nil {
		<-d.renewDone
	}

	var syncErr error
	if !d.readOnly && d.backend != nil && !d.Fenced() {
		syncErr = d.backend.FlushBlock(context.WithoutCancel(ctx))
		if errors.Is(syncErr, disk.ErrClosed) || errors.Is(syncErr, disk.ErrStaleEpoch) {
			syncErr = nil
		}
	}

	releaseErr := d.lease.UnmountBranch(context.WithoutCancel(ctx), d.diskID, d.mountID)
	if errors.Is(releaseErr, disk.ErrNotFound) || errors.Is(releaseErr, disk.ErrClosed) {
		releaseErr = nil
	}

	d.detached = true
	close(d.detachedCh)
	if d.manager != nil {
		d.manager.unregister(d)
	}
	return errors.Join(stopErr, syncErr, releaseErr)
}

type Manager struct {
	lease          LeaseClient
	backendFactory BackendFactory
	driver         Driver
	logger         *slog.Logger

	mu          sync.Mutex
	byPath      map[string]*Device
	byID        map[uuid.UUID]*Device
	attachOrder []uuid.UUID
}

func NewManager(node *disk.NodeStore, logger *slog.Logger) *Manager {
	var lease LeaseClient
	var backendFactory BackendFactory
	if node != nil {
		lease = node
		backendFactory = func(diskID uuid.UUID, branch string, virtualSizeBytes uint64, readOnly bool, epoch uint64) BlockBackend {
			return NewNodeBackend(node, diskID, branch, virtualSizeBytes, readOnly, epoch)
		}
	}
	return NewManagerWithDeps(lease, backendFactory, NewDefaultDriver(), logger)
}

func NewManagerWithDeps(lease LeaseClient, backendFactory BackendFactory, driver Driver, logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	if driver == nil {
		driver = NewDefaultDriver()
	}
	return &Manager{
		lease:          lease,
		backendFactory: backendFactory,
		driver:         driver,
		logger:         logger,
		byPath:         make(map[string]*Device),
		byID:           make(map[uuid.UUID]*Device),
	}
}

func (m *Manager) register(dev *Device) {
	info := dev.Info()
	m.mu.Lock()
	m.byPath[info.DevicePath] = dev
	m.byID[dev.mountID] = dev
	m.attachOrder = append(m.attachOrder, dev.mountID)
	m.mu.Unlock()
}

func (m *Manager) unregister(dev *Device) {
	info := dev.Info()
	m.mu.Lock()
	if cur, ok := m.byPath[info.DevicePath]; ok && cur == dev {
		delete(m.byPath, info.DevicePath)
	}
	if cur, ok := m.byID[dev.mountID]; ok && cur == dev {
		delete(m.byID, dev.mountID)
	}
	for i, id := range m.attachOrder {
		if id == dev.mountID {
			m.attachOrder = append(m.attachOrder[:i], m.attachOrder[i+1:]...)
			break
		}
	}
	m.mu.Unlock()
}

func (m *Manager) Attach(ctx context.Context, req AttachRequest) (*Device, error) {
	if m == nil || m.lease == nil || m.backendFactory == nil || m.driver == nil {
		return nil, disk.ErrInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if req.DiskID == uuid.Nil {
		return nil, disk.ErrInvalid
	}
	branch := req.Branch
	if branch == "" {
		branch = disk.DefaultBranchName
	}

	diskInfo, err := m.lease.GetDisk(ctx, req.DiskID)
	if err != nil {
		return nil, err
	}
	if diskInfo.Kind != disk.KindRootFS {
		return nil, fmt.Errorf(
			"%w: %w: disk %s has kind %s and cannot be attached as a block device",
			disk.ErrDiskKindMismatch,
			disk.ErrNotSupported,
			req.DiskID,
			diskInfo.Kind.String(),
		)
	}
	if diskInfo.VirtualSizeBytes < disk.RootFSMinVirtualSize || diskInfo.VirtualSizeBytes%disk.RootFSSectorSize != 0 {
		return nil, disk.ErrInvalid
	}

	mntRes, err := m.lease.MountBranch(ctx, req.DiskID, branch, req.ReadOnly, req.Force)
	if err != nil {
		return nil, err
	}
	mountID, err := uuid.Parse(mntRes.Mount.ID)
	if err != nil {
		return nil, err
	}

	releaseLease := func() {
		_ = m.lease.UnmountBranch(context.Background(), req.DiskID, mountID)
	}

	backend := m.backendFactory(req.DiskID, branch, diskInfo.VirtualSizeBytes, req.ReadOnly, mntRes.Mount.WriterEpoch)
	if backend == nil {
		releaseLease()
		return nil, disk.ErrInvalid
	}

	dev := &Device{
		manager:          m,
		lease:            m.lease,
		backend:          backend,
		logger:           m.logger,
		mountID:          mountID,
		diskID:           req.DiskID,
		branch:           branch,
		virtualSizeBytes: diskInfo.VirtualSizeBytes,
		readOnly:         req.ReadOnly,
		epoch:            mntRes.Mount.WriterEpoch,
		attachedAt:       time.Unix(0, mntRes.Mount.MountedAt).UTC(),
		detachedCh:       make(chan struct{}),
	}

	nrHWQueues := req.NrHWQueues
	if nrHWQueues == 0 {
		nrHWQueues = DefaultNrHWQueues
	}
	devCfg := DeviceConfig{
		VirtualSizeBytes: diskInfo.VirtualSizeBytes,
		ReadOnly:         req.ReadOnly,
		QueueDepth:       req.QueueDepth,
		MaxIOBufBytes:    req.MaxIOBufBytes,
		NrHWQueues:       nrHWQueues,
	}

	handle, err := m.driver.Attach(ctx, devCfg, dev.handleIO)
	if err != nil {
		releaseLease()
		return nil, err
	}

	dev.handleMu.Lock()
	dev.handle = handle
	dev.deviceID = handle.DeviceID()
	dev.devicePath = filepath.Clean(handle.DevicePath())
	dev.handleMu.Unlock()

	renewInterval := req.LeaseRenewInterval
	if renewInterval <= 0 {
		renewInterval = max(m.lease.MountLeaseTTL()/3, minLeaseRenewInterval)
	}

	renewCtx, renewCancel := context.WithCancel(context.Background())
	dev.renewCancel = renewCancel
	dev.renewDone = make(chan struct{})

	m.register(dev)
	go dev.runLeaseLoop(renewCtx, renewInterval)

	if dev.Fenced() {
		dev.triggerAsyncFenceDetach()
	}
	return dev, nil
}

func (m *Manager) Get(devicePath string) (*Device, bool) {
	clean := filepath.Clean(devicePath)
	m.mu.Lock()
	dev, ok := m.byPath[clean]
	m.mu.Unlock()
	return dev, ok
}

func (m *Manager) GetByID(mountID uuid.UUID) (*Device, bool) {
	m.mu.Lock()
	dev, ok := m.byID[mountID]
	m.mu.Unlock()
	return dev, ok
}

func (m *Manager) List() []DeviceInfo {
	m.mu.Lock()
	out := make([]DeviceInfo, 0, len(m.byID))
	for _, dev := range m.byID {
		out = append(out, dev.Info())
	}
	m.mu.Unlock()
	slices.SortFunc(out, func(a, b DeviceInfo) int {
		return cmp.Compare(a.DevicePath, b.DevicePath)
	})
	return out
}

func (m *Manager) Detach(ctx context.Context, devicePath string, mountID uuid.UUID, force bool) error {
	var (
		dev *Device
		ok  bool
	)
	switch {
	case mountID != uuid.Nil:
		dev, ok = m.GetByID(mountID)
		if ok && devicePath != "" && dev.Info().DevicePath != filepath.Clean(devicePath) {
			return ErrDeviceNotFound
		}
	case devicePath != "":
		dev, ok = m.Get(devicePath)
	default:
		return disk.ErrInvalid
	}
	if !ok {
		return ErrDeviceNotFound
	}
	return dev.Detach(ctx, force)
}

func (m *Manager) DetachAll(ctx context.Context) error {
	m.mu.Lock()
	devs := make([]*Device, 0, len(m.attachOrder))
	for _, mountID := range slices.Backward(m.attachOrder) {
		if dev, ok := m.byID[mountID]; ok {
			devs = append(devs, dev)
		}
	}
	m.mu.Unlock()

	var errs []error
	for _, dev := range devs {
		if err := dev.Detach(ctx, false); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
