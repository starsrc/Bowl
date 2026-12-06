package blk

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sync"

	"github.com/starsrc/bowl/internal/disk"
)

type ublkQueueChannel interface {
	Run(ctx context.Context, onArmed func(), handler IOHandler) error
	Close() error
}

type ublkCdev interface {
	OpenQueue(ctx context.Context, qid uint16, cfg DeviceConfig) (ublkQueueChannel, error)
	Close() error
}

type ublkControlChannel interface {
	AddDev(ctx context.Context, info *ublksrvCtrlDevInfo) (uint32, error)
	SetParams(ctx context.Context, devID uint32, params *ublkParams) error
	OpenCdev(ctx context.Context, devID uint32) (ublkCdev, error)
	StartDev(ctx context.Context, devID uint32, pid int32) error
	StopDev(ctx context.Context, devID uint32) error
	DelDev(ctx context.Context, devID uint32) error
	Close() error
}

type ublkTransportOpener func(ctx context.Context) (ublkControlChannel, error)

type ublkSessionDriver struct {
	openTransport ublkTransportOpener
	chmodDevice   func(path string, mode fs.FileMode) error
	getPID        func() int32
}

func newUblkSessionDriver(opener ublkTransportOpener, chmodFn func(path string, mode fs.FileMode) error, getPID func() int32) *ublkSessionDriver {
	return &ublkSessionDriver{
		openTransport: opener,
		chmodDevice:   chmodFn,
		getPID:        getPID,
	}
}

type ublkDeviceHandle struct {
	devID       uint32
	devicePath  string
	ctrl        ublkControlChannel
	cdev        ublkCdev
	queues      []ublkQueueChannel
	queueCancel context.CancelFunc
	wg          sync.WaitGroup

	stopOnce sync.Once
	stopErr  error
	doneCh   chan struct{}
}

func (h *ublkDeviceHandle) DeviceID() uint32 {
	return h.devID
}

func (h *ublkDeviceHandle) DevicePath() string {
	return h.devicePath
}

func (h *ublkDeviceHandle) Wait() <-chan struct{} {
	return h.doneCh
}

func (h *ublkDeviceHandle) Stop(ctx context.Context) error {
	h.stopOnce.Do(func() {
		defer close(h.doneCh)
		stopCtx := context.Background()
		if ctx != nil {
			stopCtx = context.WithoutCancel(ctx)
		}
		var errs []error
		if err := h.ctrl.StopDev(stopCtx, h.devID); err != nil {
			errs = append(errs, err)
			h.queueCancel()
		}
		h.wg.Wait()
		h.queueCancel()
		for _, q := range h.queues {
			if err := q.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if h.cdev != nil {
			if err := h.cdev.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if err := h.ctrl.DelDev(stopCtx, h.devID); err != nil {
			errs = append(errs, err)
		}
		if err := h.ctrl.Close(); err != nil {
			errs = append(errs, err)
		}
		h.stopErr = errors.Join(errs...)
	})
	<-h.doneCh
	return h.stopErr
}

func (d *ublkSessionDriver) Attach(ctx context.Context, cfg DeviceConfig, handler IOHandler) (DeviceHandle, error) {
	if d == nil || d.openTransport == nil || handler == nil {
		return nil, disk.ErrInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.VirtualSizeBytes < disk.RootFSMinVirtualSize || cfg.VirtualSizeBytes%disk.RootFSSectorSize != 0 {
		return nil, disk.ErrInvalid
	}
	cfg = normalizeDeviceConfig(cfg)

	pid := int32(os.Getpid())
	if d.getPID != nil {
		pid = d.getPID()
	}

	ctrl, err := d.openTransport(ctx)
	if err != nil {
		return nil, err
	}

	devInfo := buildUblkDevInfo(cfg, pid)
	devID, err := ctrl.AddDev(ctx, &devInfo)
	if err != nil {
		_ = ctrl.Close()
		return nil, err
	}

	params := buildUblkParams(cfg)
	if setErr := ctrl.SetParams(ctx, devID, &params); setErr != nil {
		_ = ctrl.DelDev(context.Background(), devID)
		_ = ctrl.Close()
		return nil, setErr
	}

	cdev, err := ctrl.OpenCdev(ctx, devID)
	if err != nil {
		_ = ctrl.DelDev(context.Background(), devID)
		_ = ctrl.Close()
		return nil, err
	}

	queues := make([]ublkQueueChannel, 0, int(cfg.NrHWQueues))
	for qid := uint16(0); qid < cfg.NrHWQueues; qid++ {
		q, openErr := cdev.OpenQueue(ctx, qid, cfg)
		if openErr != nil {
			for _, opened := range queues {
				_ = opened.Close()
			}
			_ = cdev.Close()
			_ = ctrl.DelDev(context.Background(), devID)
			_ = ctrl.Close()
			return nil, openErr
		}
		queues = append(queues, q)
	}

	queueCtx, queueCancel := context.WithCancel(context.Background())
	handle := &ublkDeviceHandle{
		devID:       devID,
		devicePath:  fmt.Sprintf("/dev/ublkb%d", devID),
		ctrl:        ctrl,
		cdev:        cdev,
		queues:      queues,
		queueCancel: queueCancel,
		doneCh:      make(chan struct{}),
	}

	armedCh := make(chan struct{}, len(queues))
	earlyErrCh := make(chan error, len(queues))

	for _, q := range queues {
		handle.wg.Add(1)
		go func(queue ublkQueueChannel) {
			defer handle.wg.Done()
			var once sync.Once
			armed := false
			onArmed := func() {
				once.Do(func() {
					armed = true
					armedCh <- struct{}{}
				})
			}
			runErr := queue.Run(queueCtx, onArmed, handler)
			if !armed {
				if runErr == nil {
					runErr = ErrDetached
				}
				earlyErrCh <- runErr
			}
		}(q)
	}

	abortPartialArm := func() {
		queueCancel()
		_ = ctrl.StopDev(context.Background(), devID)
		handle.wg.Wait()
		for _, q := range queues {
			_ = q.Close()
		}
		_ = cdev.Close()
		_ = ctrl.DelDev(context.Background(), devID)
		_ = ctrl.Close()
	}

	for armedCount := 0; armedCount < len(queues); {
		select {
		case <-armedCh:
			armedCount++
		case armErr := <-earlyErrCh:
			abortPartialArm()
			return nil, armErr
		case <-ctx.Done():
			abortPartialArm()
			return nil, ctx.Err()
		}
	}

	if startErr := ctrl.StartDev(ctx, devID, pid); startErr != nil {
		_ = handle.Stop(context.Background())
		return nil, startErr
	}

	chmodFn := cfg.ChmodDevice
	if chmodFn == nil {
		chmodFn = d.chmodDevice
	}
	if chmodFn == nil {
		chmodFn = os.Chmod
	}
	if chmodErr := chmodFn(handle.devicePath, 0o600); chmodErr != nil {
		_ = handle.Stop(context.Background())
		return nil, chmodErr
	}

	return handle, nil
}

func cleanupOrphanUblkDevice(ctx context.Context, opener ublkTransportOpener, devID int32) error {
	if opener == nil || devID < 0 {
		return disk.ErrInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctrl, err := opener(ctx)
	if err != nil {
		return err
	}
	stopErr := ctrl.StopDev(ctx, uint32(devID))
	delErr := ctrl.DelDev(ctx, uint32(devID))
	closeErr := ctrl.Close()
	return errors.Join(stopErr, delErr, closeErr)
}
