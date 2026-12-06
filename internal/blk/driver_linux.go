//go:build linux

package blk

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"unsafe"

	"golang.org/x/sys/unix"
)

const defaultUblkControlPath = "/dev/ublk-control"

func NewDefaultDriver() Driver {
	return NewUblkDriver()
}

func NewUblkDriver() Driver {
	return NewUblkDriverWithControlPath(defaultUblkControlPath)
}

func NewUblkDriverWithControlPath(controlPath string) Driver {
	if controlPath == "" {
		controlPath = defaultUblkControlPath
	}
	return newUblkSessionDriver(
		func(_ context.Context) (ublkControlChannel, error) {
			return openLinuxUblkControl(controlPath)
		},
		os.Chmod,
		nil,
	)
}

func CleanupOrphanDevice(ctx context.Context, devID int32) error {
	return CleanupOrphanDeviceWithControlPath(ctx, defaultUblkControlPath, devID)
}

func CleanupOrphanDeviceWithControlPath(ctx context.Context, controlPath string, devID int32) error {
	if controlPath == "" {
		controlPath = defaultUblkControlPath
	}
	return cleanupOrphanUblkDevice(
		ctx,
		func(_ context.Context) (ublkControlChannel, error) {
			return openLinuxUblkControl(controlPath)
		},
		devID,
	)
}

type linuxUblkControl struct {
	mu      sync.Mutex
	ctrlFD  int
	ring    *ioUring
	closed  bool
	openFD  func(path string, mode int, perm uint32) (int, error)
	closeFD func(fd int) error
}

func openLinuxUblkControl(controlPath string) (*linuxUblkControl, error) {
	fd, err := unix.Open(controlPath, unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENODEV) {
			return nil, fmt.Errorf("%w: %w", ErrUblkUnavailable, err)
		}
		return nil, fmt.Errorf("open %s: %w", controlPath, err)
	}
	ring, err := newIOUring(8, IoringSetupSQE128)
	if err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return &linuxUblkControl{
		ctrlFD: fd,
		ring:   ring,
	}, nil
}

func (c *linuxUblkControl) submitCtrlCmd(cmdOp uint32, cmd ublksrvCtrlCmd, keepAlive any) (int32, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, ErrDetached
	}

	sqe, ok := c.ring.GetSQE()
	if !ok {
		return 0, unix.EBUSY
	}
	sqe.Opcode = IoringOpUringCmd
	sqe.FD = int32(c.ctrlFD)
	sqe.CmdOp = cmdOp
	sqe.UserData = uint64(cmdOp)
	cmdBytes := unsafe.Slice((*byte)(unsafe.Pointer(&cmd)), unsafe.Sizeof(cmd))
	copy(sqe.Cmd[:], cmdBytes)

	if _, err := c.ring.SubmitAndWait(1); err != nil {
		runtime.KeepAlive(keepAlive)
		return 0, err
	}
	var cqeBuf [4]ioUringCQE
	for {
		cqes := c.ring.DrainCQEs(cqeBuf[:])
		if len(cqes) > 0 {
			runtime.KeepAlive(keepAlive)
			return cqes[0].Res, nil
		}
		if _, err := c.ring.SubmitAndWait(1); err != nil {
			runtime.KeepAlive(keepAlive)
			return 0, err
		}
	}
}

func (c *linuxUblkControl) AddDev(_ context.Context, info *ublksrvCtrlDevInfo) (uint32, error) {
	cmd := ublksrvCtrlCmd{
		DevID:   info.DevID,
		QueueID: UblkQueueIDAll,
		Len:     uint16(unsafe.Sizeof(*info)),
		Addr:    uint64(uintptr(unsafe.Pointer(info))),
	}
	res, err := c.submitCtrlCmd(UblkUCmdAddDev, cmd, info)
	if err != nil {
		return 0, err
	}
	if res < 0 {
		return 0, fmt.Errorf("ublk ADD_DEV: %w", unix.Errno(-res))
	}
	return info.DevID, nil
}

func (c *linuxUblkControl) SetParams(_ context.Context, devID uint32, params *ublkParams) error {
	cmd := ublksrvCtrlCmd{
		DevID:   devID,
		QueueID: UblkQueueIDAll,
		Len:     uint16(unsafe.Sizeof(*params)),
		Addr:    uint64(uintptr(unsafe.Pointer(params))),
	}
	res, err := c.submitCtrlCmd(UblkUCmdSetParams, cmd, params)
	if err != nil {
		return err
	}
	if res < 0 {
		return fmt.Errorf("ublk SET_PARAMS: %w", unix.Errno(-res))
	}
	return nil
}

func (c *linuxUblkControl) OpenCdev(_ context.Context, devID uint32) (ublkCdev, error) {
	c.mu.Lock()
	closed := c.closed
	openFn := c.openFD
	closeFn := c.closeFD
	c.mu.Unlock()
	if closed {
		return nil, ErrDetached
	}
	if openFn == nil {
		openFn = unix.Open
	}
	if closeFn == nil {
		closeFn = unix.Close
	}
	cdevPath := fmt.Sprintf("/dev/ublkc%d", devID)
	cdevFD, err := openFn(cdevPath, unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", cdevPath, err)
	}
	return &linuxUblkCdev{
		devID:   devID,
		cdevFD:  cdevFD,
		closeFD: closeFn,
	}, nil
}

type linuxUblkCdev struct {
	devID   uint32
	closeFD func(fd int) error

	mu     sync.Mutex
	cdevFD int
	closed bool
}

func (c *linuxUblkCdev) OpenQueue(_ context.Context, qid uint16, cfg DeviceConfig) (ublkQueueChannel, error) {
	c.mu.Lock()
	fd := c.cdevFD
	closed := c.closed
	c.mu.Unlock()
	if closed || fd < 0 {
		return nil, ErrDetached
	}
	pool, err := newMmapBufferPool(cfg.QueueDepth, cfg.MaxIOBufBytes)
	if err != nil {
		return nil, err
	}
	return &linuxUblkQueue{
		devID:  c.devID,
		qid:    qid,
		cfg:    cfg,
		cdevFD: fd,
		pool:   pool,
	}, nil
}

func (c *linuxUblkCdev) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.cdevFD < 0 {
		return nil
	}
	fd := c.cdevFD
	c.cdevFD = -1
	closeFn := c.closeFD
	if closeFn == nil {
		closeFn = unix.Close
	}
	return closeFn(fd)
}

func (c *linuxUblkControl) StartDev(_ context.Context, devID uint32, pid int32) error {
	cmd := ublksrvCtrlCmd{
		DevID:   devID,
		QueueID: UblkQueueIDAll,
		Data:    [1]uint64{uint64(pid)},
	}
	res, err := c.submitCtrlCmd(UblkUCmdStartDev, cmd, nil)
	if err != nil {
		return err
	}
	if res < 0 {
		return fmt.Errorf("ublk START_DEV: %w", unix.Errno(-res))
	}
	return nil
}

func (c *linuxUblkControl) StopDev(_ context.Context, devID uint32) error {
	cmd := ublksrvCtrlCmd{
		DevID:   devID,
		QueueID: UblkQueueIDAll,
	}
	res, err := c.submitCtrlCmd(UblkUCmdStopDev, cmd, nil)
	if err != nil {
		return err
	}
	if res < 0 && unix.Errno(-res) != unix.ENODEV {
		return fmt.Errorf("ublk STOP_DEV: %w", unix.Errno(-res))
	}
	return nil
}

func (c *linuxUblkControl) DelDev(_ context.Context, devID uint32) error {
	cmd := ublksrvCtrlCmd{
		DevID:   devID,
		QueueID: UblkQueueIDAll,
	}
	res, err := c.submitCtrlCmd(UblkUCmdDelDevAsync, cmd, nil)
	if err != nil {
		return err
	}
	if res < 0 {
		errno := unix.Errno(-res)
		if errno == unix.ENODEV || errno == unix.ENOENT {
			return nil
		}
		if errno == unix.EINVAL || errno == unix.EOPNOTSUPP {
			fallbackRes, fallbackErr := c.submitCtrlCmd(UblkUCmdDelDev, cmd, nil)
			if fallbackErr != nil {
				return fallbackErr
			}
			if fallbackRes < 0 && unix.Errno(-fallbackRes) != unix.ENODEV {
				return fmt.Errorf("ublk DEL_DEV: %w", unix.Errno(-fallbackRes))
			}
			return nil
		}
		return fmt.Errorf("ublk DEL_DEV_ASYNC: %w", errno)
	}
	return nil
}

func (c *linuxUblkControl) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	var errs []error
	if c.ring != nil {
		if err := c.ring.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if c.ctrlFD >= 0 {
		if err := unix.Close(c.ctrlFD); err != nil {
			errs = append(errs, err)
		}
		c.ctrlFD = -1
	}
	return errors.Join(errs...)
}

type linuxUblkQueue struct {
	devID  uint32
	qid    uint16
	cfg    DeviceConfig
	cdevFD int
	pool   *mmapBufferPool

	closeMu sync.Mutex
	closed  bool
}

func (q *linuxUblkQueue) queueIOCmd(ring *ioUring, cmdOp uint32, tag uint16, result int32) error {
	sqe, ok := ring.GetSQE()
	if !ok {
		return unix.EBUSY
	}
	sqe.Opcode = IoringOpUringCmd
	sqe.FD = int32(q.cdevFD)
	sqe.CmdOp = cmdOp
	sqe.UserData = uint64(tag)
	ioCmd := ublksrvIOCmd{
		QID:    q.qid,
		Tag:    tag,
		Result: result,
		Addr:   q.pool.Addr(tag),
	}
	cmdBytes := unsafe.Slice((*byte)(unsafe.Pointer(&ioCmd)), unsafe.Sizeof(ioCmd))
	copy(sqe.Cmd[:], cmdBytes)
	return nil
}

func (q *linuxUblkQueue) Run(ctx context.Context, onArmed func(), handler IOHandler) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ringEntries := max(uint32(q.cfg.QueueDepth)*2, 8)
	ring, err := newIOUring(ringEntries, IoringSetupSQE128|IoringSetupCoopTaskrun)
	if err != nil {
		return err
	}
	defer func() { _ = ring.Close() }()

	cmdBufSize := pageAlign(int(q.cfg.QueueDepth) * int(unsafe.Sizeof(ublksrvIODesc{})))
	cmdBufOff := UblksrvCmdBufOffset + int64(q.qid)*int64(pageAlign(int(UblkMaxQueueDepth)*int(unsafe.Sizeof(ublksrvIODesc{}))))
	cmdBuf, err := unix.Mmap(q.cdevFD, cmdBufOff, cmdBufSize, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return fmt.Errorf("mmap ublkc cmd buf: %w", err)
	}
	defer func() { _ = unix.Munmap(cmdBuf) }()

	ioDescs := unsafe.Slice((*ublksrvIODesc)(unsafe.Pointer(&cmdBuf[0])), int(q.cfg.QueueDepth))

	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	for tag := uint16(0); tag < q.cfg.QueueDepth; tag++ {
		if qErr := q.queueIOCmd(ring, UblkUIOFetchReq, tag, 0); qErr != nil {
			return qErr
		}
	}
	if _, subErr := ring.SubmitAndWait(0); subErr != nil {
		return subErr
	}

	onArmed()
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}

	activeTags := int(q.cfg.QueueDepth)
	dispatcher := newUblkQueueDispatcher(q.pool, q.cfg.QueueDepth, q.cfg.MaxIOBufBytes)
	cqeBuf := make([]ioUringCQE, int(q.cfg.QueueDepth))
	for activeTags > 0 {
		if _, waitErr := ring.SubmitAndWait(1); waitErr != nil {
			return waitErr
		}
		cqes := ring.DrainCQEs(cqeBuf)
		for _, cqe := range cqes {
			tag := uint16(cqe.UserData)
			if cqe.Res == UblkIOResAbort || cqe.Res < 0 {
				dispatcher.AbortTag(tag)
				activeTags--
				continue
			}
			if tag >= q.cfg.QueueDepth {
				activeTags--
				continue
			}

			res := dispatcher.Dispatch(ctx, tag, ioDescs[tag], handler)

			if qErr := q.queueIOCmd(ring, UblkUIOCommitAndFetchReq, tag, res); qErr != nil {
				return qErr
			}
		}
	}
	return nil
}

func (q *linuxUblkQueue) Close() error {
	q.closeMu.Lock()
	defer q.closeMu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	if q.pool != nil {
		return q.pool.Close()
	}
	return nil
}
