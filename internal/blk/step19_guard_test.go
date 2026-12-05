package blk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

func TestStep19_Defaults_GivenHostCPUs_ScalesQueuesAndStaysWithin16MiBFootprint(t *testing.T) {
	t.Parallel()

	require.Equal(t, uint16(32), DefaultQueueDepth)
	require.Equal(t, uint32(131072), DefaultMaxIOBufBytes)

	require.Equal(t, uint16(1), defaultNrHWQueuesForCPU(-2))
	require.Equal(t, uint16(1), defaultNrHWQueuesForCPU(0))
	require.Equal(t, uint16(1), defaultNrHWQueuesForCPU(1))
	require.Equal(t, uint16(2), defaultNrHWQueuesForCPU(2))
	require.Equal(t, uint16(3), defaultNrHWQueuesForCPU(3))
	require.Equal(t, uint16(4), defaultNrHWQueuesForCPU(4))
	require.Equal(t, uint16(4), defaultNrHWQueuesForCPU(8))
	require.Equal(t, uint16(4), defaultNrHWQueuesForCPU(64))

	wantDefaultQueues := uint16(min(4, max(1, runtime.NumCPU())))
	require.Equal(t, wantDefaultQueues, DefaultNrHWQueues)
	require.GreaterOrEqual(t, DefaultNrHWQueues, uint16(1))
	require.LessOrEqual(t, DefaultNrHWQueues, uint16(4))

	maxFootprint := uint64(4) * uint64(DefaultQueueDepth) * uint64(DefaultMaxIOBufBytes)
	require.Equal(t, uint64(16<<20), maxFootprint)

	defaultFootprint := uint64(DefaultNrHWQueues) * uint64(DefaultQueueDepth) * uint64(DefaultMaxIOBufBytes)
	require.LessOrEqual(t, defaultFootprint, uint64(16<<20))

	devInfo := buildUblkDevInfo(DeviceConfig{VirtualSizeBytes: 64 << 20}, 4242)
	require.Equal(t, DefaultNrHWQueues, devInfo.NrHWQueues)
	require.Equal(t, uint16(32), devInfo.QueueDepth)
	require.Equal(t, uint32(128<<10), devInfo.MaxIOBufBytes)

	params := buildUblkParams(DeviceConfig{VirtualSizeBytes: 64 << 20})
	require.Equal(t, uint32(256), params.Basic.MaxSectors)

	overrideInfo := buildUblkDevInfo(DeviceConfig{
		VirtualSizeBytes: 64 << 20,
		NrHWQueues:       2,
		QueueDepth:       64,
		MaxIOBufBytes:    512 << 10,
	}, 4242)
	require.Equal(t, uint16(2), overrideInfo.NrHWQueues)
	require.Equal(t, uint16(64), overrideInfo.QueueDepth)
	require.Equal(t, uint32(512<<10), overrideInfo.MaxIOBufBytes)
}

type partialArmTestQueue struct {
	qid         uint16
	failErr     error
	waitForArm  <-chan struct{}
	stopCh      chan struct{}
	stopOnce    sync.Once
	armed       atomic.Bool
	running     atomic.Bool
	closed      atomic.Int32
	recordEvent func(string)
}

func (q *partialArmTestQueue) Run(ctx context.Context, onArmed func(), _ IOHandler) error {
	q.running.Store(true)
	defer q.running.Store(false)

	if q.waitForArm != nil {
		select {
		case <-q.waitForArm:
		case <-q.stopCh:
			return ErrDetached
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if q.failErr != nil {
		q.recordEvent(fmt.Sprintf("q%d:arm_fail", q.qid))
		return q.failErr
	}
	q.armed.Store(true)
	q.recordEvent(fmt.Sprintf("q%d:armed", q.qid))
	onArmed()

	<-q.stopCh
	q.recordEvent(fmt.Sprintf("q%d:exited", q.qid))
	return nil
}

func (q *partialArmTestQueue) stop() {
	q.stopOnce.Do(func() {
		close(q.stopCh)
	})
}

func (q *partialArmTestQueue) Close() error {
	q.closed.Add(1)
	q.recordEvent(fmt.Sprintf("q%d:close", q.qid))
	return nil
}

type partialArmTestControl struct {
	mu                sync.Mutex
	events            []string
	queues            []*partialArmTestQueue
	failQID           int
	failErr           error
	blockQID          int
	blockArmCh        chan struct{}
	cdevOpenCount     atomic.Int32
	cdevCloseCount    atomic.Int32
	cdevCloseDuringIO atomic.Bool
	stopCalled        atomic.Int32
	delCalled         atomic.Int32
	ctrlClosed        atomic.Int32
	stoppedFlag       atomic.Bool
}

type partialArmTestCdev struct {
	ctrl *partialArmTestControl
}

func (d *partialArmTestCdev) OpenQueue(_ context.Context, qid uint16, _ DeviceConfig) (ublkQueueChannel, error) {
	q := &partialArmTestQueue{
		qid:         qid,
		stopCh:      make(chan struct{}),
		recordEvent: d.ctrl.record,
	}
	if int(qid) == d.ctrl.failQID {
		q.failErr = d.ctrl.failErr
	}
	if int(qid) == d.ctrl.blockQID {
		q.waitForArm = d.ctrl.blockArmCh
	}
	d.ctrl.mu.Lock()
	if d.ctrl.stoppedFlag.Load() {
		q.stop()
	}
	d.ctrl.queues = append(d.ctrl.queues, q)
	d.ctrl.mu.Unlock()
	return q, nil
}

func (d *partialArmTestCdev) Close() error {
	d.ctrl.mu.Lock()
	for _, q := range d.ctrl.queues {
		if q.running.Load() {
			d.ctrl.cdevCloseDuringIO.Store(true)
		}
	}
	d.ctrl.mu.Unlock()
	if d.ctrl.cdevCloseCount.Add(1) > 1 {
		return errors.New("double close EBADF")
	}
	d.ctrl.record("cdev_close")
	return nil
}

func (c *partialArmTestControl) record(ev string) {
	c.mu.Lock()
	c.events = append(c.events, ev)
	c.mu.Unlock()
}

func (c *partialArmTestControl) snapshotEvents() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.events))
	copy(out, c.events)
	return out
}

func (c *partialArmTestControl) AddDev(_ context.Context, info *ublksrvCtrlDevInfo) (uint32, error) {
	info.DevID = 0
	c.record("add_dev")
	return 0, nil
}

func (c *partialArmTestControl) SetParams(_ context.Context, _ uint32, _ *ublkParams) error {
	c.record("set_params")
	return nil
}

func (c *partialArmTestControl) OpenCdev(_ context.Context, _ uint32) (ublkCdev, error) {
	if c.cdevOpenCount.Add(1) > 1 {
		return nil, errors.New("ublkc already open EBUSY")
	}
	c.record("cdev_open")
	return &partialArmTestCdev{ctrl: c}, nil
}

func (c *partialArmTestControl) StartDev(_ context.Context, _ uint32, _ int32) error {
	c.record("start_dev")
	return nil
}

func (c *partialArmTestControl) StopDev(_ context.Context, _ uint32) error {
	c.stopCalled.Add(1)
	c.stoppedFlag.Store(true)
	c.record("stop_dev")
	c.mu.Lock()
	qs := append([]*partialArmTestQueue(nil), c.queues...)
	c.mu.Unlock()
	for _, q := range qs {
		q.stop()
	}
	return nil
}

func (c *partialArmTestControl) DelDev(_ context.Context, _ uint32) error {
	c.delCalled.Add(1)
	c.record("del_dev")
	return nil
}

func (c *partialArmTestControl) Close() error {
	c.ctrlClosed.Add(1)
	c.record("ctrl_close")
	return nil
}

func TestStep19_PartialArmFailure_GivenArmedQueueBlockedInIOUring_InvokesStopDevBeforeWait(t *testing.T) {
	t.Parallel()

	armErr := errors.New("queue 2 io_uring setup failed")
	gateQ2 := make(chan struct{})
	ctrl := &partialArmTestControl{
		failQID:    2,
		failErr:    armErr,
		blockQID:   2,
		blockArmCh: gateQ2,
	}

	drv := newUblkSessionDriver(
		func(_ context.Context) (ublkControlChannel, error) {
			return ctrl, nil
		},
		func(_ string, _ fs.FileMode) error { return nil },
		func() int32 { return 5555 },
	)

	attachErrCh := make(chan error, 1)
	go func() {
		_, err := drv.Attach(context.Background(), DeviceConfig{
			VirtualSizeBytes: 16 << 20,
			NrHWQueues:       4,
			QueueDepth:       32,
			MaxIOBufBytes:    128 << 10,
		}, func(_ context.Context, _ IORequest) int32 {
			return 0
		})
		attachErrCh <- err
	}()

	require.Eventually(t, func() bool {
		ctrl.mu.Lock()
		defer ctrl.mu.Unlock()
		if len(ctrl.queues) < 4 {
			return false
		}
		return ctrl.queues[0].armed.Load() && ctrl.queues[1].armed.Load() && ctrl.queues[3].armed.Load()
	}, 2*time.Second, 10*time.Millisecond)

	close(gateQ2)

	select {
	case err := <-attachErrCh:
		require.ErrorIs(t, err, armErr)
	case <-time.After(1 * time.Second):
		_ = ctrl.StopDev(context.Background(), 0)
		t.Fatal("Attach deadlocked on partial-arm failure because StopDev was not invoked before wg.Wait()")
	}

	require.Equal(t, int32(1), ctrl.cdevOpenCount.Load())
	require.Equal(t, int32(1), ctrl.cdevCloseCount.Load())
	require.False(t, ctrl.cdevCloseDuringIO.Load())
	require.Equal(t, int32(1), ctrl.stopCalled.Load())
	require.Equal(t, int32(1), ctrl.delCalled.Load())
	require.Equal(t, int32(1), ctrl.ctrlClosed.Load())
	for _, q := range ctrl.queues {
		require.False(t, q.running.Load())
		require.Equal(t, int32(1), q.closed.Load())
	}

	events := ctrl.snapshotEvents()
	idxOpen := indexOfEvent(events, "cdev_open")
	idxStop := indexOfEvent(events, "stop_dev")
	idxCdevClose := indexOfEvent(events, "cdev_close")
	idxDel := indexOfEvent(events, "del_dev")
	require.GreaterOrEqual(t, idxOpen, 0)
	require.Less(t, idxOpen, idxStop)
	require.Less(t, idxStop, idxCdevClose)
	require.Less(t, idxCdevClose, idxDel)
	require.Equal(t, -1, indexOfEvent(events, "start_dev"))
}

func TestStep19_AttachCancel_GivenMidArmContextCancel_InvokesStopDevBeforeWait(t *testing.T) {
	t.Parallel()

	gateQ2 := make(chan struct{})
	ctrl := &partialArmTestControl{
		failQID:    -1,
		blockQID:   2,
		blockArmCh: gateQ2,
	}

	drv := newUblkSessionDriver(
		func(_ context.Context) (ublkControlChannel, error) {
			return ctrl, nil
		},
		func(_ string, _ fs.FileMode) error { return nil },
		func() int32 { return 5556 },
	)

	attachCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	attachErrCh := make(chan error, 1)
	go func() {
		_, err := drv.Attach(attachCtx, DeviceConfig{
			VirtualSizeBytes: 16 << 20,
			NrHWQueues:       4,
			QueueDepth:       32,
			MaxIOBufBytes:    128 << 10,
		}, func(_ context.Context, _ IORequest) int32 {
			return 0
		})
		attachErrCh <- err
	}()

	require.Eventually(t, func() bool {
		ctrl.mu.Lock()
		defer ctrl.mu.Unlock()
		if len(ctrl.queues) < 4 {
			return false
		}
		return ctrl.queues[0].armed.Load() && ctrl.queues[1].armed.Load() && ctrl.queues[3].armed.Load()
	}, 2*time.Second, 10*time.Millisecond)

	cancel()

	select {
	case err := <-attachErrCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(1 * time.Second):
		_ = ctrl.StopDev(context.Background(), 0)
		t.Fatal("Attach deadlocked on mid-arm context cancel because StopDev was not invoked before wg.Wait()")
	}

	require.Equal(t, int32(1), ctrl.cdevOpenCount.Load())
	require.Equal(t, int32(1), ctrl.cdevCloseCount.Load())
	require.False(t, ctrl.cdevCloseDuringIO.Load())
	require.Equal(t, int32(1), ctrl.stopCalled.Load())
	require.Equal(t, int32(1), ctrl.delCalled.Load())
	require.Equal(t, int32(1), ctrl.ctrlClosed.Load())
	for _, q := range ctrl.queues {
		require.False(t, q.running.Load())
		require.Equal(t, int32(1), q.closed.Load())
	}
}

func TestStep19_SharedCdev_GivenMultiQueueDevice_OpensOnceAndClosesOnceAfterAllQueuesExit(t *testing.T) {
	t.Parallel()

	ctrl := &partialArmTestControl{
		failQID:  -1,
		blockQID: -1,
	}
	drv := newUblkSessionDriver(
		func(_ context.Context) (ublkControlChannel, error) {
			return ctrl, nil
		},
		func(_ string, _ fs.FileMode) error { return nil },
		func() int32 { return 5557 },
	)

	handle, err := drv.Attach(context.Background(), DeviceConfig{
		VirtualSizeBytes: 16 << 20,
		NrHWQueues:       4,
		QueueDepth:       32,
		MaxIOBufBytes:    128 << 10,
	}, func(_ context.Context, _ IORequest) int32 {
		return 0
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), ctrl.cdevOpenCount.Load())
	require.Equal(t, int32(0), ctrl.cdevCloseCount.Load())
	require.Len(t, ctrl.queues, 4)

	require.NoError(t, handle.Stop(context.Background()))
	require.NoError(t, handle.Stop(context.Background()))

	require.Equal(t, int32(1), ctrl.cdevOpenCount.Load())
	require.Equal(t, int32(1), ctrl.cdevCloseCount.Load())
	require.False(t, ctrl.cdevCloseDuringIO.Load())
	require.Equal(t, int32(1), ctrl.stopCalled.Load())
	require.Equal(t, int32(1), ctrl.delCalled.Load())
	require.Equal(t, int32(1), ctrl.ctrlClosed.Load())

	events := ctrl.snapshotEvents()
	idxStop := indexOfEvent(events, "stop_dev")
	idxCdevClose := indexOfEvent(events, "cdev_close")
	idxDel := indexOfEvent(events, "del_dev")
	require.GreaterOrEqual(t, idxStop, 0)
	require.Less(t, idxStop, idxCdevClose)
	require.Less(t, idxCdevClose, idxDel)
	for qid := range 4 {
		idxExit := indexOfEvent(events, fmt.Sprintf("q%d:exited", qid))
		idxQClose := indexOfEvent(events, fmt.Sprintf("q%d:close", qid))
		require.GreaterOrEqual(t, idxExit, 0)
		require.Less(t, idxStop, idxExit)
		require.Less(t, idxExit, idxQClose)
		require.Less(t, idxQClose, idxCdevClose)
	}
}

func TestStep19_OpenQueueFailure_GivenFailureOnQueueTwo_ClosesOpenedQueuesAndCdevOnce(t *testing.T) {
	t.Parallel()

	openQueueErr := errors.New("mmap queue 2 buffer pool failed")
	ctrl := &partialArmTestControl{
		failQID:  -1,
		blockQID: -1,
	}
	var openQueueCalls atomic.Int32
	drv := newUblkSessionDriver(
		func(_ context.Context) (ublkControlChannel, error) {
			return &failingOpenQueueControl{
				partialArmTestControl: ctrl,
				failOnQID:             2,
				openQueueErr:          openQueueErr,
				openQueueCalls:        &openQueueCalls,
			}, nil
		},
		func(_ string, _ fs.FileMode) error { return nil },
		func() int32 { return 5558 },
	)

	_, err := drv.Attach(context.Background(), DeviceConfig{
		VirtualSizeBytes: 16 << 20,
		NrHWQueues:       4,
		QueueDepth:       32,
		MaxIOBufBytes:    128 << 10,
	}, func(_ context.Context, _ IORequest) int32 {
		return 0
	})
	require.ErrorIs(t, err, openQueueErr)
	require.Equal(t, int32(3), openQueueCalls.Load())
	require.Equal(t, int32(1), ctrl.cdevOpenCount.Load())
	require.Equal(t, int32(1), ctrl.cdevCloseCount.Load())
	require.Equal(t, int32(1), ctrl.delCalled.Load())
	require.Equal(t, int32(1), ctrl.ctrlClosed.Load())
	require.Len(t, ctrl.queues, 2)
	for _, q := range ctrl.queues {
		require.Equal(t, int32(1), q.closed.Load())
	}
}

type failingOpenQueueControl struct {
	*partialArmTestControl
	failOnQID      uint16
	openQueueErr   error
	openQueueCalls *atomic.Int32
}

type failingOpenQueueCdev struct {
	base           ublkCdev
	failOnQID      uint16
	openQueueErr   error
	openQueueCalls *atomic.Int32
}

func (c *failingOpenQueueControl) OpenCdev(ctx context.Context, devID uint32) (ublkCdev, error) {
	base, err := c.partialArmTestControl.OpenCdev(ctx, devID)
	if err != nil {
		return nil, err
	}
	return &failingOpenQueueCdev{
		base:           base,
		failOnQID:      c.failOnQID,
		openQueueErr:   c.openQueueErr,
		openQueueCalls: c.openQueueCalls,
	}, nil
}

func (d *failingOpenQueueCdev) OpenQueue(ctx context.Context, qid uint16, cfg DeviceConfig) (ublkQueueChannel, error) {
	d.openQueueCalls.Add(1)
	if qid == d.failOnQID {
		return nil, d.openQueueErr
	}
	return d.base.OpenQueue(ctx, qid, cfg)
}

func (d *failingOpenQueueCdev) Close() error {
	return d.base.Close()
}

func TestStep19_MultiQueueConcurrency_GivenFourQueuesAgainstRealNodeBackend_HandlesConcurrentIOAndDetachWithoutRaces(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, diskID := newTestRootFSNode(t, 30*time.Second, 32<<20)
	harness := newFakeUblkHarness()
	mgr := NewManagerWithDeps(node, func(id uuid.UUID, branch string, virt uint64, ro bool, epoch uint64) BlockBackend {
		return NewNodeBackend(node, id, branch, virt, ro, epoch)
	}, harness.driver(), nil)

	dev, err := mgr.Attach(ctx, AttachRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		NrHWQueues: 4,
	})
	require.NoError(t, err)

	devID := dev.Info().DeviceID
	harness.mu.Lock()
	devInfo := harness.devInfos[devID]
	harness.mu.Unlock()
	require.Equal(t, uint16(4), devInfo.NrHWQueues)
	require.Equal(t, uint16(32), devInfo.QueueDepth)
	require.Equal(t, uint32(128<<10), devInfo.MaxIOBufBytes)

	queues := harness.queuesFor(devID)
	require.Len(t, queues, 4)

	const (
		blockSize      = 4096
		sectorsPerBlk  = uint32(blockSize / disk.RootFSSectorSize)
		blocksPerQueue = 8
	)

	var wg sync.WaitGroup
	errCh := make(chan error, 4)

	for qid := range 4 {
		q := queues[qid]
		wg.Go(func() {
			crossOffset := uint64(qid+1)*disk.RootFSShardSize - blockSize
			crossPayload := bytes.Repeat([]byte{byte(0xA0 + qid)}, blockSize*2)
			if res := <-q.submitIO(IORequest{
				Op:          UblkIOOpWrite,
				StartSector: crossOffset / disk.RootFSSectorSize,
				NrSectors:   sectorsPerBlk * 2,
				Buf:         crossPayload,
			}); res != int32(len(crossPayload)) {
				errCh <- fmt.Errorf("q%d cross-shard write got %d", qid, res)
				return
			}

			regionBase := uint64(20<<20) + uint64(qid)*(1<<20)
			for i := range blocksPerQueue {
				off := regionBase + uint64(i)*blockSize
				payload := bytes.Repeat([]byte{byte(qid*16 + i + 1)}, blockSize)
				if res := <-q.submitIO(IORequest{
					Op:          UblkIOOpWrite,
					StartSector: off / disk.RootFSSectorSize,
					NrSectors:   sectorsPerBlk,
					Buf:         payload,
				}); res != blockSize {
					errCh <- fmt.Errorf("q%d disjoint write %d got %d", qid, i, res)
					return
				}

				sharedPayload := bytes.Repeat([]byte{byte(0x50 + qid)}, blockSize)
				if res := <-q.submitIO(IORequest{
					Op:          UblkIOOpWrite,
					StartSector: uint64(i%2) * uint64(sectorsPerBlk),
					NrSectors:   sectorsPerBlk,
					Buf:         sharedPayload,
				}); res != blockSize {
					errCh <- fmt.Errorf("q%d shared write %d got %d", qid, i, res)
					return
				}

				sharedRead := make([]byte, blockSize)
				if res := <-q.submitIO(IORequest{
					Op:          UblkIOOpRead,
					StartSector: uint64(i%2) * uint64(sectorsPerBlk),
					NrSectors:   sectorsPerBlk,
					Buf:         sharedRead,
				}); res != blockSize {
					errCh <- fmt.Errorf("q%d shared read %d got %d", qid, i, res)
					return
				}
			}

			if res := <-q.submitIO(IORequest{Op: UblkIOOpFlush}); res != 0 {
				errCh <- fmt.Errorf("q%d flush got %d", qid, res)
				return
			}

			discardOff := regionBase + uint64(blocksPerQueue-2)*blockSize
			if res := <-q.submitIO(IORequest{
				Op:          UblkIOOpDiscard,
				StartSector: discardOff / disk.RootFSSectorSize,
				NrSectors:   sectorsPerBlk,
			}); res != 0 {
				errCh <- fmt.Errorf("q%d discard got %d", qid, res)
				return
			}

			zeroOff := regionBase + uint64(blocksPerQueue-1)*blockSize
			if res := <-q.submitIO(IORequest{
				Op:          UblkIOOpWriteZeroes,
				StartSector: zeroOff / disk.RootFSSectorSize,
				NrSectors:   sectorsPerBlk,
			}); res != 0 {
				errCh <- fmt.Errorf("q%d write_zeroes got %d", qid, res)
				return
			}

			crossRead := make([]byte, len(crossPayload))
			if res := <-q.submitIO(IORequest{
				Op:          UblkIOOpRead,
				StartSector: crossOffset / disk.RootFSSectorSize,
				NrSectors:   sectorsPerBlk * 2,
				Buf:         crossRead,
			}); res != int32(len(crossPayload)) || !bytes.Equal(crossPayload, crossRead) {
				errCh <- fmt.Errorf("q%d cross-shard read mismatch res=%d", qid, res)
				return
			}

			for i := range blocksPerQueue - 2 {
				off := regionBase + uint64(i)*blockSize
				want := bytes.Repeat([]byte{byte(qid*16 + i + 1)}, blockSize)
				got := make([]byte, blockSize)
				if res := <-q.submitIO(IORequest{
					Op:          UblkIOOpRead,
					StartSector: off / disk.RootFSSectorSize,
					NrSectors:   sectorsPerBlk,
					Buf:         got,
				}); res != blockSize || !bytes.Equal(want, got) {
					errCh <- fmt.Errorf("q%d disjoint read %d mismatch res=%d", qid, i, res)
					return
				}
			}

			punched := make([]byte, blockSize*2)
			if res := <-q.submitIO(IORequest{
				Op:          UblkIOOpRead,
				StartSector: discardOff / disk.RootFSSectorSize,
				NrSectors:   sectorsPerBlk * 2,
				Buf:         punched,
			}); res != blockSize*2 || !bytes.Equal(make([]byte, blockSize*2), punched) {
				errCh <- fmt.Errorf("q%d punched read mismatch res=%d", qid, res)
				return
			}
		})
	}

	wg.Wait()
	close(errCh)
	for qErr := range errCh {
		require.NoError(t, qErr)
	}

	require.NoError(t, dev.Detach(ctx, false))
	for _, q := range queues {
		require.True(t, q.unmapped.Load())
	}

	events := harness.snapshotEvents()
	cdevOpenCount := 0
	cdevCloseCount := 0
	for _, ev := range events {
		if ev == "dev0:cdev_open" {
			cdevOpenCount++
		}
		if ev == "dev0:cdev_close" {
			cdevCloseCount++
		}
	}
	require.Equal(t, 1, cdevOpenCount)
	require.Equal(t, 1, cdevCloseCount)
	require.Less(t, indexOfEvent(events, "dev0:cdev_close"), indexOfEvent(events, "dev0:del_dev_async"))

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)

	for qid := range 4 {
		crossOffset := uint64(qid+1)*disk.RootFSShardSize - blockSize
		got := make([]byte, blockSize*2)
		n, rErr := node.ReadBlock(ctx, diskID, disk.DefaultBranchName, crossOffset, got)
		require.NoError(t, rErr)
		require.Equal(t, blockSize*2, n)
		require.Equal(t, bytes.Repeat([]byte{byte(0xA0 + qid)}, blockSize*2), got)
	}
}
