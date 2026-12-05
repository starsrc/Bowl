package blk

import (
	"bytes"
	"context"
	"io/fs"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

func newTestBackingPool(t *testing.T, queueDepth uint16, maxIOBufBytes uint32, unmap func([]byte) error) (pool *mmapBufferPool, mem []byte) {
	t.Helper()
	slotSize := pageAlign(int(maxIOBufBytes))
	mem = make([]byte, int(queueDepth)*slotSize)
	var err error
	pool, err = newBufferPoolWithBacking(queueDepth, slotSize, mem, unmap)
	require.NoError(t, err)
	return pool, mem
}

func TestStep10_WriteIO_GivenPayloadAndTailCanary_ClearsExactNrBytesAfterWriteAndBeforeCommit(t *testing.T) {
	t.Parallel()

	const (
		queueDepth    uint16 = 2
		maxIOBufBytes uint32 = 512 << 10
		writeBytes    uint32 = 4096
		writeSectors  uint32 = 8
	)

	pool, mem := newTestBackingPool(t, queueDepth, maxIOBufBytes, nil)
	slotSize := pageAlign(int(maxIOBufBytes))
	dispatcher := newUblkQueueDispatcher(pool, queueDepth, maxIOBufBytes)

	canaryTail := bytes.Repeat([]byte{0xDE}, slotSize-int(writeBytes))
	copy(mem[writeBytes:slotSize], canaryTail)

	payload := bytes.Repeat([]byte{0xA5}, int(writeBytes))
	copy(mem[:writeBytes], payload)

	var handlerSaw []byte
	res := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:     uint32(UblkIOOpWrite),
		NrSectors:   writeSectors,
		StartSector: 0,
	}, func(_ context.Context, req IORequest) int32 {
		handlerSaw = append([]byte(nil), req.Buf...)
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(writeBytes), res)
	require.Equal(t, payload, handlerSaw)
	require.Equal(t, make([]byte, writeBytes), mem[:writeBytes])
	require.Equal(t, canaryTail, mem[writeBytes:slotSize])

	failedPayload := bytes.Repeat([]byte{0xB6}, int(writeBytes))
	copy(mem[:writeBytes], failedPayload)
	failRes := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:     uint32(UblkIOOpWrite),
		NrSectors:   writeSectors,
		StartSector: 0,
	}, func(_ context.Context, req IORequest) int32 {
		require.Equal(t, failedPayload, req.Buf)
		return -linuxENOSPC
	})
	require.Equal(t, -linuxENOSPC, failRes)
	require.Equal(t, make([]byte, writeBytes), mem[:writeBytes])
	require.Equal(t, canaryTail, mem[writeBytes:slotSize])
}

func TestStep10_ReadIO_GivenSequentialRequests_DefersZeroingUntilNextCQEWithoutKernelCopyRace(t *testing.T) {
	t.Parallel()

	const (
		queueDepth    uint16 = 2
		maxIOBufBytes uint32 = 512 << 10
		firstReadLen  uint32 = 16384
		secondReadLen uint32 = 4096
	)

	pool, mem := newTestBackingPool(t, queueDepth, maxIOBufBytes, nil)
	slotSize := pageAlign(int(maxIOBufBytes))
	dispatcher := newUblkQueueDispatcher(pool, queueDepth, maxIOBufBytes)

	canaryTail := bytes.Repeat([]byte{0xDE}, slotSize-int(firstReadLen))
	copy(mem[firstReadLen:slotSize], canaryTail)

	firstPayload := bytes.Repeat([]byte{0x5A}, int(firstReadLen))
	res1 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:     uint32(UblkIOOpRead),
		NrSectors:   firstReadLen / uint32(disk.RootFSSectorSize),
		StartSector: 0,
	}, func(_ context.Context, req IORequest) int32 {
		copy(req.Buf, firstPayload)
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(firstReadLen), res1)
	require.Equal(t, firstPayload, mem[:firstReadLen])

	tag1Payload := bytes.Repeat([]byte{0x2D}, int(secondReadLen))
	resTag1 := dispatcher.Dispatch(context.Background(), 1, ublksrvIODesc{
		OpFlags:     uint32(UblkIOOpRead),
		NrSectors:   secondReadLen / uint32(disk.RootFSSectorSize),
		StartSector: 0,
	}, func(_ context.Context, req IORequest) int32 {
		copy(req.Buf, tag1Payload)
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(secondReadLen), resTag1)
	require.Equal(t, firstPayload, mem[:firstReadLen])

	secondPayload := bytes.Repeat([]byte{0x3C}, int(secondReadLen))
	res2 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:     uint32(UblkIOOpRead),
		NrSectors:   secondReadLen / uint32(disk.RootFSSectorSize),
		StartSector: 8,
	}, func(_ context.Context, req IORequest) int32 {
		require.Equal(t, make([]byte, secondReadLen), req.Buf)
		require.Equal(t, make([]byte, firstReadLen), mem[:firstReadLen])
		require.Equal(t, canaryTail, mem[firstReadLen:slotSize])
		copy(req.Buf, secondPayload)
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(secondReadLen), res2)
	require.Equal(t, secondPayload, mem[:secondReadLen])
	require.Equal(t, make([]byte, firstReadLen-secondReadLen), mem[secondReadLen:firstReadLen])
	require.Equal(t, canaryTail, mem[firstReadLen:slotSize])
	require.Equal(t, tag1Payload, mem[slotSize:slotSize+int(secondReadLen)])
}

func TestStep10_ReadIO_GivenShortOrFailedRead_ClearsBytesBeyondReadLengthImmediately(t *testing.T) {
	t.Parallel()

	const (
		queueDepth    uint16 = 1
		maxIOBufBytes uint32 = 65536
		fullReadLen   uint32 = 16384
		reqLen        uint32 = 8192
		shortLen      uint32 = 4096
	)

	pool, mem := newTestBackingPool(t, queueDepth, maxIOBufBytes, nil)
	dispatcher := newUblkQueueDispatcher(pool, queueDepth, maxIOBufBytes)

	res1 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpRead),
		NrSectors: fullReadLen / uint32(disk.RootFSSectorSize),
	}, func(_ context.Context, req IORequest) int32 {
		copy(req.Buf, bytes.Repeat([]byte{0xAA}, len(req.Buf)))
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(fullReadLen), res1)

	shortPayload := bytes.Repeat([]byte{0xBB}, int(shortLen))
	res2 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpRead),
		NrSectors: reqLen / uint32(disk.RootFSSectorSize),
	}, func(_ context.Context, req IORequest) int32 {
		copy(req.Buf[:shortLen], shortPayload)
		copy(req.Buf[shortLen:shortLen+2048], bytes.Repeat([]byte{0xCC}, 2048))
		return int32(shortLen)
	})
	require.Equal(t, int32(shortLen), res2)
	require.Equal(t, shortPayload, mem[:shortLen])
	require.Equal(t, make([]byte, fullReadLen-shortLen), mem[shortLen:fullReadLen])

	res3 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpRead),
		NrSectors: reqLen / uint32(disk.RootFSSectorSize),
	}, func(_ context.Context, req IORequest) int32 {
		require.Equal(t, make([]byte, reqLen), req.Buf)
		copy(req.Buf[:shortLen], bytes.Repeat([]byte{0xDD}, int(shortLen)))
		return -linuxEIO
	})
	require.Equal(t, -linuxEIO, res3)
	require.Equal(t, make([]byte, fullReadLen), mem[:fullReadLen])
}

func TestStep10_ReadThenWrite_GivenSmallerAndLargerWrites_PreservesWritePayloadAndZeroesAllStaleBytes(t *testing.T) {
	t.Parallel()

	const (
		queueDepth    uint16 = 1
		maxIOBufBytes uint32 = 65536
		largeLen      uint32 = 16384
		smallLen      uint32 = 4096
	)

	pool, mem := newTestBackingPool(t, queueDepth, maxIOBufBytes, nil)
	dispatcher := newUblkQueueDispatcher(pool, queueDepth, maxIOBufBytes)

	res1 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpRead),
		NrSectors: largeLen / uint32(disk.RootFSSectorSize),
	}, func(_ context.Context, req IORequest) int32 {
		copy(req.Buf, bytes.Repeat([]byte{0xAA}, len(req.Buf)))
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(largeLen), res1)

	smallWritePayload := bytes.Repeat([]byte{0x77}, int(smallLen))
	copy(mem[:smallLen], smallWritePayload)

	var gotSmallWrite []byte
	res2 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpWrite),
		NrSectors: smallLen / uint32(disk.RootFSSectorSize),
	}, func(_ context.Context, req IORequest) int32 {
		gotSmallWrite = append([]byte(nil), req.Buf...)
		require.Equal(t, make([]byte, largeLen-smallLen), mem[smallLen:largeLen])
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(smallLen), res2)
	require.Equal(t, smallWritePayload, gotSmallWrite)
	require.Equal(t, make([]byte, largeLen), mem[:largeLen])

	res3 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpRead),
		NrSectors: smallLen / uint32(disk.RootFSSectorSize),
	}, func(_ context.Context, req IORequest) int32 {
		copy(req.Buf, bytes.Repeat([]byte{0x99}, len(req.Buf)))
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(smallLen), res3)

	largeWritePayload := bytes.Repeat([]byte{0x88}, int(largeLen))
	copy(mem[:largeLen], largeWritePayload)

	var gotLargeWrite []byte
	res4 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpWrite),
		NrSectors: largeLen / uint32(disk.RootFSSectorSize),
	}, func(_ context.Context, req IORequest) int32 {
		gotLargeWrite = append([]byte(nil), req.Buf...)
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(largeLen), res4)
	require.Equal(t, largeWritePayload, gotLargeWrite)
	require.Equal(t, make([]byte, largeLen), mem[:largeLen])
}

func TestStep10_NonDataAndAbort_GivenPriorRead_ClearsPriorReadBytes(t *testing.T) {
	t.Parallel()

	const (
		queueDepth    uint16 = 2
		maxIOBufBytes uint32 = 65536
		readLen       uint32 = 8192
	)

	pool, mem := newTestBackingPool(t, queueDepth, maxIOBufBytes, nil)
	slotSize := pageAlign(int(maxIOBufBytes))
	dispatcher := newUblkQueueDispatcher(pool, queueDepth, maxIOBufBytes)

	res1 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpRead),
		NrSectors: readLen / uint32(disk.RootFSSectorSize),
	}, func(_ context.Context, req IORequest) int32 {
		copy(req.Buf, bytes.Repeat([]byte{0xEE}, len(req.Buf)))
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(readLen), res1)

	flushRes := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags: uint32(UblkIOOpFlush),
	}, func(_ context.Context, req IORequest) int32 {
		require.Nil(t, req.Buf)
		require.Equal(t, make([]byte, readLen), mem[:readLen])
		return 0
	})
	require.Equal(t, int32(0), flushRes)

	res2 := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpRead),
		NrSectors: readLen / uint32(disk.RootFSSectorSize),
	}, func(_ context.Context, req IORequest) int32 {
		copy(req.Buf, bytes.Repeat([]byte{0xEF}, len(req.Buf)))
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(readLen), res2)

	discardRes := dispatcher.Dispatch(context.Background(), 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpDiscard),
		NrSectors: 16,
	}, func(_ context.Context, _ IORequest) int32 {
		require.Equal(t, make([]byte, readLen), mem[:readLen])
		return 0
	})
	require.Equal(t, int32(0), discardRes)

	res3 := dispatcher.Dispatch(context.Background(), 1, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpRead),
		NrSectors: readLen / uint32(disk.RootFSSectorSize),
	}, func(_ context.Context, req IORequest) int32 {
		copy(req.Buf, bytes.Repeat([]byte{0xFF}, len(req.Buf)))
		return int32(len(req.Buf))
	})
	require.Equal(t, int32(readLen), res3)

	dispatcher.AbortTag(1)
	require.Equal(t, make([]byte, readLen), mem[slotSize:slotSize+int(readLen)])
}

type pooledCloseTestQueue struct {
	pool       *mmapBufferPool
	dispatcher *ublkQueueDispatcher
	stopCh     chan struct{}
	stopOnce   sync.Once
	inFlightCh chan struct{}
	releaseCh  chan struct{}
	record     func(string)
	workerDone atomic.Bool
}

func (q *pooledCloseTestQueue) Run(ctx context.Context, onArmed func(), handler IOHandler) error {
	onArmed()
	res := q.dispatcher.Dispatch(ctx, 0, ublksrvIODesc{
		OpFlags:   uint32(UblkIOOpRead),
		NrSectors: 16,
	}, handler)
	if res < 0 {
		return ErrDetached
	}
	close(q.inFlightCh)
	select {
	case <-q.stopCh:
	case <-ctx.Done():
	}
	<-q.releaseCh
	q.workerDone.Store(true)
	q.record("worker_exited")
	return nil
}

func (q *pooledCloseTestQueue) stop() {
	q.stopOnce.Do(func() {
		close(q.stopCh)
	})
}

func (q *pooledCloseTestQueue) Close() error {
	return q.pool.Close()
}

type pooledCloseTestControl struct {
	mu           sync.Mutex
	events       []string
	queue        *pooledCloseTestQueue
	unmapCalls   atomic.Int32
	unmapAllZero atomic.Bool
}

func (c *pooledCloseTestControl) record(ev string) {
	c.mu.Lock()
	c.events = append(c.events, ev)
	c.mu.Unlock()
}

func (c *pooledCloseTestControl) snapshotEvents() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.events))
	copy(out, c.events)
	return out
}

func (c *pooledCloseTestControl) AddDev(_ context.Context, info *ublksrvCtrlDevInfo) (uint32, error) {
	info.DevID = 0
	return 0, nil
}

func (c *pooledCloseTestControl) SetParams(_ context.Context, _ uint32, _ *ublkParams) error {
	return nil
}

type pooledCloseTestCdev struct {
	ctrl *pooledCloseTestControl
}

func (d *pooledCloseTestCdev) OpenQueue(_ context.Context, _ uint16, cfg DeviceConfig) (ublkQueueChannel, error) {
	slotSize := pageAlign(int(cfg.MaxIOBufBytes))
	mem := make([]byte, int(cfg.QueueDepth)*slotSize)
	for i := range mem {
		mem[i] = 0x5E
	}
	pool, err := newBufferPoolWithBacking(cfg.QueueDepth, slotSize, mem, func(buf []byte) error {
		d.ctrl.unmapCalls.Add(1)
		allZero := true
		for _, b := range buf {
			if b != 0 {
				allZero = false
				break
			}
		}
		d.ctrl.unmapAllZero.Store(allZero)
		d.ctrl.record("pool_unmap")
		return nil
	})
	if err != nil {
		return nil, err
	}
	d.ctrl.queue = &pooledCloseTestQueue{
		pool:       pool,
		dispatcher: newUblkQueueDispatcher(pool, cfg.QueueDepth, cfg.MaxIOBufBytes),
		stopCh:     make(chan struct{}),
		inFlightCh: make(chan struct{}),
		releaseCh:  make(chan struct{}),
		record:     d.ctrl.record,
	}
	return d.ctrl.queue, nil
}

func (d *pooledCloseTestCdev) Close() error {
	return nil
}

func (c *pooledCloseTestControl) OpenCdev(_ context.Context, _ uint32) (ublkCdev, error) {
	return &pooledCloseTestCdev{ctrl: c}, nil
}

func (c *pooledCloseTestControl) StartDev(_ context.Context, _ uint32, _ int32) error {
	return nil
}

func (c *pooledCloseTestControl) StopDev(_ context.Context, _ uint32) error {
	c.record("stop_dev")
	if c.queue != nil {
		c.queue.stop()
	}
	return nil
}

func (c *pooledCloseTestControl) DelDev(_ context.Context, _ uint32) error {
	c.record("del_dev")
	return nil
}

func (c *pooledCloseTestControl) Close() error {
	return nil
}

func TestStep10_BufferPoolClose_GivenActiveSession_WipesEntirePoolAfterWorkersExitAndBeforeUnmap(t *testing.T) {
	t.Parallel()

	ctrl := &pooledCloseTestControl{}
	drv := newUblkSessionDriver(
		func(_ context.Context) (ublkControlChannel, error) {
			return ctrl, nil
		},
		func(_ string, _ fs.FileMode) error {
			return nil
		},
		func() int32 { return 9001 },
	)

	handle, err := drv.Attach(context.Background(), DeviceConfig{
		VirtualSizeBytes: 16 << 20,
		QueueDepth:       2,
		MaxIOBufBytes:    65536,
		NrHWQueues:       1,
	}, func(_ context.Context, req IORequest) int32 {
		copy(req.Buf, bytes.Repeat([]byte{0xAB}, len(req.Buf)))
		return int32(len(req.Buf))
	})
	require.NoError(t, err)

	<-ctrl.queue.inFlightCh

	stopDone := make(chan error, 1)
	go func() {
		stopDone <- handle.Stop(context.Background())
	}()

	require.Eventually(t, func() bool {
		return indexOfEvent(ctrl.snapshotEvents(), "stop_dev") >= 0
	}, 2*time.Second, 10*time.Millisecond)

	require.False(t, ctrl.queue.workerDone.Load())
	require.Equal(t, int32(0), ctrl.unmapCalls.Load())

	close(ctrl.queue.releaseCh)
	require.NoError(t, <-stopDone)

	require.Equal(t, int32(1), ctrl.unmapCalls.Load())
	require.True(t, ctrl.unmapAllZero.Load())

	events := ctrl.snapshotEvents()
	idxStop := indexOfEvent(events, "stop_dev")
	idxExit := indexOfEvent(events, "worker_exited")
	idxUnmap := indexOfEvent(events, "pool_unmap")
	idxDel := indexOfEvent(events, "del_dev")
	require.GreaterOrEqual(t, idxStop, 0)
	require.Less(t, idxStop, idxExit)
	require.Less(t, idxExit, idxUnmap)
	require.Less(t, idxUnmap, idxDel)

	require.NoError(t, ctrl.queue.pool.Close())
	require.Equal(t, int32(1), ctrl.unmapCalls.Load())
	require.Nil(t, ctrl.queue.pool.Slice(0, 4096))
}
