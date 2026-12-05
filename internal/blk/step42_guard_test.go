package blk

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

type fakeIOSubmission struct {
	req   IORequest
	resCh chan int32
}

type fakeUblkQueue struct {
	devID       uint32
	qid         uint16
	queueDepth  uint16
	recordEvent func(string)

	ioCh     chan fakeIOSubmission
	stopCh   chan struct{}
	stopOnce sync.Once
	armed    atomic.Bool
	unmapped atomic.Bool
	inFlight atomic.Int32
	beforeIO func(IORequest)
	afterIO  func(IORequest, int32)
}

func newFakeUblkQueue(devID uint32, qid, queueDepth uint16, recordEvent func(string)) *fakeUblkQueue {
	return &fakeUblkQueue{
		devID:       devID,
		qid:         qid,
		queueDepth:  queueDepth,
		recordEvent: recordEvent,
		ioCh:        make(chan fakeIOSubmission, int(queueDepth)),
		stopCh:      make(chan struct{}),
	}
}

func (q *fakeUblkQueue) Run(ctx context.Context, onArmed func(), handler IOHandler) error {
	q.armed.Store(true)
	q.recordEvent(fmt.Sprintf("dev%d:fetch_req_armed:%d", q.devID, q.queueDepth))
	onArmed()

	var ioWG sync.WaitGroup
	for {
		select {
		case <-q.stopCh:
			ioWG.Wait()
			q.recordEvent(fmt.Sprintf("dev%d:all_tags_drained", q.devID))
			return nil
		case <-ctx.Done():
			ioWG.Wait()
			q.recordEvent(fmt.Sprintf("dev%d:all_tags_drained", q.devID))
			return nil
		case sub := <-q.ioCh:
			ioWG.Add(1)
			q.inFlight.Add(1)
			go func(s fakeIOSubmission) {
				defer ioWG.Done()
				defer q.inFlight.Add(-1)
				if q.beforeIO != nil {
					q.beforeIO(s.req)
				}
				res := handler(ctx, s.req)
				if q.afterIO != nil {
					q.afterIO(s.req, res)
				}
				s.resCh <- res
			}(sub)
		}
	}
}

func (q *fakeUblkQueue) stop() {
	q.stopOnce.Do(func() {
		close(q.stopCh)
	})
}

func (q *fakeUblkQueue) Close() error {
	q.unmapped.Store(true)
	q.recordEvent(fmt.Sprintf("dev%d:munmap", q.devID))
	return nil
}

func (q *fakeUblkQueue) submitIO(req IORequest) chan int32 {
	resCh := make(chan int32, 1)
	q.ioCh <- fakeIOSubmission{req: req, resCh: resCh}
	return resCh
}

type fakeUblkHarness struct {
	mu           sync.Mutex
	nextDevID    uint32
	events       []string
	devInfos     map[uint32]ublksrvCtrlDevInfo
	params       map[uint32]ublkParams
	chmodModes   map[string]fs.FileMode
	queues       map[uint32][]*fakeUblkQueue
	beforeIOHook func(uint32, IORequest)
}

func newFakeUblkHarness() *fakeUblkHarness {
	return &fakeUblkHarness{
		devInfos:   make(map[uint32]ublksrvCtrlDevInfo),
		params:     make(map[uint32]ublkParams),
		chmodModes: make(map[string]fs.FileMode),
		queues:     make(map[uint32][]*fakeUblkQueue),
	}
}

func (h *fakeUblkHarness) record(ev string) {
	h.mu.Lock()
	h.events = append(h.events, ev)
	h.mu.Unlock()
}

func (h *fakeUblkHarness) snapshotEvents() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, len(h.events))
	copy(out, h.events)
	return out
}

func (h *fakeUblkHarness) queueFor(devID uint32) *fakeUblkQueue {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.queues[devID]) == 0 {
		return nil
	}
	return h.queues[devID][0]
}

func (h *fakeUblkHarness) queuesFor(devID uint32) []*fakeUblkQueue {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]*fakeUblkQueue, len(h.queues[devID]))
	copy(out, h.queues[devID])
	return out
}

func (h *fakeUblkHarness) driver() Driver {
	return newUblkSessionDriver(
		func(_ context.Context) (ublkControlChannel, error) {
			return &fakeUblkControl{harness: h}, nil
		},
		func(path string, mode fs.FileMode) error {
			h.mu.Lock()
			h.chmodModes[path] = mode
			h.mu.Unlock()
			h.record(fmt.Sprintf("chmod:%s:%04o", path, mode))
			return nil
		},
		func() int32 { return 7777 },
	)
}

type fakeUblkControl struct {
	harness *fakeUblkHarness
}

func (c *fakeUblkControl) AddDev(_ context.Context, info *ublksrvCtrlDevInfo) (uint32, error) {
	c.harness.mu.Lock()
	id := c.harness.nextDevID
	c.harness.nextDevID++
	copied := *info
	c.harness.devInfos[id] = copied
	c.harness.mu.Unlock()
	info.DevID = id
	c.harness.record(fmt.Sprintf("dev%d:add_dev", id))
	return id, nil
}

func (c *fakeUblkControl) SetParams(_ context.Context, devID uint32, params *ublkParams) error {
	c.harness.mu.Lock()
	c.harness.params[devID] = *params
	c.harness.mu.Unlock()
	c.harness.record(fmt.Sprintf("dev%d:set_params", devID))
	return nil
}

type fakeUblkCdev struct {
	harness   *fakeUblkHarness
	devID     uint32
	closeOnce sync.Once
	closed    atomic.Bool
}

func (d *fakeUblkCdev) OpenQueue(_ context.Context, qid uint16, cfg DeviceConfig) (ublkQueueChannel, error) {
	q := newFakeUblkQueue(d.devID, qid, cfg.QueueDepth, d.harness.record)
	d.harness.mu.Lock()
	if d.harness.beforeIOHook != nil {
		hook := d.harness.beforeIOHook
		q.beforeIO = func(req IORequest) {
			hook(d.devID, req)
		}
	}
	d.harness.queues[d.devID] = append(d.harness.queues[d.devID], q)
	d.harness.mu.Unlock()
	return q, nil
}

func (d *fakeUblkCdev) Close() error {
	d.closeOnce.Do(func() {
		d.closed.Store(true)
		d.harness.record(fmt.Sprintf("dev%d:cdev_close", d.devID))
	})
	return nil
}

func (c *fakeUblkControl) OpenCdev(_ context.Context, devID uint32) (ublkCdev, error) {
	c.harness.record(fmt.Sprintf("dev%d:cdev_open", devID))
	return &fakeUblkCdev{
		harness: c.harness,
		devID:   devID,
	}, nil
}

func (c *fakeUblkControl) StartDev(_ context.Context, devID uint32, _ int32) error {
	c.harness.record(fmt.Sprintf("dev%d:start_dev", devID))
	return nil
}

func (c *fakeUblkControl) StopDev(_ context.Context, devID uint32) error {
	c.harness.record(fmt.Sprintf("dev%d:stop_dev", devID))
	for _, q := range c.harness.queuesFor(devID) {
		q.stop()
	}
	return nil
}

func (c *fakeUblkControl) DelDev(_ context.Context, devID uint32) error {
	c.harness.record(fmt.Sprintf("dev%d:del_dev_async", devID))
	return nil
}

func (c *fakeUblkControl) Close() error {
	return nil
}

func newTestRootFSNode(t *testing.T, leaseTTL time.Duration, virtualSize uint64) (*disk.NodeStore, uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: leaseTTL,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	info, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "rootfs-blk-test",
		MaxBytes:         64 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: virtualSize,
	})
	require.NoError(t, err)
	return node, uuid.MustParse(info.DiskID)
}

func indexOfEvent(events []string, want string) int {
	for i, ev := range events {
		if ev == want {
			return i
		}
	}
	return -1
}

func TestStep42_AttachOrdering_PreArmsFetchReqBeforeStartDevAndEnforces0600Chmod(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	node, diskID := newTestRootFSNode(t, 30*time.Second, 16<<20)
	harness := newFakeUblkHarness()
	mgr := NewManagerWithDeps(node, func(id uuid.UUID, branch string, virt uint64, ro bool, epoch uint64) BlockBackend {
		return NewNodeBackend(node, id, branch, virt, ro, epoch)
	}, harness.driver(), nil)

	dev, err := mgr.Attach(ctx, AttachRequest{
		DiskID:        diskID,
		Branch:        disk.DefaultBranchName,
		QueueDepth:    16,
		MaxIOBufBytes: 256 << 10,
	})
	require.NoError(t, err)
	info := dev.Info()
	require.Equal(t, uint32(0), info.DeviceID)
	require.Equal(t, "/dev/ublkb0", info.DevicePath)
	require.Equal(t, uint64(16<<20), info.VirtualSizeBytes)
	require.False(t, info.ReadOnly)
	require.False(t, info.Fenced)

	events := harness.snapshotEvents()
	idxAdd := indexOfEvent(events, "dev0:add_dev")
	idxSet := indexOfEvent(events, "dev0:set_params")
	idxArm := indexOfEvent(events, "dev0:fetch_req_armed:16")
	idxStart := indexOfEvent(events, "dev0:start_dev")
	idxChmod := indexOfEvent(events, "chmod:/dev/ublkb0:0600")
	require.GreaterOrEqual(t, idxAdd, 0)
	require.Less(t, idxAdd, idxSet)
	require.Less(t, idxSet, idxArm)
	require.Less(t, idxArm, idxStart)
	require.Less(t, idxStart, idxChmod)

	require.Equal(t, ^uint32(0), harness.devInfos[0].DevID)
	require.Zero(t, harness.devInfos[0].Flags&UblkFUserRecovery)
	require.NotZero(t, harness.devInfos[0].Flags&UblkFCmdIoctlEncode)
	require.Equal(t, fs.FileMode(0o600), harness.chmodModes["/dev/ublkb0"])

	require.NoError(t, mgr.Detach(ctx, info.DevicePath, uuid.Nil, false))
	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}

func TestStep42_IOPath_Cross4MiBShardWriteReadFlushDiscardAndWriteZeroes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	node, diskID := newTestRootFSNode(t, 30*time.Second, 16<<20)
	harness := newFakeUblkHarness()
	mgr := NewManagerWithDeps(node, func(id uuid.UUID, branch string, virt uint64, ro bool, epoch uint64) BlockBackend {
		return NewNodeBackend(node, id, branch, virt, ro, epoch)
	}, harness.driver(), nil)

	dev, err := mgr.Attach(ctx, AttachRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
	})
	require.NoError(t, err)
	defer func() { _ = dev.Detach(context.Background(), false) }()

	q := harness.queueFor(dev.Info().DeviceID)
	require.NotNil(t, q)

	crossOffsetBytes := disk.RootFSShardSize - 4096
	crossStartSector := crossOffsetBytes / disk.RootFSSectorSize
	payload := make([]byte, 16384)
	for i := range payload {
		payload[i] = byte((i*31 + 7) & 0xff)
	}

	writeRes := <-q.submitIO(IORequest{
		Op:          UblkIOOpWrite,
		StartSector: crossStartSector,
		NrSectors:   uint32(len(payload) / int(disk.RootFSSectorSize)),
		Buf:         payload,
	})
	require.Equal(t, int32(len(payload)), writeRes)

	flushRes := <-q.submitIO(IORequest{Op: UblkIOOpFlush})
	require.Equal(t, int32(0), flushRes)

	readBuf := make([]byte, len(payload))
	readRes := <-q.submitIO(IORequest{
		Op:          UblkIOOpRead,
		StartSector: crossStartSector,
		NrSectors:   uint32(len(readBuf) / int(disk.RootFSSectorSize)),
		Buf:         readBuf,
	})
	require.Equal(t, int32(len(payload)), readRes)
	require.Equal(t, payload, readBuf)

	discardRes := <-q.submitIO(IORequest{
		Op:          UblkIOOpDiscard,
		StartSector: crossStartSector,
		NrSectors:   16,
	})
	require.Equal(t, int32(0), discardRes)

	zeroRes := <-q.submitIO(IORequest{
		Op:          UblkIOOpWriteZeroes,
		StartSector: crossStartSector + 16,
		NrSectors:   16,
	})
	require.Equal(t, int32(0), zeroRes)

	afterPunch := make([]byte, len(payload))
	readRes2 := <-q.submitIO(IORequest{
		Op:          UblkIOOpRead,
		StartSector: crossStartSector,
		NrSectors:   uint32(len(afterPunch) / int(disk.RootFSSectorSize)),
		Buf:         afterPunch,
	})
	require.Equal(t, int32(len(payload)), readRes2)
	require.Equal(t, make([]byte, len(payload)), afterPunch)
}

func TestStep42_ReadOnly_EnforcesThreeLayersWithEROFS(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	node, diskID := newTestRootFSNode(t, 30*time.Second, 16<<20)
	harness := newFakeUblkHarness()
	mgr := NewManagerWithDeps(node, func(id uuid.UUID, branch string, virt uint64, ro bool, epoch uint64) BlockBackend {
		return NewNodeBackend(node, id, branch, virt, ro, epoch)
	}, harness.driver(), nil)

	dev, err := mgr.Attach(ctx, AttachRequest{
		DiskID:   diskID,
		Branch:   disk.DefaultBranchName,
		ReadOnly: true,
	})
	require.NoError(t, err)
	defer func() { _ = dev.Detach(context.Background(), false) }()

	require.Equal(t, UblkAttrReadOnly, harness.params[dev.Info().DeviceID].Basic.Attrs&UblkAttrReadOnly)

	q := harness.queueFor(dev.Info().DeviceID)
	require.Equal(t, -linuxEROFS, <-q.submitIO(IORequest{
		Op:          UblkIOOpWrite,
		StartSector: 0,
		NrSectors:   8,
		Buf:         bytes.Repeat([]byte{0x55}, 4096),
	}))
	require.Equal(t, -linuxEROFS, <-q.submitIO(IORequest{
		Op:          UblkIOOpDiscard,
		StartSector: 0,
		NrSectors:   8,
	}))
	require.Equal(t, -linuxEROFS, <-q.submitIO(IORequest{
		Op:          UblkIOOpWriteZeroes,
		StartSector: 0,
		NrSectors:   8,
	}))

	readBuf := make([]byte, 4096)
	require.Equal(t, int32(4096), <-q.submitIO(IORequest{
		Op:          UblkIOOpRead,
		StartSector: 0,
		NrSectors:   8,
		Buf:         readBuf,
	}))
}

func TestStep42_WorkspaceDisk_RejectedBeforeAcquiringMountLease(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	wsInfo, err := node.CreateDisk(ctx, "ws-reject-blk", 16<<20)
	require.NoError(t, err)
	wsID := uuid.MustParse(wsInfo.DiskID)

	harness := newFakeUblkHarness()
	mgr := NewManagerWithDeps(node, func(id uuid.UUID, branch string, virt uint64, ro bool, epoch uint64) BlockBackend {
		return NewNodeBackend(node, id, branch, virt, ro, epoch)
	}, harness.driver(), nil)

	_, err = mgr.Attach(ctx, AttachRequest{
		DiskID: wsID,
		Branch: disk.DefaultBranchName,
		Force:  true,
	})
	require.ErrorIs(t, err, disk.ErrDiskKindMismatch)
	require.ErrorIs(t, err, disk.ErrNotSupported)

	mounts, err := node.ListMounts(ctx, wsID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
	require.Empty(t, harness.snapshotEvents())
}

func TestStep42_EvictionFencing_FailsIOWithEIOAndTriggersAutomaticTeardown(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	node, diskID := newTestRootFSNode(t, 300*time.Millisecond, 16<<20)
	harness := newFakeUblkHarness()
	mgr := NewManagerWithDeps(node, func(id uuid.UUID, branch string, virt uint64, ro bool, epoch uint64) BlockBackend {
		return NewNodeBackend(node, id, branch, virt, ro, epoch)
	}, harness.driver(), nil)

	dev, err := mgr.Attach(ctx, AttachRequest{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		LeaseRenewInterval: 40 * time.Millisecond,
	})
	require.NoError(t, err)
	devInfo := dev.Info()
	q := harness.queueFor(devInfo.DeviceID)

	_, err = node.EvictMounts(ctx, diskID, disk.DefaultBranchName, uuid.Nil)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return dev.Fenced()
	}, 2*time.Second, 20*time.Millisecond)

	select {
	case <-dev.Wait():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for evicted device teardown")
	}

	require.Empty(t, mgr.List())
	events := harness.snapshotEvents()
	require.GreaterOrEqual(t, indexOfEvent(events, "dev0:stop_dev"), 0)
	require.GreaterOrEqual(t, indexOfEvent(events, "dev0:del_dev_async"), 0)
	require.True(t, q.unmapped.Load())

	dev2, err := mgr.Attach(ctx, AttachRequest{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		LeaseRenewInterval: 5 * time.Second,
	})
	require.NoError(t, err)
	q2 := harness.queueFor(dev2.Info().DeviceID)

	_, err = node.EvictMounts(ctx, diskID, disk.DefaultBranchName, uuid.Nil)
	require.NoError(t, err)

	res := <-q2.submitIO(IORequest{
		Op:          UblkIOOpWrite,
		StartSector: 0,
		NrSectors:   8,
		Buf:         bytes.Repeat([]byte{0x77}, 4096),
	})
	require.Equal(t, -linuxEIO, res)
	require.True(t, dev2.Fenced())

	select {
	case <-dev2.Wait():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for I/O-fenced device teardown")
	}
	require.Empty(t, mgr.List())
}

func TestStep42_ConcurrentInFlightDetachAndLIFODetachAll_DrainsBeforeMunmapAndDelDev(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	node, diskID1 := newTestRootFSNode(t, 30*time.Second, 16<<20)
	info2, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "rootfs-blk-second",
		MaxBytes:         32 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 16 << 20,
	})
	require.NoError(t, err)
	diskID2 := uuid.MustParse(info2.DiskID)

	ioStarted := make(chan struct{})
	releaseIO := make(chan struct{})
	var startOnce sync.Once

	harness := newFakeUblkHarness()
	harness.beforeIOHook = func(devID uint32, req IORequest) {
		if devID == 1 && req.Op == UblkIOOpWrite {
			startOnce.Do(func() { close(ioStarted) })
			<-releaseIO
		}
	}

	mgr := NewManagerWithDeps(node, func(id uuid.UUID, branch string, virt uint64, ro bool, epoch uint64) BlockBackend {
		return NewNodeBackend(node, id, branch, virt, ro, epoch)
	}, harness.driver(), nil)

	dev0, err := mgr.Attach(ctx, AttachRequest{DiskID: diskID1, Branch: disk.DefaultBranchName})
	require.NoError(t, err)
	dev1, err := mgr.Attach(ctx, AttachRequest{DiskID: diskID2, Branch: disk.DefaultBranchName})
	require.NoError(t, err)
	require.Equal(t, uint32(0), dev0.Info().DeviceID)
	require.Equal(t, uint32(1), dev1.Info().DeviceID)

	q1 := harness.queueFor(1)
	payload := bytes.Repeat([]byte{0xCC}, 4096)
	resCh := q1.submitIO(IORequest{
		Op:          UblkIOOpWrite,
		StartSector: 0,
		NrSectors:   8,
		Buf:         payload,
	})

	<-ioStarted

	detachDone := make(chan error, 1)
	go func() {
		detachDone <- mgr.DetachAll(ctx)
	}()

	require.Eventually(t, func() bool {
		return indexOfEvent(harness.snapshotEvents(), "dev1:stop_dev") >= 0
	}, 2*time.Second, 10*time.Millisecond)

	require.False(t, q1.unmapped.Load(), "Munmap must NOT happen while in-flight I/O tag is still active")
	require.Equal(t, -1, indexOfEvent(harness.snapshotEvents(), "dev1:del_dev_async"))

	close(releaseIO)

	require.Equal(t, int32(4096), <-resCh)
	require.NoError(t, <-detachDone)
	require.Empty(t, mgr.List())

	events := harness.snapshotEvents()
	idxStop1 := indexOfEvent(events, "dev1:stop_dev")
	idxDrain1 := indexOfEvent(events, "dev1:all_tags_drained")
	idxMunmap1 := indexOfEvent(events, "dev1:munmap")
	idxDel1 := indexOfEvent(events, "dev1:del_dev_async")
	idxStop0 := indexOfEvent(events, "dev0:stop_dev")
	idxDrain0 := indexOfEvent(events, "dev0:all_tags_drained")
	idxMunmap0 := indexOfEvent(events, "dev0:munmap")
	idxDel0 := indexOfEvent(events, "dev0:del_dev_async")

	require.Less(t, idxStop1, idxDrain1)
	require.Less(t, idxDrain1, idxMunmap1)
	require.Less(t, idxMunmap1, idxDel1)
	require.Less(t, idxDel1, idxStop0, "DetachAll must detach devices in strict LIFO reverse-attach order")
	require.Less(t, idxStop0, idxDrain0)
	require.Less(t, idxDrain0, idxMunmap0)
	require.Less(t, idxMunmap0, idxDel0)

	verifyBuf := make([]byte, 4096)
	_, err = node.ReadBlock(ctx, diskID2, disk.DefaultBranchName, 0, verifyBuf)
	require.NoError(t, err)
	require.Equal(t, payload, verifyBuf)
}

func TestStep42_LeaseAutoRenewal_ExtendsMountLeaseAndReleasesOnDetachByID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	node, diskID := newTestRootFSNode(t, 300*time.Millisecond, 16<<20)
	harness := newFakeUblkHarness()
	mgr := NewManagerWithDeps(node, func(id uuid.UUID, branch string, virt uint64, ro bool, epoch uint64) BlockBackend {
		return NewNodeBackend(node, id, branch, virt, ro, epoch)
	}, harness.driver(), nil)

	dev, err := mgr.Attach(ctx, AttachRequest{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		LeaseRenewInterval: 40 * time.Millisecond,
	})
	require.NoError(t, err)

	mountsBefore, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Len(t, mountsBefore, 1)
	firstExpiry := mountsBefore[0].ExpiresAt

	require.Eventually(t, func() bool {
		cur, lErr := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
		return lErr == nil && len(cur) == 1 && cur[0].ExpiresAt > firstExpiry
	}, 2*time.Second, 20*time.Millisecond)

	require.False(t, dev.Fenced())
	require.NoError(t, mgr.Detach(ctx, "", dev.Info().MountID, false))
	require.ErrorIs(t, mgr.Detach(ctx, "", dev.Info().MountID, false), ErrDeviceNotFound)

	mountsAfter, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mountsAfter)
}
