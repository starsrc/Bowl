package vhostblk

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

const maxBatchConcurrency = 64

type vringRunConfig struct {
	callFD    int
	qSize     uint16
	descAddr  uint64
	availAddr uint64
	usedAddr  uint64
	eventIdx  bool
	stopCh    <-chan struct{}
}

type virtQueue struct {
	index         uint32
	backend       BlockBackend
	mem           *memoryTable
	maxQueueSize  uint16
	limiter       *ioRateLimiter
	ioSem         chan struct{}
	stats         *driverStats
	logger        *slog.Logger
	slowThreshold time.Duration

	mu             sync.Mutex
	size           uint16
	descAddr       uint64
	availAddr      uint64
	usedAddr       uint64
	hasNum         bool
	hasAddr        bool
	enabled        bool
	enableExplicit bool
	features       uint64
	lastAvailIdx   uint16
	kickFD         int
	callFD         int
	errFD          int

	kickWait   *kickWaiter
	stopCh     chan struct{}
	workerDone chan struct{}
	running    bool

	reqBuf []parsedBlkReq
	resBuf []completedReq
}

func newVirtQueue(index uint32, backend BlockBackend, mem *memoryTable, maxQueueSize uint16) *virtQueue {
	return &virtQueue{
		index:        index,
		backend:      backend,
		mem:          mem,
		maxQueueSize: maxQueueSize,
		logger:       slog.New(slog.DiscardHandler),
		enabled:      true,
		kickFD:       -1,
		callFD:       -1,
		errFD:        -1,
	}
}

func (q *virtQueue) setFeatures(features uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	q.features = features
	q.syncWorkerLocked()
}

func (q *virtQueue) setProtocolFeaturesNegotiated() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.enableExplicit {
		q.stopWorkerLocked()
		q.enabled = false
	}
}

func (q *virtQueue) setNum(num uint32) error {
	if num == 0 || num > uint32(q.maxQueueSize) || num&(num-1) != 0 {
		return fmt.Errorf("%w: invalid vring num %d", ErrProtocol, num)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	q.size = uint16(num)
	q.hasNum = true
	q.syncWorkerLocked()
	return nil
}

func (q *virtQueue) setAddr(addr vhostUserVringAddr) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	q.descAddr = addr.DescUserAddr
	q.availAddr = addr.AvailUserAddr
	q.usedAddr = addr.UsedUserAddr
	q.hasAddr = true
	if q.hasNum && q.mem.count() > 0 {
		q.mem.rlock()
		_, derr := q.mem.sliceHVALocked(q.descAddr, descTableSize(q.size))
		_, aerr := q.mem.sliceHVALocked(q.availAddr, availRingSize(q.size))
		_, uerr := q.mem.sliceHVALocked(q.usedAddr, usedRingSize(q.size))
		q.mem.runlock()
		if joinErr := errors.Join(derr, aerr, uerr); joinErr != nil {
			q.hasAddr = false
			return fmt.Errorf("%w: invalid vring addresses: %v", ErrInvalidMemory, joinErr)
		}
	}
	q.syncWorkerLocked()
	return nil
}

func (q *virtQueue) setBase(base uint32) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	q.lastAvailIdx = uint16(base)
	q.syncWorkerLocked()
}

func (q *virtQueue) getBase() uint32 {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	q.enabled = false
	return uint32(q.lastAvailIdx)
}

func (q *virtQueue) setEnable(enabled bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.enableExplicit = true
	if q.enabled == enabled {
		q.syncWorkerLocked()
		return
	}
	q.stopWorkerLocked()
	q.enabled = enabled
	q.syncWorkerLocked()
}

func (q *virtQueue) setKickFD(fd int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	if q.kickFD >= 0 {
		closeFD(q.kickFD)
	}
	q.kickFD = fd
	q.syncWorkerLocked()
}

func (q *virtQueue) setCallFD(fd int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	if q.callFD >= 0 {
		closeFD(q.callFD)
	}
	q.callFD = fd
	q.syncWorkerLocked()
}

func (q *virtQueue) setErrFD(fd int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.errFD >= 0 {
		closeFD(q.errFD)
	}
	q.errFD = fd
}

func (q *virtQueue) notifyMemoryUpdated() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.syncWorkerLocked()
}

func (q *virtQueue) reset(defaultEnabled bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	closeFD(q.kickFD)
	closeFD(q.callFD)
	closeFD(q.errFD)
	q.kickFD = -1
	q.callFD = -1
	q.errFD = -1
	q.size = 0
	q.descAddr = 0
	q.availAddr = 0
	q.usedAddr = 0
	q.hasNum = false
	q.hasAddr = false
	q.enabled = defaultEnabled
	q.enableExplicit = false
	q.lastAvailIdx = 0
}

func (q *virtQueue) isRunnableLocked() bool {
	return q.enabled && q.hasNum && q.hasAddr && q.kickFD >= 0 && q.mem.count() > 0
}

func (q *virtQueue) syncWorkerLocked() {
	if !q.isRunnableLocked() {
		q.stopWorkerLocked()
		return
	}
	if q.running {
		return
	}
	waiter, err := newKickWaiter(q.kickFD)
	if err != nil {
		if q.logger != nil {
			q.logger.Error("vhostblk.kick_waiter_init_failed", "queue", q.index, "error", err)
		}
		return
	}
	done := make(chan struct{})
	stopCh := make(chan struct{})
	q.kickWait = waiter
	q.stopCh = stopCh
	q.workerDone = done
	q.running = true
	cfg := vringRunConfig{
		callFD:    q.callFD,
		qSize:     q.size,
		descAddr:  q.descAddr,
		availAddr: q.availAddr,
		usedAddr:  q.usedAddr,
		eventIdx:  (q.features & virtioFRingEventIdx) != 0,
		stopCh:    stopCh,
	}
	go q.runWorker(cfg, waiter, done)
}

func (q *virtQueue) stopWorkerLocked() {
	if !q.running {
		return
	}
	waiter := q.kickWait
	stopCh := q.stopCh
	done := q.workerDone
	q.running = false
	q.kickWait = nil
	q.stopCh = nil
	q.workerDone = nil
	if stopCh != nil {
		close(stopCh)
	}
	waiter.stop()
	q.mu.Unlock()
	<-done
	waiter.close()
	q.mu.Lock()
}

func (q *virtQueue) waitRateLimit(ops, bytes int64, stopCh <-chan struct{}) bool {
	if q.limiter == nil {
		return true
	}
	return q.limiter.wait(ops, bytes, stopCh)
}

func (q *virtQueue) runWorker(cfg vringRunConfig, waiter *kickWaiter, done chan struct{}) {
	defer close(done)
	q.drainLoop(cfg)
	for {
		kicked, stopped, err := waiter.wait()
		if err != nil && !stopped && q.logger != nil {
			q.logger.Error("vhostblk.kick_wait_failed", "queue", q.index, "error", err)
		}
		if stopped || err != nil {
			return
		}
		if kicked {
			q.drainLoop(cfg)
		}
	}
}

func (q *virtQueue) drainLoop(cfg vringRunConfig) {
	for q.drainOnce(cfg) {
	}
}

func (q *virtQueue) drainOnce(cfg vringRunConfig) bool {
	q.mem.rlock()
	defer q.mem.runlock()

	descSlice, err := q.mem.sliceHVALocked(cfg.descAddr, descTableSize(cfg.qSize))
	if err != nil {
		return false
	}
	availSlice, err := q.mem.sliceHVALocked(cfg.availAddr, availRingSize(cfg.qSize))
	if err != nil {
		return false
	}
	usedSlice, err := q.mem.sliceHVALocked(cfg.usedAddr, usedRingSize(cfg.qSize))
	if err != nil {
		return false
	}

	availIdx := readRingIdx(availSlice)
	availCount := uint16(availIdx - q.lastAvailIdx)
	if availCount == 0 {
		if cfg.eventIdx {
			writeEventIdx(usedSlice, availEventOffset(cfg.qSize), q.lastAvailIdx)
			if readRingIdx(availSlice) != q.lastAvailIdx {
				return true
			}
		}
		return false
	}
	if availCount > cfg.qSize {
		availCount = cfg.qSize
	}

	if cap(q.reqBuf) < int(availCount) {
		q.reqBuf = make([]parsedBlkReq, 0, availCount)
	} else {
		q.reqBuf = q.reqBuf[:0]
	}
	for i := range availCount {
		ringSlot := int((q.lastAvailIdx + i) % cfg.qSize)
		head := binary.LittleEndian.Uint16(availSlice[4+ringSlot*2 : 6+ringSlot*2])
		q.reqBuf = append(q.reqBuf, q.parseChain(descSlice, cfg.qSize, head))
	}
	q.lastAvailIdx += availCount

	if cap(q.resBuf) < len(q.reqBuf) {
		q.resBuf = make([]completedReq, len(q.reqBuf))
	} else {
		q.resBuf = q.resBuf[:len(q.reqBuf)]
	}
	q.executeBatch(q.reqBuf, q.resBuf, cfg.stopCh)
	clear(q.reqBuf)
	q.reqBuf = q.reqBuf[:0]

	oldUsedIdx := readRingIdx(usedSlice)
	newUsedIdx := oldUsedIdx
	for _, res := range q.resBuf {
		slot := int(newUsedIdx % cfg.qSize)
		elemOff := 4 + slot*8
		storeUint32Aligned(usedSlice[elemOff:elemOff+4], uint32(res.head))
		storeUint32Aligned(usedSlice[elemOff+4:elemOff+8], res.usedLen)
		newUsedIdx++
	}
	q.resBuf = q.resBuf[:0]
	writeRingIdx(usedSlice, newUsedIdx)

	if cfg.eventIdx {
		writeEventIdx(usedSlice, availEventOffset(cfg.qSize), q.lastAvailIdx)
	}

	if shouldNotifyGuest(availSlice, cfg.qSize, oldUsedIdx, newUsedIdx, cfg.eventIdx) && cfg.callFD >= 0 {
		_ = signalEventFD(cfg.callFD)
	}
	return readRingIdx(availSlice) != q.lastAvailIdx
}

func (q *virtQueue) acquireIOWorkers(want int) int {
	if want <= 0 {
		return 0
	}
	if q.ioSem == nil {
		return want
	}
	acquired := 0
	for acquired < want {
		select {
		case q.ioSem <- struct{}{}:
			acquired++
		default:
			return acquired
		}
	}
	return acquired
}

func (q *virtQueue) releaseIOWorker() {
	if q.ioSem != nil {
		<-q.ioSem
	}
}

func (q *virtQueue) executeBatch(reqs []parsedBlkReq, results []completedReq, stopCh <-chan struct{}) {
	start := 0
	for start < len(reqs) {
		if !reqs[start].malformed && reqs[start].header.reqType == virtioBlkTFlush {
			results[start] = q.executeRequest(&reqs[start], stopCh)
			start++
			continue
		}
		end := start + 1
		for end < len(reqs) && (reqs[end].malformed || reqs[end].header.reqType != virtioBlkTFlush) {
			end++
		}
		q.executeConcurrentRange(reqs[start:end], results[start:end], stopCh)
		start = end
	}
}

func (q *virtQueue) executeConcurrentRange(reqs []parsedBlkReq, results []completedReq, stopCh <-chan struct{}) {
	count := len(reqs)
	if count == 1 {
		results[0] = q.executeRequest(&reqs[0], stopCh)
		return
	}
	maxHelpers := min(count-1, maxBatchConcurrency-1)
	helpers := q.acquireIOWorkers(maxHelpers)
	if helpers == 0 {
		for i := range reqs {
			results[i] = q.executeRequest(&reqs[i], stopCh)
		}
		return
	}

	var next atomic.Int64
	var wg sync.WaitGroup
	run := func() {
		for {
			idx := int(next.Add(1) - 1)
			if idx >= count {
				return
			}
			results[idx] = q.executeRequest(&reqs[idx], stopCh)
		}
	}
	wg.Add(helpers)
	for range helpers {
		go func() {
			defer wg.Done()
			defer q.releaseIOWorker()
			run()
		}()
	}
	run()
	wg.Wait()
}
