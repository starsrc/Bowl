package ext4blk

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	cowStripeCount       = 64
	cowStripeShift       = 6
	maxCommittedSegments = 16
)

type dirtyThresholdConfig struct {
	threshold int64
	fn        func()
}

var (
	_ io.ReaderAt = (*CoWDevice)(nil)
	_ io.WriterAt = (*CoWDevice)(nil)
	_ io.Closer   = (*CoWDevice)(nil)
)

type CoWDeviceOptions struct {
	DirectIO           bool
	Logger             *slog.Logger
	SlowBlockThreshold time.Duration
}

type CoWDevice struct {
	id               string
	workDir          string
	readOnly         bool
	directIO         bool
	blockSize        int64
	diskSize         int64
	base             *SharedImage
	logger           *slog.Logger
	slowThreshold    time.Duration
	stats            *ioStats
	seq              atomic.Uint64
	activeDirtyBytes atomic.Int64
	dirtyCb          atomic.Pointer[dirtyThresholdConfig]

	compactMu   sync.Mutex
	lifecycleMu sync.RWMutex
	stripes     [cowStripeCount]sync.RWMutex

	mu        sync.RWMutex
	committed []*deltaStore
	frozen    []*deltaStore
	active    *deltaStore
	closed    bool
}

type stripeRange struct {
	all    bool
	a0, a1 int
	b0, b1 int
}

func stripesForRange(off, length, blockSize int64) stripeRange {
	startLBA := uint64(off / blockSize)
	endLBA := uint64((off + length - 1) / blockSize)
	firstBucket := startLBA >> cowStripeShift
	lastBucket := endLBA >> cowStripeShift
	if lastBucket-firstBucket+1 >= cowStripeCount {
		return stripeRange{all: true}
	}
	s0 := int(firstBucket & (cowStripeCount - 1))
	s1 := int(lastBucket & (cowStripeCount - 1))
	if s0 <= s1 {
		return stripeRange{a0: s0, a1: s1 + 1}
	}
	return stripeRange{a0: 0, a1: s1 + 1, b0: s0, b1: cowStripeCount}
}

func (sr stripeRange) rlock(d *CoWDevice) {
	if sr.all {
		for i := range cowStripeCount {
			d.stripes[i].RLock()
		}
		return
	}
	for i := sr.a0; i < sr.a1; i++ {
		d.stripes[i].RLock()
	}
	for i := sr.b0; i < sr.b1; i++ {
		d.stripes[i].RLock()
	}
}

func (sr stripeRange) runlock(d *CoWDevice) {
	if sr.all {
		for i := cowStripeCount - 1; i >= 0; i-- {
			d.stripes[i].RUnlock()
		}
		return
	}
	for i := sr.b1 - 1; i >= sr.b0; i-- {
		d.stripes[i].RUnlock()
	}
	for i := sr.a1 - 1; i >= sr.a0; i-- {
		d.stripes[i].RUnlock()
	}
}

func (sr stripeRange) lock(d *CoWDevice) {
	if sr.all {
		for i := range cowStripeCount {
			d.stripes[i].Lock()
		}
		return
	}
	for i := sr.a0; i < sr.a1; i++ {
		d.stripes[i].Lock()
	}
	for i := sr.b0; i < sr.b1; i++ {
		d.stripes[i].Lock()
	}
}

func (sr stripeRange) unlock(d *CoWDevice) {
	if sr.all {
		for i := cowStripeCount - 1; i >= 0; i-- {
			d.stripes[i].Unlock()
		}
		return
	}
	for i := sr.b1 - 1; i >= sr.b0; i-- {
		d.stripes[i].Unlock()
	}
	for i := sr.a1 - 1; i >= sr.a0; i-- {
		d.stripes[i].Unlock()
	}
}

func NewCoWDevice(base *SharedImage, workDir, id string, readOnly bool, opts CoWDeviceOptions) (*CoWDevice, error) {
	if base == nil {
		return nil, fmt.Errorf("%w: base image must not be nil", ErrInvalidInput)
	}
	if !readOnly && strings.TrimSpace(workDir) == "" {
		return nil, fmt.Errorf("%w: workDir must not be empty", ErrInvalidInput)
	}
	if !readOnly {
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			return nil, fmt.Errorf("create cow work dir %s: %w", workDir, err)
		}
	}
	if id == "" {
		id = "bowl-rootfs"
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	dev := &CoWDevice{
		id:            id,
		workDir:       workDir,
		readOnly:      readOnly,
		directIO:      opts.DirectIO,
		blockSize:     int64(base.BlockSize()),
		diskSize:      base.Size(),
		base:          base,
		logger:        logger,
		slowThreshold: opts.SlowBlockThreshold,
		stats:         base.ioStats(),
	}
	if !readOnly {
		dev.active = dev.newTempDelta("active")
	}
	return dev, nil
}

func (d *CoWDevice) newTempDelta(kind string) *deltaStore {
	prefix := fmt.Sprintf("cow-%s-%d", kind, d.seq.Add(1))
	return newTempDeltaStore(d.workDir, prefix, d.blockSize, d.directIO)
}

func (d *CoWDevice) ensureActiveLocked() *deltaStore {
	if d.active == nil {
		d.active = d.newTempDelta("active")
	}
	return d.active
}

func (d *CoWDevice) Size() int64 {
	return d.diskSize
}

func (d *CoWDevice) BlockSize() uint32 {
	return uint32(d.blockSize)
}

func (d *CoWDevice) ReadOnly() bool {
	return d.readOnly
}

func (d *CoWDevice) ID() string {
	return d.id
}

func (d *CoWDevice) ActiveDirtyBytes() int64 {
	return d.activeDirtyBytes.Load()
}

func (d *CoWDevice) SetDirtyThresholdCallback(threshold int64, fn func()) {
	if threshold <= 0 || fn == nil {
		d.dirtyCb.Store(nil)
		return
	}
	d.dirtyCb.Store(&dirtyThresholdConfig{
		threshold: threshold,
		fn:        fn,
	})
}

func (d *CoWDevice) addActiveDirtyBytes(delta int64) {
	if delta <= 0 {
		return
	}
	cur := d.activeDirtyBytes.Add(delta)
	prev := cur - delta
	if cfg := d.dirtyCb.Load(); cfg != nil && cfg.threshold > 0 && prev < cfg.threshold && cur >= cfg.threshold {
		cfg.fn()
	}
}

func (d *CoWDevice) lookupSlotLocked(lba uint64, includeActive bool, maxFrozenIdx int) (*deltaStore, int64, bool) {
	if includeActive && d.active != nil {
		if slot, ok := d.active.slots[lba]; ok {
			return d.active, slot, true
		}
	}
	for i := maxFrozenIdx; i >= 0; i-- {
		if slot, ok := d.frozen[i].slots[lba]; ok {
			return d.frozen[i], slot, true
		}
	}
	for _, ds := range slices.Backward(d.committed) {
		if slot, ok := ds.slots[lba]; ok {
			return ds, slot, true
		}
	}
	return nil, 0, false
}

type readSegKind uint8

const (
	readSegBase readSegKind = iota
	readSegZero
	readSegDeltaFull
	readSegDeltaPartial
)

type readPlanSeg struct {
	kind      readSegKind
	file      *os.File
	startSlot int64
	endSlot   int64
	inBlkOff  int64
	diskOff   int64
	dstStart  int
	dstEnd    int
}

type writePlanRun struct {
	startSlot  int64
	endSlot    int64
	srcStart   int
	srcEnd     int
	blockStart int
	blockEnd   int
}

func (d *CoWDevice) readStriped(p []byte, off int64, includeActive bool, snapTarget *deltaStore) (int, error) {
	if off < 0 {
		return 0, ErrOutOfRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= d.diskSize {
		return 0, io.EOF
	}

	var eofErr error
	req := p
	if int64(len(req)) > d.diskSize-off {
		req = p[:d.diskSize-off]
		eofErr = io.EOF
	}

	d.lifecycleMu.RLock()
	defer d.lifecycleMu.RUnlock()

	sr := stripesForRange(off, int64(len(req)), d.blockSize)
	sr.rlock(d)
	defer sr.runlock(d)

	var planBuf [16]readPlanSeg
	plan, err := d.planRead(len(req), off, includeActive, snapTarget, planBuf[:0])
	if err != nil {
		return 0, err
	}
	n, err := d.executeReadPlan(req, plan)
	if err != nil {
		return n, err
	}
	return n, eofErr
}

func (d *CoWDevice) planRead(reqLen int, off int64, includeActive bool, snapTarget *deltaStore, plan []readPlanSeg) ([]readPlanSeg, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if d.closed {
		return nil, ErrClosed
	}
	maxFrozenIdx := len(d.frozen) - 1
	if snapTarget != nil {
		maxFrozenIdx = d.findFrozenIdxLocked(snapTarget)
		if maxFrozenIdx < 0 {
			return nil, ErrClosed
		}
	}

	for planned := 0; planned < reqLen; {
		curOff := off + int64(planned)
		lba := uint64(curOff / d.blockSize)
		inBlkOff := curOff % d.blockSize
		take := min(int64(reqLen-planned), d.blockSize-inBlkOff)
		dstEnd := planned + int(take)

		ds, slot, ok := d.lookupSlotLocked(lba, includeActive, maxFrozenIdx)
		switch {
		case !ok:
			if n := len(plan); n > 0 && plan[n-1].kind == readSegBase && plan[n-1].dstEnd == planned {
				plan[n-1].dstEnd = dstEnd
			} else {
				plan = append(plan, readPlanSeg{
					kind:     readSegBase,
					diskOff:  curOff,
					dstStart: planned,
					dstEnd:   dstEnd,
				})
			}
		case slot < 0:
			if n := len(plan); n > 0 && plan[n-1].kind == readSegZero && plan[n-1].dstEnd == planned {
				plan[n-1].dstEnd = dstEnd
			} else {
				plan = append(plan, readPlanSeg{
					kind:     readSegZero,
					dstStart: planned,
					dstEnd:   dstEnd,
				})
			}
		default:
			if ds.file == nil {
				return nil, fmt.Errorf("%w: delta store missing backing file", ErrInvalidFormat)
			}
			if inBlkOff == 0 && take == d.blockSize {
				if n := len(plan); n > 0 &&
					plan[n-1].kind == readSegDeltaFull &&
					plan[n-1].file == ds.file &&
					plan[n-1].endSlot == slot &&
					plan[n-1].dstEnd == planned {
					plan[n-1].endSlot = slot + 1
					plan[n-1].dstEnd = dstEnd
				} else {
					plan = append(plan, readPlanSeg{
						kind:      readSegDeltaFull,
						file:      ds.file,
						startSlot: slot,
						endSlot:   slot + 1,
						dstStart:  planned,
						dstEnd:    dstEnd,
					})
				}
			} else {
				plan = append(plan, readPlanSeg{
					kind:      readSegDeltaPartial,
					file:      ds.file,
					startSlot: slot,
					inBlkOff:  inBlkOff,
					dstStart:  planned,
					dstEnd:    dstEnd,
				})
			}
		}
		planned = dstEnd
	}
	return plan, nil
}

func (d *CoWDevice) executeReadPlan(req []byte, plan []readPlanSeg) (int, error) {
	var rmw rmwBuffer
	defer rmw.release()

	done := 0
	for _, seg := range plan {
		dst := req[seg.dstStart:seg.dstEnd]
		switch seg.kind {
		case readSegZero:
			clear(dst)
		case readSegBase:
			n, err := d.base.ReadAt(dst, seg.diskOff)
			if err != nil && !errors.Is(err, io.EOF) {
				return done + n, err
			}
			if n < len(dst) {
				clear(dst[n:])
			}
		case readSegDeltaFull:
			if err := readDeltaRange(seg.file, dst, seg.startSlot*d.blockSize, d.directIO); err != nil {
				return done, err
			}
			d.stats.addDeltaHit()
		case readSegDeltaPartial:
			buf := rmw.get(d.blockSize)
			if err := readDeltaRange(seg.file, buf, seg.startSlot*d.blockSize, d.directIO); err != nil {
				return done, err
			}
			d.stats.addDeltaHit()
			copy(dst, buf[seg.inBlkOff:seg.inBlkOff+int64(len(dst))])
		}
		done = seg.dstEnd
	}
	return done, nil
}

func (d *CoWDevice) lookupSingleBlock(lba uint64) (*os.File, int64, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if d.closed {
		return nil, 0, false, ErrClosed
	}
	ds, slot, ok := d.lookupSlotLocked(lba, true, len(d.frozen)-1)
	if !ok || slot < 0 {
		return nil, slot, ok, nil
	}
	if ds.file == nil {
		return nil, 0, false, fmt.Errorf("%w: delta store missing backing file", ErrInvalidFormat)
	}
	return ds.file, slot, true, nil
}

func (d *CoWDevice) readSingleBlock(lba uint64, dst []byte) error {
	file, slot, ok, err := d.lookupSingleBlock(lba)
	if err != nil {
		return err
	}
	if ok {
		if slot < 0 {
			clear(dst)
			return nil
		}
		return readDeltaRange(file, dst, slot*d.blockSize, d.directIO)
	}
	n, err := d.base.ReadAt(dst, int64(lba)*d.blockSize)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if n < len(dst) {
		clear(dst[n:])
	}
	return nil
}

func (d *CoWDevice) allocSingleBlockSlot(lba uint64) (*deltaStore, *os.File, int64, int64, bool, error) {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, nil, 0, 0, false, ErrClosed
	}
	active := d.ensureActiveLocked()
	if err := active.ensureFile(); err != nil {
		d.mu.Unlock()
		return nil, nil, 0, 0, false, err
	}
	prevSlot, hadPrev := active.slots[lba]
	slot := prevSlot
	var addedBytes int64
	if !hadPrev || slot < 0 {
		slot = active.nextSlot
		active.nextSlot++
		active.slots[lba] = slot
		d.stats.addCoWFault()
		addedBytes = d.blockSize
	}
	file := active.file
	d.mu.Unlock()

	if addedBytes > 0 {
		d.addActiveDirtyBytes(addedBytes)
	}
	return active, file, slot, prevSlot, hadPrev, nil
}

func (d *CoWDevice) rollbackSingleBlockSlot(active *deltaStore, lba uint64, prevSlot int64, hadPrev bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !hadPrev {
		delete(active.slots, lba)
		if active == d.active {
			d.activeDirtyBytes.Add(-d.blockSize)
		}
		return
	}
	active.slots[lba] = prevSlot
	if prevSlot < 0 && active == d.active {
		d.activeDirtyBytes.Add(-d.blockSize)
	}
}

func (d *CoWDevice) writeSingleBlock(lba uint64, data []byte) error {
	active, file, slot, prevSlot, hadPrev, err := d.allocSingleBlockSlot(lba)
	if err != nil {
		return err
	}
	if err := writeDeltaRange(file, data, slot*d.blockSize, d.directIO); err != nil {
		if !hadPrev || prevSlot < 0 {
			d.rollbackSingleBlockSlot(active, lba, prevSlot, hadPrev)
		}
		return err
	}
	return nil
}

func (d *CoWDevice) rmwPartialBlock(lba uint64, inBlkOff, length int64, rmw *rmwBuffer, update func(dst []byte)) error {
	buf := rmw.get(d.blockSize)
	if err := d.readSingleBlock(lba, buf); err != nil {
		return err
	}
	update(buf[inBlkOff : inBlkOff+length])
	return d.writeSingleBlock(lba, buf)
}

func (d *CoWDevice) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		d.stats.addReadError()
		return 0, ErrOutOfRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= d.diskSize {
		return 0, io.EOF
	}

	start := time.Now()
	n, err := d.readStriped(p, off, true, nil)
	elapsed := time.Since(start)
	d.stats.recordRead(n, err, elapsed)
	if d.slowThreshold > 0 && elapsed >= d.slowThreshold {
		d.logger.Warn("ext4blk.slow_io", "op", "read", "device_id", d.id, "offset", off, "bytes", n, "duration_ms", elapsed.Milliseconds(), "error", err)
	}
	return n, err
}

func (d *CoWDevice) WriteAt(p []byte, off int64) (int, error) {
	start := time.Now()
	n, err := d.writeAtTracked(p, off)
	elapsed := time.Since(start)
	d.stats.recordWrite(n, err, elapsed)
	if d.slowThreshold > 0 && elapsed >= d.slowThreshold {
		d.logger.Warn("ext4blk.slow_io", "op", "write", "device_id", d.id, "offset", off, "bytes", n, "duration_ms", elapsed.Milliseconds(), "error", err)
	}
	return n, err
}

func (d *CoWDevice) allocFullBlockRuns(
	startLBA uint64,
	fullCount int,
	baseOff int,
	runs []writePlanRun,
	prevSlots []int64,
) (*deltaStore, *os.File, []writePlanRun, error) {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, nil, nil, ErrClosed
	}
	active := d.ensureActiveLocked()
	if err := active.ensureFile(); err != nil {
		d.mu.Unlock()
		return nil, nil, nil, err
	}
	blockLen := int(d.blockSize)
	var addedBytes int64
	for i := range fullCount {
		lba := startLBA + uint64(i)
		slot, ok := active.slots[lba]
		if ok {
			prevSlots[i] = slot
		} else {
			prevSlots[i] = slotNotPresent
		}
		if !ok || slot < 0 {
			slot = active.nextSlot
			active.nextSlot++
			active.slots[lba] = slot
			d.stats.addCoWFault()
			addedBytes += d.blockSize
		}
		srcStart := baseOff + i*blockLen
		srcEnd := srcStart + blockLen
		if n := len(runs); n > 0 && runs[n-1].endSlot == slot {
			runs[n-1].endSlot = slot + 1
			runs[n-1].srcEnd = srcEnd
			runs[n-1].blockEnd = i + 1
		} else {
			runs = append(runs, writePlanRun{
				startSlot:  slot,
				endSlot:    slot + 1,
				srcStart:   srcStart,
				srcEnd:     srcEnd,
				blockStart: i,
				blockEnd:   i + 1,
			})
		}
	}
	file := active.file
	d.mu.Unlock()

	if addedBytes > 0 {
		d.addActiveDirtyBytes(addedBytes)
	}
	return active, file, runs, nil
}

func (d *CoWDevice) rollbackFullBlockRuns(active *deltaStore, startLBA uint64, runs []writePlanRun, prevSlots []int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var rolledBack int64
	for _, r := range runs {
		for bi := r.blockStart; bi < r.blockEnd; bi++ {
			lba := startLBA + uint64(bi)
			if prevSlots[bi] == slotNotPresent {
				delete(active.slots, lba)
				rolledBack += d.blockSize
			} else if prevSlots[bi] < 0 {
				active.slots[lba] = prevSlots[bi]
				rolledBack += d.blockSize
			}
		}
	}
	if rolledBack > 0 && active == d.active {
		d.activeDirtyBytes.Add(-rolledBack)
	}
}

func (d *CoWDevice) writeAtTracked(p []byte, off int64) (int, error) {
	if d.readOnly {
		return 0, ErrReadOnly
	}
	if off < 0 || off > d.diskSize || int64(len(p)) > d.diskSize-off {
		return 0, ErrOutOfRange
	}
	if len(p) == 0 {
		return 0, nil
	}

	d.lifecycleMu.RLock()
	defer d.lifecycleMu.RUnlock()

	sr := stripesForRange(off, int64(len(p)), d.blockSize)
	sr.lock(d)
	defer sr.unlock(d)

	var rmw rmwBuffer
	defer rmw.release()

	done := 0
	if inBlkOff := off % d.blockSize; inBlkOff != 0 || int64(len(p)) < d.blockSize {
		take := min(int64(len(p)), d.blockSize-inBlkOff)
		lba := uint64(off / d.blockSize)
		if err := d.rmwPartialBlock(lba, inBlkOff, take, &rmw, func(dst []byte) {
			copy(dst, p[:take])
		}); err != nil {
			return 0, err
		}
		done += int(take)
	}

	if rem := len(p) - done; rem >= int(d.blockSize) {
		fullCount := rem / int(d.blockSize)
		startLBA := uint64((off + int64(done)) / d.blockSize)

		var runsBuf [16]writePlanRun
		var prevBuf [256]int64
		prevSlots := prevBuf[:0]
		if fullCount <= len(prevBuf) {
			prevSlots = prevBuf[:fullCount]
		} else {
			prevSlots = make([]int64, fullCount)
		}

		active, file, runs, err := d.allocFullBlockRuns(startLBA, fullCount, done, runsBuf[:0], prevSlots)
		if err != nil {
			return done, err
		}
		for runIdx, r := range runs {
			if err := writeDeltaRange(file, p[r.srcStart:r.srcEnd], r.startSlot*d.blockSize, d.directIO); err != nil {
				d.rollbackFullBlockRuns(active, startLBA, runs[runIdx:], prevSlots)
				return done, err
			}
			done += r.srcEnd - r.srcStart
		}
	}

	if done < len(p) {
		take := int64(len(p) - done)
		lba := uint64((off + int64(done)) / d.blockSize)
		if err := d.rmwPartialBlock(lba, 0, take, &rmw, func(dst []byte) {
			copy(dst, p[done:])
		}); err != nil {
			return done, err
		}
		done += int(take)
	}

	return done, nil
}

func (d *CoWDevice) discardFullBlocks(startLBA uint64, count int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.closed {
		return ErrClosed
	}
	active := d.ensureActiveLocked()
	for i := range count {
		active.discardBlock(startLBA + uint64(i))
	}
	return nil
}

func (d *CoWDevice) Discard(off, length int64) error {
	if d.readOnly {
		return ErrReadOnly
	}
	if off < 0 || length < 0 || off > d.diskSize || length > d.diskSize-off {
		return ErrOutOfRange
	}
	if length == 0 {
		return nil
	}

	d.lifecycleMu.RLock()
	defer d.lifecycleMu.RUnlock()

	sr := stripesForRange(off, length, d.blockSize)
	sr.lock(d)
	defer sr.unlock(d)

	var rmw rmwBuffer
	defer rmw.release()

	var done int64
	if inBlkOff := off % d.blockSize; inBlkOff != 0 || length < d.blockSize {
		take := min(length, d.blockSize-inBlkOff)
		lba := uint64(off / d.blockSize)
		if err := d.rmwPartialBlock(lba, inBlkOff, take, &rmw, func(dst []byte) {
			clear(dst)
		}); err != nil {
			return err
		}
		done += take
	}

	if rem := length - done; rem >= d.blockSize {
		fullCount := rem / d.blockSize
		startLBA := uint64((off + done) / d.blockSize)
		if err := d.discardFullBlocks(startLBA, fullCount); err != nil {
			return err
		}
		done += fullCount * d.blockSize
	}

	if done < length {
		take := length - done
		lba := uint64((off + done) / d.blockSize)
		if err := d.rmwPartialBlock(lba, 0, take, &rmw, func(dst []byte) {
			clear(dst)
		}); err != nil {
			return err
		}
	}

	return nil
}

func (d *CoWDevice) collectFlushFiles(files []*os.File) ([]*os.File, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if d.closed {
		return nil, ErrClosed
	}
	if d.readOnly {
		return files, nil
	}
	if d.active != nil && d.active.file != nil {
		files = append(files, d.active.file)
	}
	for _, ds := range d.frozen {
		if ds != nil && ds.file != nil {
			files = append(files, ds.file)
		}
	}
	return files, nil
}

func (d *CoWDevice) Flush() error {
	d.lifecycleMu.RLock()
	defer d.lifecycleMu.RUnlock()

	var filesBuf [4]*os.File
	files, err := d.collectFlushFiles(filesBuf[:0])
	if err != nil {
		return err
	}
	for _, f := range files {
		if err := f.Sync(); err != nil {
			return fmt.Errorf("sync delta file %s: %w", f.Name(), err)
		}
	}
	return nil
}

func (d *CoWDevice) detachStoresOnClose() (active *deltaStore, committed, frozen []*deltaStore, alreadyClosed bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.closed {
		return nil, nil, nil, true
	}
	d.closed = true
	active = d.active
	committed = d.committed
	frozen = d.frozen
	d.active = nil
	d.committed = nil
	d.frozen = nil
	return active, committed, frozen, false
}

func (d *CoWDevice) Close() error {
	d.lifecycleMu.Lock()
	defer d.lifecycleMu.Unlock()

	active, committed, frozen, alreadyClosed := d.detachStoresOnClose()
	if alreadyClosed {
		return nil
	}

	var errs []error
	closeStore := func(ds *deltaStore) {
		if ds == nil {
			return
		}
		if err := ds.closeAndDelete(); err != nil {
			errs = append(errs, err)
		}
	}
	closeStore(active)
	for _, ds := range frozen {
		closeStore(ds)
	}
	for _, ds := range committed {
		closeStore(ds)
	}
	return errors.Join(errs...)
}
