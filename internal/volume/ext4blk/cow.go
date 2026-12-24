package ext4blk

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

const (
	cowStripeCount     = 64
	cowStripeShift     = 6
	directIOAlign      = 4096
	directIOBounceSize = 1 << 20
	slotNotPresent     = -2
)

var (
	rmwBufPool = sync.Pool{
		New: func() any {
			b := allocAligned4K(directIOAlign)
			return &b
		},
	}
	bounceBufPool = sync.Pool{
		New: func() any {
			b := allocAligned4K(directIOBounceSize)
			return &b
		},
	}
)

func isAligned4K(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	return (uintptr(unsafe.Pointer(&b[0])) & (directIOAlign - 1)) == 0
}

func allocAligned4K(size int) []byte {
	if size <= 0 {
		return nil
	}
	raw := make([]byte, size+directIOAlign)
	rem := int(uintptr(unsafe.Pointer(&raw[0])) & (directIOAlign - 1))
	off := 0
	if rem != 0 {
		off = directIOAlign - rem
	}
	return raw[off : off+size : off+size]
}

func acquireRMWBuf(blockSize int64) (*[]byte, []byte) {
	if blockSize == directIOAlign {
		ptr := rmwBufPool.Get().(*[]byte)
		return ptr, *ptr
	}
	return nil, allocAligned4K(int(blockSize))
}

func readDeltaRange(f *os.File, dst []byte, off int64, directIO bool) error {
	if len(dst) == 0 {
		return nil
	}
	if !directIO || isAligned4K(dst) {
		n, err := f.ReadAt(dst, off)
		if err != nil {
			return err
		}
		if n != len(dst) {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	if len(dst) <= directIOAlign {
		ptr := rmwBufPool.Get().(*[]byte)
		defer rmwBufPool.Put(ptr)
		buf := (*ptr)[:len(dst)]
		n, err := f.ReadAt(buf, off)
		if err != nil {
			return err
		}
		if n != len(dst) {
			return io.ErrUnexpectedEOF
		}
		copy(dst, buf)
		return nil
	}
	ptr := bounceBufPool.Get().(*[]byte)
	defer bounceBufPool.Put(ptr)
	bounce := *ptr
	for done := 0; done < len(dst); {
		chunk := min(len(dst)-done, len(bounce))
		n, err := f.ReadAt(bounce[:chunk], off+int64(done))
		if err != nil {
			return err
		}
		if n != chunk {
			return io.ErrUnexpectedEOF
		}
		copy(dst[done:done+chunk], bounce[:chunk])
		done += chunk
	}
	return nil
}

func writeDeltaRange(f *os.File, src []byte, off int64, directIO bool) error {
	if len(src) == 0 {
		return nil
	}
	if !directIO || isAligned4K(src) {
		n, err := f.WriteAt(src, off)
		if err != nil {
			return err
		}
		if n != len(src) {
			return io.ErrShortWrite
		}
		return nil
	}
	if len(src) <= directIOAlign {
		ptr := rmwBufPool.Get().(*[]byte)
		defer rmwBufPool.Put(ptr)
		buf := (*ptr)[:len(src)]
		copy(buf, src)
		n, err := f.WriteAt(buf, off)
		if err != nil {
			return err
		}
		if n != len(src) {
			return io.ErrShortWrite
		}
		return nil
	}
	ptr := bounceBufPool.Get().(*[]byte)
	defer bounceBufPool.Put(ptr)
	bounce := *ptr
	for done := 0; done < len(src); {
		chunk := min(len(src)-done, len(bounce))
		copy(bounce[:chunk], src[done:done+chunk])
		n, err := f.WriteAt(bounce[:chunk], off+int64(done))
		if err != nil {
			return err
		}
		if n != chunk {
			return io.ErrShortWrite
		}
		done += chunk
	}
	return nil
}

type deltaStore struct {
	workDir   string
	prefix    string
	directIO  bool
	blockSize int64

	path     string
	file     *os.File
	slots    map[uint64]int64
	nextSlot int64
}

func newTempDeltaStore(workDir, prefix string, blockSize int64, directIO bool) *deltaStore {
	return &deltaStore{
		workDir:   workDir,
		prefix:    prefix,
		directIO:  directIO,
		blockSize: blockSize,
		slots:     make(map[uint64]int64),
	}
}

func (d *deltaStore) ensureFile() error {
	if d.file != nil {
		return nil
	}
	f, err := createTempDeltaFile(d.workDir, d.prefix, d.directIO)
	if err != nil {
		return err
	}
	d.file = f
	d.path = f.Name()
	return nil
}

func (d *deltaStore) writeBlock(lba uint64, data []byte) error {
	if err := d.ensureFile(); err != nil {
		return err
	}
	slot, ok := d.slots[lba]
	if !ok || slot < 0 {
		slot = d.nextSlot
		d.nextSlot++
		d.slots[lba] = slot
	}
	return writeDeltaRange(d.file, data, slot*d.blockSize, d.directIO)
}

func (d *deltaStore) discardBlock(lba uint64) {
	d.slots[lba] = -1
}

func (d *deltaStore) readBlock(lba uint64, dst []byte) (found bool, err error) {
	slot, ok := d.slots[lba]
	if !ok {
		return false, nil
	}
	if slot < 0 {
		clear(dst)
		return true, nil
	}
	if d.file == nil {
		return false, fmt.Errorf("%w: delta store missing backing file", ErrInvalidFormat)
	}
	if err := readDeltaRange(d.file, dst, slot*d.blockSize, d.directIO); err != nil {
		return false, err
	}
	return true, nil
}

func (d *deltaStore) hasBlock(lba uint64) bool {
	_, ok := d.slots[lba]
	return ok
}

func (d *deltaStore) closeAndDelete() error {
	var firstErr error
	if d.file != nil {
		if err := d.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		d.file = nil
	}
	if d.path != "" {
		if err := os.Remove(d.path); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
		d.path = ""
	}
	d.slots = nil
	return firstErr
}

func mergeDeltaStore(dst, src *deltaStore, overwrite bool) error {
	if src == nil || len(src.slots) == 0 {
		return nil
	}
	type copyItem struct {
		lba     uint64
		srcSlot int64
	}
	items := make([]copyItem, 0, len(src.slots))
	for lba, slot := range src.slots {
		if !overwrite && dst.hasBlock(lba) {
			continue
		}
		if slot < 0 {
			dst.discardBlock(lba)
			continue
		}
		items = append(items, copyItem{lba: lba, srcSlot: slot})
	}
	if len(items) == 0 {
		return nil
	}
	if src.file == nil {
		return fmt.Errorf("%w: delta store missing backing file", ErrInvalidFormat)
	}
	if err := dst.ensureFile(); err != nil {
		return err
	}

	slices.SortFunc(items, func(a, b copyItem) int {
		return cmp.Compare(a.srcSlot, b.srcSlot)
	})

	bs := dst.blockSize
	maxBatchBlocks := max(1, int(directIOBounceSize/bs))
	batchBytes := maxBatchBlocks * int(bs)
	readBuf := allocAligned4K(batchBytes)
	var stageBuf []byte

	for i := 0; i < len(items); {
		runEnd := i + 1
		for runEnd < len(items) &&
			runEnd-i < maxBatchBlocks &&
			items[runEnd].srcSlot == items[runEnd-1].srcSlot+1 {
			runEnd++
		}
		run := items[i:runEnd]
		runBytes := len(run) * int(bs)
		if err := readDeltaRange(src.file, readBuf[:runBytes], run[0].srcSlot*bs, src.directIO); err != nil {
			return err
		}

		allNew := true
		for _, it := range run {
			if oldSlot, ok := dst.slots[it.lba]; ok && oldSlot >= 0 {
				allNew = false
				break
			}
		}
		if allNew {
			dstStart := dst.nextSlot
			if err := writeDeltaRange(dst.file, readBuf[:runBytes], dstStart*bs, dst.directIO); err != nil {
				return err
			}
			dst.nextSlot += int64(len(run))
			for k, it := range run {
				dst.slots[it.lba] = dstStart + int64(k)
			}
			i = runEnd
			continue
		}

		if stageBuf == nil {
			stageBuf = allocAligned4K(batchBytes)
		}
		type existWrite struct {
			dstSlot int64
			srcIdx  int
		}
		appendLBAs := make([]uint64, 0, len(run))
		var existing []existWrite
		for k, it := range run {
			if oldSlot, ok := dst.slots[it.lba]; ok && oldSlot >= 0 {
				existing = append(existing, existWrite{dstSlot: oldSlot, srcIdx: k})
			} else {
				dstOff := len(appendLBAs) * int(bs)
				copy(stageBuf[dstOff:dstOff+int(bs)], readBuf[k*int(bs):(k+1)*int(bs)])
				appendLBAs = append(appendLBAs, it.lba)
			}
		}
		if len(appendLBAs) > 0 {
			dstStart := dst.nextSlot
			if err := writeDeltaRange(dst.file, stageBuf[:len(appendLBAs)*int(bs)], dstStart*bs, dst.directIO); err != nil {
				return err
			}
			dst.nextSlot += int64(len(appendLBAs))
			for k, lba := range appendLBAs {
				dst.slots[lba] = dstStart + int64(k)
			}
		}
		if len(existing) > 0 {
			slices.SortFunc(existing, func(a, b existWrite) int {
				return cmp.Compare(a.dstSlot, b.dstSlot)
			})
			for j := 0; j < len(existing); {
				wEnd := j + 1
				for wEnd < len(existing) &&
					wEnd-j < maxBatchBlocks &&
					existing[wEnd].dstSlot == existing[wEnd-1].dstSlot+1 {
					wEnd++
				}
				wLen := wEnd - j
				for k := 0; k < wLen; k++ {
					srcOff := existing[j+k].srcIdx * int(bs)
					dstOff := k * int(bs)
					copy(stageBuf[dstOff:dstOff+int(bs)], readBuf[srcOff:srcOff+int(bs)])
				}
				if err := writeDeltaRange(dst.file, stageBuf[:wLen*int(bs)], existing[j].dstSlot*bs, dst.directIO); err != nil {
					return err
				}
				j = wEnd
			}
		}
		i = runEnd
	}
	return nil
}

func mergeDeltaFallback(receiver, src *deltaStore) error {
	return mergeDeltaStore(receiver, src, false)
}

type CoWDeviceOptions struct {
	DirectIO           bool
	Logger             *slog.Logger
	SlowBlockThreshold time.Duration
	Stats              *IOStats
}

type CoWDevice struct {
	id            string
	workDir       string
	readOnly      bool
	directIO      bool
	blockSize     int64
	diskSize      int64
	base          *SharedImage
	logger        *slog.Logger
	slowThreshold time.Duration
	stats         *IOStats
	seq           atomic.Uint64

	lifecycleMu sync.RWMutex
	stripes     [cowStripeCount]sync.RWMutex

	mu        sync.RWMutex
	committed *deltaStore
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
		return stripeRange{a0: s0, a1: s1, b0: 1, b1: 0}
	}
	return stripeRange{a0: 0, a1: s1, b0: s0, b1: cowStripeCount - 1}
}

func (sr stripeRange) rlock(d *CoWDevice) {
	if sr.all {
		for i := range cowStripeCount {
			d.stripes[i].RLock()
		}
		return
	}
	for i := sr.a0; i <= sr.a1; i++ {
		d.stripes[i].RLock()
	}
	for i := sr.b0; i <= sr.b1; i++ {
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
	for i := sr.b1; i >= sr.b0; i-- {
		d.stripes[i].RUnlock()
	}
	for i := sr.a1; i >= sr.a0; i-- {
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
	for i := sr.a0; i <= sr.a1; i++ {
		d.stripes[i].Lock()
	}
	for i := sr.b0; i <= sr.b1; i++ {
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
	for i := sr.b1; i >= sr.b0; i-- {
		d.stripes[i].Unlock()
	}
	for i := sr.a1; i >= sr.a0; i-- {
		d.stripes[i].Unlock()
	}
}

func NewCoWDevice(base *SharedImage, workDir, id string, readOnly bool) (*CoWDevice, error) {
	return NewCoWDeviceWithOptions(base, workDir, id, readOnly, CoWDeviceOptions{})
}

func NewCoWDeviceWithOptions(base *SharedImage, workDir, id string, readOnly bool, opts CoWDeviceOptions) (*CoWDevice, error) {
	if base == nil {
		return nil, fmt.Errorf("%w: base image must not be nil", ErrInvalidInput)
	}
	if !readOnly && strings.TrimSpace(workDir) == "" {
		return nil, fmt.Errorf("%w: workDir must not be empty", ErrInvalidInput)
	}
	if !readOnly {
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			return nil, err
		}
	}
	if id == "" {
		id = "bowl-rootfs"
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	stats := opts.Stats
	if stats == nil && base.cache != nil {
		stats = &base.cache.ioStats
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
		stats:         stats,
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
	if d.committed != nil {
		if slot, ok := d.committed.slots[lba]; ok {
			return d.committed, slot, true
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

func (d *CoWDevice) readRangeStriped(p []byte, off int64, includeActive bool, snapTarget *deltaStore) (int, error) {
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

	var planBuf [16]readPlanSeg
	plan := planBuf[:0]

	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return 0, ErrClosed
	}
	maxFrozenIdx := len(d.frozen) - 1
	if snapTarget != nil {
		maxFrozenIdx = d.findFrozenIdxLocked(snapTarget)
		if maxFrozenIdx < 0 {
			d.mu.RUnlock()
			return 0, ErrClosed
		}
	}

	planned := 0
	for planned < len(req) {
		curOff := off + int64(planned)
		lba := uint64(curOff / d.blockSize)
		inBlkOff := curOff % d.blockSize
		take := min(int64(len(req)-planned), d.blockSize-inBlkOff)
		dstEnd := planned + int(take)

		ds, slot, ok := d.lookupSlotLocked(lba, includeActive, maxFrozenIdx)
		if !ok {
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
		} else if slot < 0 {
			if n := len(plan); n > 0 && plan[n-1].kind == readSegZero && plan[n-1].dstEnd == planned {
				plan[n-1].dstEnd = dstEnd
			} else {
				plan = append(plan, readPlanSeg{
					kind:     readSegZero,
					dstStart: planned,
					dstEnd:   dstEnd,
				})
			}
		} else {
			if ds.file == nil {
				d.mu.RUnlock()
				return 0, fmt.Errorf("%w: delta store missing backing file", ErrInvalidFormat)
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
	d.mu.RUnlock()

	var (
		rmwPtr *[]byte
		rmwBuf []byte
	)
	defer func() {
		if rmwPtr != nil {
			rmwBufPool.Put(rmwPtr)
		}
	}()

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
			if d.stats != nil {
				d.stats.readDeltaHitOps.Add(1)
			}
		case readSegDeltaPartial:
			if rmwBuf == nil {
				rmwPtr, rmwBuf = acquireRMWBuf(d.blockSize)
			}
			if err := readDeltaRange(seg.file, rmwBuf, seg.startSlot*d.blockSize, d.directIO); err != nil {
				return done, err
			}
			if d.stats != nil {
				d.stats.readDeltaHitOps.Add(1)
			}
			copy(dst, rmwBuf[seg.inBlkOff:seg.inBlkOff+int64(len(dst))])
		}
		done = seg.dstEnd
	}
	return done, eofErr
}

func (d *CoWDevice) readSingleBlockOutsideMu(lba uint64, dst []byte) error {
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return ErrClosed
	}
	ds, slot, ok := d.lookupSlotLocked(lba, true, len(d.frozen)-1)
	var file *os.File
	if ok && slot >= 0 {
		if ds.file == nil {
			d.mu.RUnlock()
			return fmt.Errorf("%w: delta store missing backing file", ErrInvalidFormat)
		}
		file = ds.file
	}
	d.mu.RUnlock()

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

func (d *CoWDevice) writeSingleBlockOutsideMu(lba uint64, data []byte) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	if d.active == nil {
		d.active = d.newTempDelta("active")
	}
	if err := d.active.ensureFile(); err != nil {
		d.mu.Unlock()
		return err
	}
	active := d.active
	prevSlot, hadPrev := active.slots[lba]
	slot := prevSlot
	if !hadPrev || slot < 0 {
		slot = active.nextSlot
		active.nextSlot++
		active.slots[lba] = slot
		if d.stats != nil {
			d.stats.cowFaults.Add(1)
		}
	}
	file := active.file
	d.mu.Unlock()

	if err := writeDeltaRange(file, data, slot*d.blockSize, d.directIO); err != nil {
		if !hadPrev || prevSlot < 0 {
			d.mu.Lock()
			if !hadPrev {
				delete(active.slots, lba)
			} else {
				active.slots[lba] = prevSlot
			}
			d.mu.Unlock()
		}
		return err
	}
	return nil
}

func (d *CoWDevice) ReadAt(p []byte, off int64) (int, error) {
	start := time.Now()
	if off < 0 {
		if d.stats != nil {
			d.stats.readErrors.Add(1)
		}
		return 0, ErrOutOfRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= d.diskSize {
		return 0, io.EOF
	}
	clampLen := min(int64(len(p)), d.diskSize-off)

	d.lifecycleMu.RLock()
	defer d.lifecycleMu.RUnlock()

	sr := stripesForRange(off, clampLen, d.blockSize)
	sr.rlock(d)
	defer sr.runlock(d)

	n, err := d.readRangeStriped(p, off, true, nil)
	elapsed := time.Since(start)
	if d.stats != nil {
		if n > 0 {
			d.stats.readBytes.Add(int64(n))
		}
		if err != nil && !errors.Is(err, io.EOF) {
			d.stats.readErrors.Add(1)
		} else {
			d.stats.readDur.observe(elapsed)
		}
	}
	if d.slowThreshold > 0 && elapsed >= d.slowThreshold {
		d.logger.Warn("ext4blk.slow_io", "op", "read", "device_id", d.id, "offset", off, "bytes", n, "duration_ms", elapsed.Milliseconds(), "error", err)
	}
	return n, err
}

func (d *CoWDevice) WriteAt(p []byte, off int64) (int, error) {
	start := time.Now()
	n, err := d.writeAtTracked(p, off)
	elapsed := time.Since(start)
	if d.stats != nil {
		if n > 0 {
			d.stats.writeBytes.Add(int64(n))
		}
		if err != nil {
			d.stats.writeErrors.Add(1)
		} else {
			d.stats.writeOps.Add(1)
			d.stats.writeDur.observe(elapsed)
		}
	}
	if d.slowThreshold > 0 && elapsed >= d.slowThreshold {
		d.logger.Warn("ext4blk.slow_io", "op", "write", "device_id", d.id, "offset", off, "bytes", n, "duration_ms", elapsed.Milliseconds(), "error", err)
	}
	return n, err
}

func (d *CoWDevice) writeAtTracked(p []byte, off int64) (int, error) {
	if d.readOnly {
		return 0, ErrReadOnly
	}
	if off < 0 || off+int64(len(p)) > d.diskSize {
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

	var (
		rmwPtr *[]byte
		rmwBuf []byte
	)
	getRMW := func() []byte {
		if rmwBuf == nil {
			rmwPtr, rmwBuf = acquireRMWBuf(d.blockSize)
		}
		return rmwBuf
	}
	defer func() {
		if rmwPtr != nil {
			rmwBufPool.Put(rmwPtr)
		}
	}()

	done := 0

	if inBlkOff := off % d.blockSize; inBlkOff != 0 || int64(len(p)) < d.blockSize {
		take := min(int64(len(p)), d.blockSize-inBlkOff)
		lba := uint64(off / d.blockSize)
		buf := getRMW()
		if err := d.readSingleBlockOutsideMu(lba, buf); err != nil {
			return 0, err
		}
		copy(buf[inBlkOff:inBlkOff+take], p[:take])
		if err := d.writeSingleBlockOutsideMu(lba, buf); err != nil {
			return 0, err
		}
		done += int(take)
	}

	if rem := len(p) - done; rem >= int(d.blockSize) {
		fullCount := rem / int(d.blockSize)
		startLBA := uint64((off + int64(done)) / d.blockSize)

		var runsBuf [16]writePlanRun
		runs := runsBuf[:0]

		var prevBuf [256]int64
		var prevSlots []int64
		if fullCount <= len(prevBuf) {
			prevSlots = prevBuf[:fullCount]
		} else {
			prevSlots = make([]int64, fullCount)
		}

		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return done, ErrClosed
		}
		if d.active == nil {
			d.active = d.newTempDelta("active")
		}
		if err := d.active.ensureFile(); err != nil {
			d.mu.Unlock()
			return done, err
		}
		active := d.active
		file := active.file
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
				if d.stats != nil {
					d.stats.cowFaults.Add(1)
				}
			}
			srcStart := done + i*int(d.blockSize)
			srcEnd := srcStart + int(d.blockSize)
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
		d.mu.Unlock()

		for runIdx, r := range runs {
			if err := writeDeltaRange(file, p[r.srcStart:r.srcEnd], r.startSlot*d.blockSize, d.directIO); err != nil {
				d.mu.Lock()
				for j := runIdx; j < len(runs); j++ {
					for bi := runs[j].blockStart; bi < runs[j].blockEnd; bi++ {
						lba := startLBA + uint64(bi)
						if prevSlots[bi] == slotNotPresent {
							delete(active.slots, lba)
						} else if prevSlots[bi] < 0 {
							active.slots[lba] = prevSlots[bi]
						}
					}
				}
				d.mu.Unlock()
				return done, err
			}
			done += r.srcEnd - r.srcStart
		}
	}

	if done < len(p) {
		take := int64(len(p) - done)
		lba := uint64((off + int64(done)) / d.blockSize)
		buf := getRMW()
		if err := d.readSingleBlockOutsideMu(lba, buf); err != nil {
			return done, err
		}
		copy(buf[:take], p[done:])
		if err := d.writeSingleBlockOutsideMu(lba, buf); err != nil {
			return done, err
		}
		done += int(take)
	}

	return done, nil
}

func (d *CoWDevice) Discard(off, length int64) error {
	if d.readOnly {
		return ErrReadOnly
	}
	if off < 0 || length < 0 || off+length > d.diskSize {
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

	var (
		rmwPtr *[]byte
		rmwBuf []byte
	)
	getRMW := func() []byte {
		if rmwBuf == nil {
			rmwPtr, rmwBuf = acquireRMWBuf(d.blockSize)
		}
		return rmwBuf
	}
	defer func() {
		if rmwPtr != nil {
			rmwBufPool.Put(rmwPtr)
		}
	}()

	var done int64

	if inBlkOff := off % d.blockSize; inBlkOff != 0 || length < d.blockSize {
		take := min(length, d.blockSize-inBlkOff)
		lba := uint64(off / d.blockSize)
		buf := getRMW()
		if err := d.readSingleBlockOutsideMu(lba, buf); err != nil {
			return err
		}
		clear(buf[inBlkOff : inBlkOff+take])
		if err := d.writeSingleBlockOutsideMu(lba, buf); err != nil {
			return err
		}
		done += take
	}

	if rem := length - done; rem >= d.blockSize {
		fullCount := rem / d.blockSize
		startLBA := uint64((off + done) / d.blockSize)
		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return ErrClosed
		}
		if d.active == nil {
			d.active = d.newTempDelta("active")
		}
		for i := range fullCount {
			d.active.discardBlock(startLBA + uint64(i))
		}
		d.mu.Unlock()
		done += fullCount * d.blockSize
	}

	if done < length {
		take := length - done
		lba := uint64((off + done) / d.blockSize)
		buf := getRMW()
		if err := d.readSingleBlockOutsideMu(lba, buf); err != nil {
			return err
		}
		clear(buf[:take])
		if err := d.writeSingleBlockOutsideMu(lba, buf); err != nil {
			return err
		}
	}

	return nil
}

func (d *CoWDevice) Flush() error {
	d.lifecycleMu.RLock()
	defer d.lifecycleMu.RUnlock()

	var filesBuf [4]*os.File
	files := filesBuf[:0]

	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return ErrClosed
	}
	if !d.readOnly {
		if d.active != nil && d.active.file != nil {
			files = append(files, d.active.file)
		}
		for _, f := range d.frozen {
			if f != nil && f.file != nil {
				files = append(files, f.file)
			}
		}
	}
	d.mu.RUnlock()

	for _, f := range files {
		if err := f.Sync(); err != nil {
			return err
		}
	}
	return nil
}

type LBARun struct {
	StartLBA uint64
	Count    uint64
}

type FrozenSnapshot struct {
	dev    *CoWDevice
	target *deltaStore
}

func (d *CoWDevice) Snapshot() (*FrozenSnapshot, error) {
	if d.readOnly {
		return nil, ErrReadOnly
	}
	d.lifecycleMu.RLock()
	defer d.lifecycleMu.RUnlock()

	for i := range cowStripeCount {
		d.stripes[i].Lock()
	}
	defer func() {
		for i := cowStripeCount - 1; i >= 0; i-- {
			d.stripes[i].Unlock()
		}
	}()

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, ErrClosed
	}
	if d.active == nil {
		d.active = d.newTempDelta("active")
	}
	snapTarget := d.active
	d.frozen = append(d.frozen, snapTarget)
	d.active = d.newTempDelta("active")
	return &FrozenSnapshot{
		dev:    d,
		target: snapTarget,
	}, nil
}

func (d *CoWDevice) findFrozenIdxLocked(target *deltaStore) int {
	for i, f := range d.frozen {
		if f == target {
			return i
		}
	}
	return -1
}

func (d *CoWDevice) CommitSnapshot(snap *FrozenSnapshot) error {
	if snap == nil || snap.dev != d || snap.target == nil {
		return fmt.Errorf("%w: invalid snapshot", ErrInvalidInput)
	}
	d.lifecycleMu.Lock()
	defer d.lifecycleMu.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	idx := d.findFrozenIdxLocked(snap.target)
	if idx < 0 {
		return fmt.Errorf("%w: snapshot not active", ErrInvalidInput)
	}

	adoptedIdx := -1
	for i := 0; i <= idx; i++ {
		layerDelta := d.frozen[i]
		if len(layerDelta.slots) == 0 {
			continue
		}
		if d.committed == nil || len(d.committed.slots) == 0 {
			if d.committed != nil {
				_ = d.committed.closeAndDelete()
			}
			d.committed = layerDelta
			adoptedIdx = i
			continue
		}
		if err := mergeDeltaStore(d.committed, layerDelta, true); err != nil {
			return err
		}
	}

	for i := 0; i <= idx; i++ {
		if i == adoptedIdx {
			continue
		}
		_ = d.frozen[i].closeAndDelete()
	}
	d.frozen = d.frozen[idx+1:]
	return nil
}

func (d *CoWDevice) AbortSnapshot(snap *FrozenSnapshot) error {
	if snap == nil || snap.dev != d || snap.target == nil {
		return fmt.Errorf("%w: invalid snapshot", ErrInvalidInput)
	}
	d.lifecycleMu.Lock()
	defer d.lifecycleMu.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	idx := d.findFrozenIdxLocked(snap.target)
	if idx < 0 {
		return fmt.Errorf("%w: snapshot not active", ErrInvalidInput)
	}

	var receiver *deltaStore
	if idx+1 < len(d.frozen) {
		receiver = d.frozen[idx+1]
	} else {
		if d.active == nil {
			d.active = d.newTempDelta("active")
		}
		receiver = d.active
	}

	if err := mergeDeltaFallback(receiver, snap.target); err != nil {
		return err
	}

	_ = snap.target.closeAndDelete()
	d.frozen = append(d.frozen[:idx], d.frozen[idx+1:]...)
	return nil
}

func (d *CoWDevice) Close() error {
	d.lifecycleMu.Lock()
	defer d.lifecycleMu.Unlock()

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	active := d.active
	committed := d.committed
	frozen := d.frozen
	d.active = nil
	d.committed = nil
	d.frozen = nil
	d.mu.Unlock()

	var firstErr error
	closeStore := func(ds *deltaStore) {
		if ds == nil {
			return
		}
		if err := ds.closeAndDelete(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	closeStore(active)
	for _, f := range frozen {
		closeStore(f)
	}
	closeStore(committed)
	return firstErr
}

func (s *FrozenSnapshot) Size() int64 {
	return s.dev.diskSize
}

func (s *FrozenSnapshot) BlockSize() uint32 {
	return uint32(s.dev.blockSize)
}

func (s *FrozenSnapshot) ReadAt(p []byte, off int64) (int, error) {
	if s == nil || s.dev == nil || s.target == nil {
		return 0, ErrInvalidInput
	}
	if off < 0 {
		return 0, ErrOutOfRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= s.dev.diskSize {
		return 0, io.EOF
	}
	clampLen := min(int64(len(p)), s.dev.diskSize-off)

	s.dev.lifecycleMu.RLock()
	defer s.dev.lifecycleMu.RUnlock()

	sr := stripesForRange(off, clampLen, s.dev.blockSize)
	sr.rlock(s.dev)
	defer sr.runlock(s.dev)

	return s.dev.readRangeStriped(p, off, false, s.target)
}

func (s *FrozenSnapshot) IsBlockDirty(lba uint64) bool {
	if s == nil || s.dev == nil || s.target == nil {
		return false
	}
	s.dev.lifecycleMu.RLock()
	defer s.dev.lifecycleMu.RUnlock()
	s.dev.mu.RLock()
	defer s.dev.mu.RUnlock()
	if s.dev.closed {
		return false
	}
	idx := s.dev.findFrozenIdxLocked(s.target)
	if idx < 0 {
		return false
	}
	for i := idx; i >= 0; i-- {
		if s.dev.frozen[i].hasBlock(lba) {
			return true
		}
	}
	return false
}

func (s *FrozenSnapshot) IsRangeDirty(startLBA uint64, count uint64) bool {
	if s == nil || s.dev == nil || s.target == nil || count == 0 {
		return false
	}
	s.dev.lifecycleMu.RLock()
	defer s.dev.lifecycleMu.RUnlock()
	s.dev.mu.RLock()
	defer s.dev.mu.RUnlock()
	if s.dev.closed {
		return false
	}
	idx := s.dev.findFrozenIdxLocked(s.target)
	if idx < 0 {
		return false
	}
	var totalSlots uint64
	for i := 0; i <= idx; i++ {
		totalSlots += uint64(len(s.dev.frozen[i].slots))
	}
	if totalSlots == 0 {
		return false
	}
	if count <= totalSlots {
		for i := uint64(0); i < count; i++ {
			lba := startLBA + i
			for layerIdx := idx; layerIdx >= 0; layerIdx-- {
				if s.dev.frozen[layerIdx].hasBlock(lba) {
					return true
				}
			}
			if lba == math.MaxUint64 {
				break
			}
		}
		return false
	}
	for i := 0; i <= idx; i++ {
		for lba := range s.dev.frozen[i].slots {
			if lba >= startLBA && lba-startLBA < count {
				return true
			}
		}
	}
	return false
}

func (s *FrozenSnapshot) AppendDirtyRuns(dst []LBARun, startLBA, count uint64) []LBARun {
	if s == nil || s.dev == nil || s.target == nil || count == 0 {
		return dst
	}
	s.dev.lifecycleMu.RLock()
	defer s.dev.lifecycleMu.RUnlock()
	s.dev.mu.RLock()
	defer s.dev.mu.RUnlock()
	if s.dev.closed {
		return dst
	}
	idx := s.dev.findFrozenIdxLocked(s.target)
	if idx < 0 {
		return dst
	}
	var totalSlots uint64
	for i := 0; i <= idx; i++ {
		totalSlots += uint64(len(s.dev.frozen[i].slots))
	}
	if totalSlots == 0 {
		return dst
	}

	if totalSlots < count {
		var stackBuf [32]uint64
		dirtyLBAs := stackBuf[:0]
		for i := 0; i <= idx; i++ {
			for lba := range s.dev.frozen[i].slots {
				if lba >= startLBA && lba-startLBA < count {
					dirtyLBAs = append(dirtyLBAs, lba)
				}
			}
		}
		if len(dirtyLBAs) == 0 {
			return dst
		}
		slices.Sort(dirtyLBAs)
		cur := LBARun{StartLBA: dirtyLBAs[0], Count: 1}
		for _, lba := range dirtyLBAs[1:] {
			last := cur.StartLBA + cur.Count - 1
			if lba == last {
				continue
			}
			if lba == last+1 {
				cur.Count++
				continue
			}
			dst = append(dst, cur)
			cur = LBARun{StartLBA: lba, Count: 1}
		}
		return append(dst, cur)
	}

	var cur LBARun
	inRun := false
	for i := uint64(0); i < count; i++ {
		lba := startLBA + i
		dirty := false
		for layerIdx := idx; layerIdx >= 0; layerIdx-- {
			if s.dev.frozen[layerIdx].hasBlock(lba) {
				dirty = true
				break
			}
		}
		if dirty {
			if !inRun {
				cur = LBARun{StartLBA: lba, Count: 1}
				inRun = true
			} else {
				cur.Count++
			}
		} else if inRun {
			dst = append(dst, cur)
			inRun = false
		}
		if lba == math.MaxUint64 {
			break
		}
	}
	if inRun {
		dst = append(dst, cur)
	}
	return dst
}

func (d *CoWDevice) WorkDir() string {
	return filepath.Clean(d.workDir)
}
