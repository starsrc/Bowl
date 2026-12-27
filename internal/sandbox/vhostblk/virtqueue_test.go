package vhostblk

import (
	"bytes"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func newAlignCheckingBackend(size int, id string) (*spyBlockBackend, *atomic.Int64) {
	var unaligned atomic.Int64
	base := newFakeBlockBackend(size, 512, false, id)
	backend := &spyBlockBackend{
		fakeBlockBackend: base,
		onRead: func(p []byte, _ int64) {
			if len(p) > 0 && uintptr(unsafe.Pointer(&p[0]))%coalesceBufAlign != 0 {
				unaligned.Add(1)
			}
		},
		onWrite: func(p []byte, _ int64) {
			if len(p) > 0 && uintptr(unsafe.Pointer(&p[0]))%coalesceBufAlign != 0 {
				unaligned.Add(1)
			}
		},
	}
	return backend, &unaligned
}

func TestScatterGatherCoalescing(t *testing.T) {
	t.Parallel()
	const diskSize = 4 << 20

	t.Run("read_4x4K_with_nil_chunk", func(t *testing.T) {
		t.Parallel()
		backend := newFakeBlockBackend(64*1024, 512, false, "sg-disk")
		for i := range backend.data {
			backend.data[i] = byte((i*13 + 7) & 0xff)
		}
		q := newVirtQueue(0, backend, &memoryTable{}, 64)

		c0 := make([]byte, 4096)
		c1 := make([]byte, 4096)
		c2 := make([]byte, 4096)
		c3 := make([]byte, 4096)
		status := []byte{0xff}

		comp := q.handleRead(&parsedBlkReq{
			head:        1,
			header:      virtioBlkReqHeader{reqType: virtioBlkTIn, sector: 8},
			writeChunks: [][]byte{c0, nil, c1, c2, c3},
			statusByte:  status,
		}, nil)
		if status[0] != virtioBlkSOK || comp.usedLen != 16384+1 {
			t.Errorf("handleRead = (status=%d, usedLen=%d), want (%d, 16385)", status[0], comp.usedLen, virtioBlkSOK)
		}
		if got := backend.reads.Load(); got != 1 {
			t.Errorf("backend ReadAt count = %d, want 1", got)
		}

		baseOff := 8 * virtioBlkSectorSize
		assertBytesEqual(t, "c0", c0, backend.data[baseOff:baseOff+4096])
		assertBytesEqual(t, "c1", c1, backend.data[baseOff+4096:baseOff+8192])
		assertBytesEqual(t, "c2", c2, backend.data[baseOff+8192:baseOff+12288])
		assertBytesEqual(t, "c3", c3, backend.data[baseOff+12288:baseOff+16384])
	})

	t.Run("write_and_read_1MiB_256x4K_single_aligned_call", func(t *testing.T) {
		t.Parallel()
		backend, unaligned := newAlignCheckingBackend(diskSize, "sg-1m")
		q := newVirtQueue(0, backend, &memoryTable{}, 64)

		srcChunks := make([][]byte, 256)
		expected := make([]byte, 0, 1<<20)
		for i := range srcChunks {
			c := make([]byte, 4096)
			for j := range c {
				c[j] = byte((i*31 + j*7 + 3) & 0xff)
			}
			srcChunks[i] = c
			expected = append(expected, c...)
		}

		status := []byte{0xff}
		comp := q.handleWrite(&parsedBlkReq{
			head:       1,
			header:     virtioBlkReqHeader{reqType: virtioBlkTOut, sector: 16},
			readChunks: srcChunks,
			statusByte: status,
		}, nil)
		if status[0] != virtioBlkSOK || comp.usedLen != 1 {
			t.Fatalf("handleWrite = (status=%d, usedLen=%d), want (%d, 1)", status[0], comp.usedLen, virtioBlkSOK)
		}
		if got := backend.writes.Load(); got != 1 {
			t.Errorf("backend WriteAt count = %d, want 1", got)
		}

		dstChunks := make([][]byte, 256)
		for i := range dstChunks {
			dstChunks[i] = make([]byte, 4096)
		}
		status[0] = 0xff
		comp = q.handleRead(&parsedBlkReq{
			head:        2,
			header:      virtioBlkReqHeader{reqType: virtioBlkTIn, sector: 16},
			writeChunks: dstChunks,
			statusByte:  status,
		}, nil)
		if status[0] != virtioBlkSOK || comp.usedLen != (1<<20)+1 {
			t.Fatalf("handleRead = (status=%d, usedLen=%d), want (%d, %d)", status[0], comp.usedLen, virtioBlkSOK, (1<<20)+1)
		}
		if got := backend.reads.Load(); got != 1 {
			t.Errorf("backend ReadAt count = %d, want 1", got)
		}
		if got := unaligned.Load(); got != 0 {
			t.Errorf("unaligned backend calls = %d, want 0", got)
		}
		gotData := make([]byte, 0, 1<<20)
		for _, c := range dstChunks {
			gotData = append(gotData, c...)
		}
		assertBytesEqual(t, "1 MiB coalesced read/write", gotData, expected)
	})

	t.Run("over_1MiB_straddling_and_multi_window", func(t *testing.T) {
		t.Parallel()
		backend, unaligned := newAlignCheckingBackend(diskSize, "sg-straddle")
		q := newVirtQueue(0, backend, &memoryTable{}, 64)

		const chunkSz = 600 * 1024
		const totalSz = 3 * chunkSz
		src := [][]byte{nil, make([]byte, chunkSz), {}, make([]byte, chunkSz), make([]byte, chunkSz)}
		expected := make([]byte, 0, totalSz)
		for _, c := range src {
			for j := range c {
				c[j] = byte((len(expected) + j*11 + 5) & 0xff)
			}
			expected = append(expected, c...)
		}

		status := []byte{0xff}
		comp := q.handleWrite(&parsedBlkReq{
			head:       3,
			header:     virtioBlkReqHeader{reqType: virtioBlkTOut, sector: 8},
			readChunks: src,
			statusByte: status,
		}, nil)
		if status[0] != virtioBlkSOK || comp.usedLen != 1 {
			t.Fatalf("straddle write = (status=%d, usedLen=%d), want (%d, 1)", status[0], comp.usedLen, virtioBlkSOK)
		}
		if got := backend.writes.Load(); got != 2 {
			t.Errorf("straddle WriteAt count = %d, want 2", got)
		}

		dst := make([][]byte, totalSz/4096)
		for i := range dst {
			dst[i] = make([]byte, 4096)
		}
		status[0] = 0xff
		comp = q.handleRead(&parsedBlkReq{
			head:        4,
			header:      virtioBlkReqHeader{reqType: virtioBlkTIn, sector: 8},
			writeChunks: dst,
			statusByte:  status,
		}, nil)
		if status[0] != virtioBlkSOK || comp.usedLen != uint32(totalSz)+1 {
			t.Fatalf("straddle read = (status=%d, usedLen=%d), want (%d, %d)", status[0], comp.usedLen, virtioBlkSOK, totalSz+1)
		}
		if got := backend.reads.Load(); got != 2 {
			t.Errorf("straddle ReadAt count = %d, want 2", got)
		}
		if got := unaligned.Load(); got != 0 {
			t.Errorf("unaligned straddle backend calls = %d, want 0", got)
		}
		gotData := make([]byte, 0, totalSz)
		for _, c := range dst {
			gotData = append(gotData, c...)
		}
		assertBytesEqual(t, "straddle multi-window", gotData, expected)
	})

	t.Run("single_chunk_write_zero_copy_fast_path", func(t *testing.T) {
		t.Parallel()
		var seenPtr uintptr
		base := newFakeBlockBackend(64*1024, 512, false, "single-w")
		backend := &spyBlockBackend{
			fakeBlockBackend: base,
			onWrite: func(p []byte, _ int64) {
				if len(p) > 0 {
					seenPtr = uintptr(unsafe.Pointer(&p[0]))
				}
			},
		}
		q := newVirtQueue(0, backend, &memoryTable{}, 64)
		buf := bytes.Repeat([]byte{0xab}, 4096)
		status := []byte{0xff}
		comp := q.handleWrite(&parsedBlkReq{
			head:       5,
			header:     virtioBlkReqHeader{reqType: virtioBlkTOut, sector: 0},
			readChunks: [][]byte{nil, buf, {}},
			statusByte: status,
		}, nil)
		if status[0] != virtioBlkSOK || comp.usedLen != 1 {
			t.Fatalf("single-chunk write = (status=%d, usedLen=%d), want (%d, 1)", status[0], comp.usedLen, virtioBlkSOK)
		}
		wantPtr := uintptr(unsafe.Pointer(&buf[0]))
		if seenPtr != wantPtr {
			t.Errorf("single-chunk write ptr = 0x%x, want 0x%x", seenPtr, wantPtr)
		}
	})
}

func TestHandleDiscard(t *testing.T) {
	t.Parallel()

	aliasedChunk := make([]byte, 1024)
	aliasedChunks := make([][]byte, 64)
	for i := range aliasedChunks {
		aliasedChunks[i] = aliasedChunk
	}

	invalidCases := []struct {
		name   string
		chunks [][]byte
	}{
		{
			name:   "oversized_single_chunk",
			chunks: [][]byte{make([]byte, maxDiscardPayloadBytes+virtioBlkDiscardSegSize)},
		},
		{
			name:   "oversized_multi_chunk_aliased",
			chunks: aliasedChunks,
		},
		{
			name:   "nil_chunks",
			chunks: nil,
		},
		{
			name:   "empty_chunk",
			chunks: [][]byte{{}},
		},
		{
			name:   "unaligned_length",
			chunks: [][]byte{make([]byte, virtioBlkDiscardSegSize-1)},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			backend := newFakeBlockBackend(256*1024, 512, false, "discard-guard")
			q := newVirtQueue(0, backend, &memoryTable{}, 64)
			status := []byte{0xff}
			comp := q.handleDiscard(&parsedBlkReq{
				head:       1,
				header:     virtioBlkReqHeader{reqType: virtioBlkTDiscard},
				readChunks: tc.chunks,
				statusByte: status,
			}, nil)
			if status[0] != virtioBlkSIOErr || comp.usedLen != 1 {
				t.Errorf("handleDiscard(%s) = (status=%d, usedLen=%d), want (%d, 1)", tc.name, status[0], comp.usedLen, virtioBlkSIOErr)
			}
			if got := len(backend.discardRecords()); got != 0 {
				t.Errorf("backend discards = %d, want 0", got)
			}
		})
	}

	t.Run("valid_max_segments_multi_chunk", func(t *testing.T) {
		t.Parallel()
		backend := newFakeBlockBackend(256*1024, 512, false, "discard-max")
		q := newVirtQueue(0, backend, &memoryTable{}, 64)

		var raw [maxDiscardPayloadBytes]byte
		for i := range virtioBlkMaxDiscardSeg {
			off := i * virtioBlkDiscardSegSize
			binary.LittleEndian.PutUint64(raw[off:off+8], uint64(i))
			binary.LittleEndian.PutUint32(raw[off+8:off+12], 1)
			binary.LittleEndian.PutUint32(raw[off+12:off+16], 0)
		}
		chunks := [][]byte{raw[0:512], raw[512:1024], raw[1024:1536], raw[1536:2048]}
		status := []byte{0xff}
		comp := q.handleDiscard(&parsedBlkReq{
			head:       4,
			header:     virtioBlkReqHeader{reqType: virtioBlkTDiscard},
			readChunks: chunks,
			statusByte: status,
		}, nil)
		if status[0] != virtioBlkSOK || comp.usedLen != 1 {
			t.Errorf("handleDiscard(max segments) = (status=%d, usedLen=%d), want (%d, 1)", status[0], comp.usedLen, virtioBlkSOK)
		}
		if got := len(backend.discardRecords()); got != virtioBlkMaxDiscardSeg {
			t.Errorf("backend discards = %d, want %d", got, virtioBlkMaxDiscardSeg)
		}
	})
}

func TestIORateLimiter(t *testing.T) {
	t.Parallel()

	t.Run("throttles_after_burst", func(t *testing.T) {
		t.Parallel()
		lim := newIORateLimiter(20, 0)
		stopCh := make(chan struct{})
		for i := range 20 {
			if !lim.wait(1, 0, stopCh) {
				t.Fatalf("burst wait(%d) = false, want true", i)
			}
		}
		start := time.Now()
		if !lim.wait(2, 0, stopCh) {
			t.Fatalf("throttled wait = false, want true")
		}
		if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
			t.Errorf("throttled wait elapsed = %v, want >= 40ms", elapsed)
		}
	})

	t.Run("aborts_on_stop_channel", func(t *testing.T) {
		t.Parallel()
		lim := newIORateLimiter(1, 0)
		if !lim.wait(1, 0, nil) {
			t.Fatalf("initial burst wait = false, want true")
		}
		cancelCh := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(10 * time.Millisecond)
			close(cancelCh)
		}()
		defer wg.Wait()

		start := time.Now()
		if lim.wait(5, 0, cancelCh) {
			t.Errorf("wait with closed stopCh = true, want false")
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Errorf("wait abort elapsed = %v, want <= 500ms", elapsed)
		}
	})
}

func TestExecuteBatchConcurrencyGlobalCapAndFlushBarrier(t *testing.T) {
	t.Parallel()

	t.Run("expands_concurrency_above_8_up_to_64", func(t *testing.T) {
		t.Parallel()
		const numReqs = 64
		const targetConcurrent = 24

		var inFlight atomic.Int64
		var peak atomic.Int64
		reached := make(chan struct{})
		var once sync.Once

		base := newFakeBlockBackend(numReqs*4096, 512, false, "conc-64")
		backend := &spyBlockBackend{
			fakeBlockBackend: base,
			onRead: func(_ []byte, _ int64) {
				cur := inFlight.Add(1)
				for {
					prev := peak.Load()
					if cur <= prev || peak.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur >= targetConcurrent {
					once.Do(func() { close(reached) })
				}
				timer := time.NewTimer(2 * time.Second)
				select {
				case <-reached:
				case <-timer.C:
				}
				timer.Stop()
				inFlight.Add(-1)
			},
		}
		q := newVirtQueue(0, backend, &memoryTable{}, 128)
		q.ioSem = make(chan struct{}, maxGlobalIOWorkers)

		reqs := make([]parsedBlkReq, numReqs)
		results := make([]completedReq, numReqs)
		for i := range numReqs {
			reqs[i] = parsedBlkReq{
				head:        uint16(i),
				header:      virtioBlkReqHeader{reqType: virtioBlkTIn, sector: uint64(i * 8)},
				writeChunks: [][]byte{make([]byte, 4096)},
				statusByte:  []byte{0xff},
			}
		}
		q.executeBatch(reqs, results, nil)
		for i := range reqs {
			if reqs[i].statusByte[0] != virtioBlkSOK {
				t.Errorf("req[%d] status = %d, want %d", i, reqs[i].statusByte[0], virtioBlkSOK)
			}
		}
		if got := peak.Load(); got < targetConcurrent {
			t.Errorf("peak concurrency = %d, want >= %d", got, targetConcurrent)
		}
		if got := len(q.ioSem); got != 0 {
			t.Errorf("ioSem remaining tokens = %d, want 0", got)
		}
	})

	t.Run("global_sem_cap_and_zero_deadlock_when_exhausted", func(t *testing.T) {
		t.Parallel()
		const semCap = 3
		var inFlight atomic.Int64
		var peak atomic.Int64
		base := newFakeBlockBackend(64*4096, 512, false, "conc-cap")
		backend := &spyBlockBackend{
			fakeBlockBackend: base,
			onRead: func(_ []byte, _ int64) {
				cur := inFlight.Add(1)
				for {
					prev := peak.Load()
					if cur <= prev || peak.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(2 * time.Millisecond)
				inFlight.Add(-1)
			},
		}
		q := newVirtQueue(0, backend, &memoryTable{}, 64)
		q.ioSem = make(chan struct{}, semCap)

		reqs := make([]parsedBlkReq, 16)
		results := make([]completedReq, 16)
		for i := range reqs {
			reqs[i] = parsedBlkReq{
				head:        uint16(i),
				header:      virtioBlkReqHeader{reqType: virtioBlkTIn, sector: uint64(i * 8)},
				writeChunks: [][]byte{make([]byte, 4096)},
				statusByte:  []byte{0xff},
			}
		}
		q.executeBatch(reqs, results, nil)
		if got := peak.Load(); got > semCap+1 {
			t.Errorf("peak concurrency = %d, want <= %d", got, semCap+1)
		}
		if got := len(q.ioSem); got != 0 {
			t.Errorf("ioSem remaining tokens = %d, want 0", got)
		}

		for range semCap {
			q.ioSem <- struct{}{}
		}
		peak.Store(0)
		q.executeBatch(reqs, results, nil)
		if got := peak.Load(); got != 1 {
			t.Errorf("exhausted ioSem peak concurrency = %d, want 1", got)
		}
		if got := len(q.ioSem); got != semCap {
			t.Errorf("exhausted ioSem count = %d, want %d", got, semCap)
		}
	})

	t.Run("flush_barrier_strict_ordering", func(t *testing.T) {
		t.Parallel()
		var preWritesDone atomic.Int64
		var flushSeenPreWrites atomic.Int64
		var flushDone atomic.Bool
		var postReadBeforeFlush atomic.Int64

		base := newFakeBlockBackend(32*4096, 512, false, "flush-order")
		backend := &spyBlockBackend{
			fakeBlockBackend: base,
			onWrite: func(_ []byte, _ int64) {
				time.Sleep(time.Millisecond)
				preWritesDone.Add(1)
			},
			onFlush: func() {
				flushSeenPreWrites.Store(preWritesDone.Load())
				flushDone.Store(true)
			},
			onRead: func(_ []byte, _ int64) {
				if !flushDone.Load() {
					postReadBeforeFlush.Add(1)
				}
			},
		}
		q := newVirtQueue(0, backend, &memoryTable{}, 64)
		q.ioSem = make(chan struct{}, maxGlobalIOWorkers)

		const preCount = 8
		const postCount = 8
		reqs := make([]parsedBlkReq, 0, preCount+1+postCount)
		for i := range preCount {
			reqs = append(reqs, parsedBlkReq{
				head:       uint16(i),
				header:     virtioBlkReqHeader{reqType: virtioBlkTOut, sector: uint64(i * 8)},
				readChunks: [][]byte{make([]byte, 4096)},
				statusByte: []byte{0xff},
			})
		}
		reqs = append(reqs, parsedBlkReq{
			head:       uint16(preCount),
			header:     virtioBlkReqHeader{reqType: virtioBlkTFlush},
			statusByte: []byte{0xff},
		})
		for i := range postCount {
			reqs = append(reqs, parsedBlkReq{
				head:        uint16(preCount + 1 + i),
				header:      virtioBlkReqHeader{reqType: virtioBlkTIn, sector: uint64(i * 8)},
				writeChunks: [][]byte{make([]byte, 4096)},
				statusByte:  []byte{0xff},
			})
		}
		results := make([]completedReq, len(reqs))
		q.executeBatch(reqs, results, nil)

		if got := flushSeenPreWrites.Load(); got != preCount {
			t.Errorf("flush observed %d completed pre-writes, want %d", got, preCount)
		}
		if got := postReadBeforeFlush.Load(); got != 0 {
			t.Errorf("post-flush reads before flush = %d, want 0", got)
		}
	})
}
