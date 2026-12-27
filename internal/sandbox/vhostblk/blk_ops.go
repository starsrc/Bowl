package vhostblk

import (
	"errors"
	"io"
	"math"
	"sync"
	"time"
	"unsafe"

	"github.com/starsrc/bowl/internal/sandbox/ratelimit"
)

const (
	maxDiscardPayloadBytes = virtioBlkMaxDiscardSeg * virtioBlkDiscardSegSize
	coalesceBufSize        = 1 << 20
	coalesceBufAlign       = 4096
)

type alignedIOBuf struct {
	buf []byte
}

var coalesceBufPool = sync.Pool{
	New: func() any {
		raw := make([]byte, coalesceBufSize+coalesceBufAlign)
		addr := uintptr(unsafe.Pointer(&raw[0]))
		pad := int((coalesceBufAlign - (addr % coalesceBufAlign)) % coalesceBufAlign)
		return &alignedIOBuf{
			buf: raw[pad : pad+coalesceBufSize],
		}
	},
}

func getCoalesceBuf() *alignedIOBuf {
	return coalesceBufPool.Get().(*alignedIOBuf)
}

func putCoalesceBuf(b *alignedIOBuf) {
	if b != nil {
		coalesceBufPool.Put(b)
	}
}

type ioRateLimiter struct {
	iops  *ratelimit.Bucket
	bytes *ratelimit.Bucket
}

func newIORateLimiter(iopsPerSec, bytesPerSec int64) *ioRateLimiter {
	if iopsPerSec <= 0 && bytesPerSec <= 0 {
		return nil
	}
	return &ioRateLimiter{
		iops:  ratelimit.NewBucket(float64(iopsPerSec), max(float64(iopsPerSec), 1)),
		bytes: ratelimit.NewBucket(float64(bytesPerSec), max(float64(bytesPerSec), virtioBlkSectorSize)),
	}
}

func (l *ioRateLimiter) wait(ops, bytes int64, stopCh <-chan struct{}) bool {
	if l == nil {
		return true
	}
	w1 := l.iops.Reserve(ops)
	w2 := l.bytes.Reserve(bytes)
	wait := max(w2, w1)
	if wait <= 0 {
		return true
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-stopCh:
		return false
	}
}

func completeReq(req *parsedBlkReq, status uint8, usedLen uint32) completedReq {
	req.statusByte[0] = status
	return completedReq{head: req.head, usedLen: usedLen}
}

func (q *virtQueue) executeRequest(req *parsedBlkReq, stopCh <-chan struct{}) completedReq {
	if req.noStatusByte {
		return completedReq{head: req.head, usedLen: 0}
	}
	if req.malformed {
		return completeReq(req, virtioBlkSIOErr, 1)
	}

	q.stats.incInflight()
	var start time.Time
	if q.stats != nil || q.slowThreshold > 0 {
		start = time.Now()
	}

	var res completedReq
	var ioBytes int64
	var opName string
	switch req.header.reqType {
	case virtioBlkTIn:
		opName = "read"
		res = q.handleRead(req, stopCh)
		if res.usedLen > 1 {
			ioBytes = int64(res.usedLen - 1)
		}
	case virtioBlkTOut:
		opName = "write"
		ioBytes = totalChunkBytes(req.readChunks)
		res = q.handleWrite(req, stopCh)
	case virtioBlkTFlush:
		opName = "flush"
		res = q.handleFlush(req, stopCh)
	case virtioBlkTGetID:
		opName = "get_id"
		res = q.handleGetID(req, stopCh)
	case virtioBlkTDiscard:
		opName = "discard"
		res = q.handleDiscard(req, stopCh)
	default:
		opName = "unknown"
		res = completeReq(req, virtioBlkSUnsupp, 1)
	}

	var elapsed time.Duration
	if q.stats != nil || q.slowThreshold > 0 {
		elapsed = time.Since(start)
	}
	statusByte := req.statusByte[0]
	q.stats.decInflight()
	q.stats.record(req.header.reqType, ioBytes, statusByte != virtioBlkSOK, elapsed)

	if q.slowThreshold > 0 && elapsed >= q.slowThreshold && q.logger != nil {
		q.logger.Warn("vhostblk.slow_io",
			"queue", q.index,
			"op", opName,
			"bytes", ioBytes,
			"duration_ms", elapsed.Milliseconds(),
			"status", statusByte,
		)
	}
	return res
}

func totalChunkBytes(chunks [][]byte) int64 {
	var total int64
	for _, c := range chunks {
		total += int64(len(c))
	}
	return total
}

func validateIORange(sector uint64, total, devSize int64) (int64, bool) {
	if sector > math.MaxInt64/virtioBlkSectorSize {
		return 0, false
	}
	off := int64(sector) * virtioBlkSectorSize
	if off < 0 || total < 0 || off > devSize || total > devSize-off {
		return 0, false
	}
	return off, true
}

func singleNonEmptyChunk(chunks [][]byte) (int, []byte) {
	nonEmpty := 0
	var single []byte
	for _, chunk := range chunks {
		if len(chunk) > 0 {
			nonEmpty++
			single = chunk
		}
	}
	return nonEmpty, single
}

func copyToChunks(chunks [][]byte, src []byte, ci, chunkOff *int) {
	pos := 0
	for pos < len(src) {
		for len(chunks[*ci]) == 0 || *chunkOff == len(chunks[*ci]) {
			*ci++
			*chunkOff = 0
		}
		copied := copy(chunks[*ci][*chunkOff:], src[pos:])
		*chunkOff += copied
		pos += copied
	}
}

func copyFromChunks(dst []byte, chunks [][]byte, ci, chunkOff *int) {
	pos := 0
	for pos < len(dst) {
		for len(chunks[*ci]) == 0 || *chunkOff == len(chunks[*ci]) {
			*ci++
			*chunkOff = 0
		}
		copied := copy(dst[pos:], chunks[*ci][*chunkOff:])
		*chunkOff += copied
		pos += copied
	}
}

func (q *virtQueue) handleRead(req *parsedBlkReq, stopCh <-chan struct{}) completedReq {
	total := totalChunkBytes(req.writeChunks)
	off, ok := validateIORange(req.header.sector, total, q.backend.Size())
	if !ok {
		return completeReq(req, virtioBlkSIOErr, 1)
	}

	nonEmpty, singleChunk := singleNonEmptyChunk(req.writeChunks)
	if nonEmpty == 0 {
		return completeReq(req, virtioBlkSOK, 1)
	}
	if !q.waitRateLimit(1, total, stopCh) {
		return completeReq(req, virtioBlkSIOErr, 1)
	}
	if nonEmpty == 1 {
		n, err := q.backend.ReadAt(singleChunk, off)
		if (err != nil && !(errors.Is(err, io.EOF) && n == len(singleChunk))) || n != len(singleChunk) {
			return completeReq(req, virtioBlkSIOErr, 1)
		}
		return completeReq(req, virtioBlkSOK, uint32(n)+1)
	}

	ioBuf := getCoalesceBuf()
	defer putCoalesceBuf(ioBuf)
	buf := ioBuf.buf

	var written uint32
	ci := 0
	chunkOff := 0
	remaining := total
	for remaining > 0 {
		winLen := int(min(remaining, int64(len(buf))))
		n, err := q.backend.ReadAt(buf[:winLen], off)
		if (err != nil && !(errors.Is(err, io.EOF) && n == winLen)) || n != winLen {
			return completeReq(req, virtioBlkSIOErr, 1)
		}
		copyToChunks(req.writeChunks, buf[:winLen], &ci, &chunkOff)
		off += int64(winLen)
		remaining -= int64(winLen)
		written += uint32(winLen)
	}
	return completeReq(req, virtioBlkSOK, written+1)
}

func (q *virtQueue) handleWrite(req *parsedBlkReq, stopCh <-chan struct{}) completedReq {
	if q.backend.ReadOnly() {
		return completeReq(req, virtioBlkSIOErr, 1)
	}
	total := totalChunkBytes(req.readChunks)
	off, ok := validateIORange(req.header.sector, total, q.backend.Size())
	if !ok {
		return completeReq(req, virtioBlkSIOErr, 1)
	}

	nonEmpty, singleChunk := singleNonEmptyChunk(req.readChunks)
	if nonEmpty == 0 {
		return completeReq(req, virtioBlkSOK, 1)
	}
	if !q.waitRateLimit(1, total, stopCh) {
		return completeReq(req, virtioBlkSIOErr, 1)
	}
	if nonEmpty == 1 {
		n, err := q.backend.WriteAt(singleChunk, off)
		if err != nil || n != len(singleChunk) {
			return completeReq(req, virtioBlkSIOErr, 1)
		}
		return completeReq(req, virtioBlkSOK, 1)
	}

	ioBuf := getCoalesceBuf()
	defer putCoalesceBuf(ioBuf)
	buf := ioBuf.buf

	ci := 0
	chunkOff := 0
	remaining := total
	for remaining > 0 {
		winLen := int(min(remaining, int64(len(buf))))
		copyFromChunks(buf[:winLen], req.readChunks, &ci, &chunkOff)
		n, err := q.backend.WriteAt(buf[:winLen], off)
		if err != nil || n != winLen {
			return completeReq(req, virtioBlkSIOErr, 1)
		}
		off += int64(winLen)
		remaining -= int64(winLen)
	}
	return completeReq(req, virtioBlkSOK, 1)
}

func (q *virtQueue) handleFlush(req *parsedBlkReq, stopCh <-chan struct{}) completedReq {
	if !q.waitRateLimit(1, 0, stopCh) {
		return completeReq(req, virtioBlkSIOErr, 1)
	}
	if err := q.backend.Flush(); err != nil {
		if errors.Is(err, ErrUnsupported) {
			return completeReq(req, virtioBlkSUnsupp, 1)
		}
		return completeReq(req, virtioBlkSIOErr, 1)
	}
	return completeReq(req, virtioBlkSOK, 1)
}

func (q *virtQueue) handleGetID(req *parsedBlkReq, stopCh <-chan struct{}) completedReq {
	if !q.waitRateLimit(1, 0, stopCh) {
		return completeReq(req, virtioBlkSIOErr, 1)
	}
	var idBuf [MaxBlockIDBytes]byte
	copy(idBuf[:], q.backend.ID())
	rem := idBuf[:]
	var copied uint32
	for _, chunk := range req.writeChunks {
		if len(rem) == 0 {
			break
		}
		n := copy(chunk, rem)
		rem = rem[n:]
		copied += uint32(n)
	}
	return completeReq(req, virtioBlkSOK, copied+1)
}

func (q *virtQueue) handleDiscard(req *parsedBlkReq, stopCh <-chan struct{}) completedReq {
	if q.backend.ReadOnly() {
		return completeReq(req, virtioBlkSIOErr, 1)
	}
	total := totalChunkBytes(req.readChunks)
	if total <= 0 || total > maxDiscardPayloadBytes || total%virtioBlkDiscardSegSize != 0 {
		return completeReq(req, virtioBlkSIOErr, 1)
	}
	var payloadBuf [maxDiscardPayloadBytes]byte
	copied := 0
	for _, c := range req.readChunks {
		copied += copy(payloadBuf[copied:], c)
	}
	payload := payloadBuf[:copied]
	if !q.waitRateLimit(1, int64(len(payload)), stopCh) {
		return completeReq(req, virtioBlkSIOErr, 1)
	}
	devSize := q.backend.Size()
	for segOff := 0; segOff < len(payload); segOff += virtioBlkDiscardSegSize {
		seg := decodeVirtioBlkDiscardSeg([virtioBlkDiscardSegSize]byte(payload[segOff : segOff+virtioBlkDiscardSegSize]))
		if seg.flags != 0 {
			return completeReq(req, virtioBlkSUnsupp, 1)
		}
		length := int64(seg.numSectors) * virtioBlkSectorSize
		off, ok := validateIORange(seg.sector, length, devSize)
		if !ok {
			return completeReq(req, virtioBlkSIOErr, 1)
		}
		if err := q.backend.Discard(off, length); err != nil {
			if errors.Is(err, ErrUnsupported) {
				return completeReq(req, virtioBlkSUnsupp, 1)
			}
			return completeReq(req, virtioBlkSIOErr, 1)
		}
	}
	return completeReq(req, virtioBlkSOK, 1)
}
