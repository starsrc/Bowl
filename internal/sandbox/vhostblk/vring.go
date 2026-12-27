package vhostblk

import (
	"encoding/binary"
	"sync/atomic"
	"unsafe"
)

const maxIndirectDescs = 1024

func descTableSize(qSize uint16) uint64 {
	return uint64(qSize) * virtqDescSize
}

func availRingSize(qSize uint16) uint64 {
	return 6 + 2*uint64(qSize)
}

func usedRingSize(qSize uint16) uint64 {
	return 6 + 8*uint64(qSize)
}

func availEventOffset(qSize uint16) int {
	return 4 + 8*int(qSize)
}

func usedEventOffset(qSize uint16) int {
	return 4 + 2*int(qSize)
}

type parsedBlkReq struct {
	head         uint16
	header       virtioBlkReqHeader
	readChunks   [][]byte
	writeChunks  [][]byte
	statusByte   []byte
	malformed    bool
	noStatusByte bool
}

type completedReq struct {
	head    uint16
	usedLen uint32
}

func (q *virtQueue) parseChain(descSlice []byte, qSize uint16, head uint16) parsedBlkReq {
	req := parsedBlkReq{head: head}
	if head >= qSize {
		req.malformed = true
		req.noStatusByte = true
		return req
	}

	var readChunks [][]byte
	var writeChunks [][]byte

	appendDesc := func(d virtqDesc) bool {
		if d.len == 0 {
			return true
		}
		chunks, err := q.mem.mapGPALocked(d.addr, uint64(d.len))
		if err != nil {
			return false
		}
		if d.flags&vringDescFWrite != 0 {
			writeChunks = append(writeChunks, chunks...)
		} else {
			readChunks = append(readChunks, chunks...)
		}
		return true
	}

	idx := head
	for steps := range int(qSize) {
		if idx >= qSize {
			req.malformed = true
			break
		}
		off := int(idx) * virtqDescSize
		d := decodeVirtqDesc([virtqDescSize]byte(descSlice[off : off+virtqDescSize]))
		if d.flags&vringDescFIndirect != 0 {
			if !q.parseIndirectTable(d, appendDesc) {
				req.malformed = true
			}
			break
		}
		if !appendDesc(d) {
			req.malformed = true
			break
		}
		if d.flags&vringDescFNext == 0 {
			break
		}
		idx = d.next
		if steps+1 == int(qSize) {
			req.malformed = true
		}
	}

	statusByte, dataWrites, ok := splitTrailingStatusByte(writeChunks)
	if !ok {
		req.malformed = true
		req.noStatusByte = true
		return req
	}
	req.statusByte = statusByte
	req.writeChunks = dataWrites

	if req.malformed {
		return req
	}

	var hdrBuf [virtioBlkReqHeaderSize]byte
	remReads, ok := consumePrefixBytes(readChunks, hdrBuf[:])
	if !ok {
		req.malformed = true
		return req
	}
	req.header = decodeVirtioBlkReqHeader(hdrBuf)
	req.readChunks = remReads
	return req
}

func (q *virtQueue) parseIndirectTable(d virtqDesc, appendDesc func(virtqDesc) bool) bool {
	if d.len == 0 || d.len%virtqDescSize != 0 || d.len/virtqDescSize > maxIndirectDescs {
		return false
	}
	indirectBuf := make([]byte, d.len)
	if err := q.mem.readGPALocked(d.addr, indirectBuf); err != nil {
		return false
	}
	indirectCount := int(d.len) / virtqDescSize
	subIdx := uint16(0)
	for subSteps := range indirectCount {
		if int(subIdx) >= indirectCount {
			return false
		}
		subOff := int(subIdx) * virtqDescSize
		sd := decodeVirtqDesc([virtqDescSize]byte(indirectBuf[subOff : subOff+virtqDescSize]))
		if sd.flags&vringDescFIndirect != 0 {
			return false
		}
		if !appendDesc(sd) {
			return false
		}
		if sd.flags&vringDescFNext == 0 {
			return true
		}
		subIdx = sd.next
		if subSteps+1 == indirectCount {
			return false
		}
	}
	return true
}

func splitTrailingStatusByte(chunks [][]byte) ([]byte, [][]byte, bool) {
	for i := len(chunks) - 1; i >= 0; i-- {
		if len(chunks[i]) == 0 {
			continue
		}
		c := chunks[i]
		status := c[len(c)-1:]
		if len(c) == 1 {
			return status, chunks[:i], true
		}
		out := make([][]byte, i+1)
		copy(out, chunks[:i])
		out[i] = c[:len(c)-1]
		return status, out, true
	}
	return nil, nil, false
}

func consumePrefixBytes(chunks [][]byte, dst []byte) ([][]byte, bool) {
	need := len(dst)
	got := 0
	for i, c := range chunks {
		if len(c) == 0 {
			continue
		}
		take := min(need-got, len(c))
		copy(dst[got:got+take], c[:take])
		got += take
		if got == need {
			if take == len(c) {
				return chunks[i+1:], true
			}
			rem := make([][]byte, 0, len(chunks)-i)
			rem = append(rem, c[take:])
			rem = append(rem, chunks[i+1:]...)
			return rem, true
		}
	}
	return nil, false
}

var atomicFence uint32

func loadUint32Aligned(b []byte) uint32 {
	_ = b[3]
	ptr := unsafe.Pointer(&b[0])
	if uintptr(ptr)%4 == 0 {
		return atomic.LoadUint32((*uint32)(ptr))
	}
	_ = atomic.LoadUint32(&atomicFence)
	return binary.LittleEndian.Uint32(b[:4])
}

func storeUint32Aligned(b []byte, v uint32) {
	_ = b[3]
	ptr := unsafe.Pointer(&b[0])
	if uintptr(ptr)%4 == 0 {
		atomic.StoreUint32((*uint32)(ptr), v)
		return
	}
	binary.LittleEndian.PutUint32(b[:4], v)
	atomic.AddUint32(&atomicFence, 1)
}

func readRingHeader(ring []byte) (uint16, uint16) {
	word := loadUint32Aligned(ring[0:4])
	return uint16(word & 0xffff), uint16(word >> 16)
}

func readRingIdx(ring []byte) uint16 {
	_, idx := readRingHeader(ring)
	return idx
}

func writeRingIdx(ring []byte, idx uint16) {
	flags, _ := readRingHeader(ring)
	word := uint32(flags) | (uint32(idx) << 16)
	storeUint32Aligned(ring[0:4], word)
}

func writeEventIdx(ring []byte, offset int, val uint16) {
	binary.LittleEndian.PutUint16(ring[offset:offset+2], val)
	atomic.AddUint32(&atomicFence, 1)
}

func vringNeedEvent(eventIdx, newIdx, oldIdx uint16) bool {
	return uint16(newIdx-eventIdx-1) < uint16(newIdx-oldIdx)
}

func shouldNotifyGuest(availSlice []byte, qSize uint16, oldUsedIdx, newUsedIdx uint16, eventIdx bool) bool {
	if eventIdx {
		_ = atomic.LoadUint32(&atomicFence)
		off := usedEventOffset(qSize)
		usedEvent := binary.LittleEndian.Uint16(availSlice[off : off+2])
		return vringNeedEvent(usedEvent, newUsedIdx, oldUsedIdx)
	}
	flags, _ := readRingHeader(availSlice)
	return (flags & vringAvailFNoInterrupt) == 0
}
