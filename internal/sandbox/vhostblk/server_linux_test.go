//go:build linux

package vhostblk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestProtocolConfigAndNegotiation(t *testing.T) {
	t.Parallel()
	backend := newFakeBlockBackend(64*1024, 4096, false, "bowl-disk-01")
	srv := startTestServer(t, backend, WithNumQueues(2), WithMaxQueueSize(128))
	fe := newTestFrontend(t, srv.SocketPath())

	feats := fe.callUint64(t, vhostUserGetFeatures)
	wantFeats := virtioBlkFSizeMax | virtioBlkFSegMax | virtioBlkFBlkSize | virtioBlkFFlush |
		virtioBlkFMQ | virtioBlkFDiscard | virtioFRingIndirect | virtioFRingEventIdx |
		vhostUserFProtocolFeatures | virtioFVersion1
	if feats != wantFeats {
		t.Fatalf("features = 0x%x, want 0x%x", feats, wantFeats)
	}

	pfeats := fe.callUint64(t, vhostUserGetProtocolFeatures)
	wantPFeats := vhostUserProtocolFMQ | vhostUserProtocolFReplyAck | vhostUserProtocolFConfig |
		vhostUserProtocolFResetDevice | vhostUserProtocolFConfigureMemSlots | vhostUserProtocolFStatus
	if pfeats != wantPFeats {
		t.Fatalf("protocol features = 0x%x, want 0x%x", pfeats, wantPFeats)
	}
	fe.sendUint64(t, vhostUserSetProtocolFeatures, pfeats, false)

	if qnum := fe.callUint64(t, vhostUserGetQueueNum); qnum != 2 {
		t.Errorf("queue num = %d, want 2", qnum)
	}
	if maxSlots := fe.callUint64(t, vhostUserGetMaxMemSlots); maxSlots != MaxMemSlots {
		t.Errorf("max mem slots = %d, want %d", maxSlots, MaxMemSlots)
	}

	fe.send(t, vhostUserSetOwner, vhostUserNeedReply, nil, nil)
	if ack := fe.recvUint64Reply(t, vhostUserSetOwner); ack != 0 {
		t.Fatalf("set_owner ack = %d, want 0", ack)
	}

	if ack := fe.sendUint64(t, vhostUserSetFeatures, feats, true); ack != 0 {
		t.Fatalf("set_features ack = %d, want 0", ack)
	}
	if ack := fe.sendUint64(t, vhostUserSetStatus, 0x7, true); ack != 0 {
		t.Fatalf("set_status ack = %d, want 0", ack)
	}
	if st := fe.callUint64(t, vhostUserGetStatus); st != 0x7 {
		t.Errorf("get_status = 0x%x, want 0x7", st)
	}

	cfgBytes, cfgSize := fe.getConfig(t, 0, virtioBlkConfigSize)
	if cfgSize != virtioBlkConfigSize {
		t.Fatalf("config size = %d, want %d", cfgSize, virtioBlkConfigSize)
	}
	cfg, err := decodeVirtioBlkConfig(cfgBytes)
	if err != nil {
		t.Fatalf("decodeVirtioBlkConfig: %v", err)
	}
	if wantCap := uint64(64 * 1024 / 512); cfg.Capacity != wantCap {
		t.Errorf("config.Capacity = %d, want %d", cfg.Capacity, wantCap)
	}
	if cfg.BlkSize != 4096 {
		t.Errorf("config.BlkSize = %d, want 4096", cfg.BlkSize)
	}
	if cfg.NumQueues != 2 {
		t.Errorf("config.NumQueues = %d, want 2", cfg.NumQueues)
	}
	if cfg.DiscardSectorAlignment != 8 {
		t.Errorf("config.DiscardSectorAlignment = %d, want 8", cfg.DiscardSectorAlignment)
	}

	partial, pSize := fe.getConfig(t, 20, 4)
	if pSize != 4 {
		t.Errorf("partial get_config size = %d, want 4", pSize)
	} else if got := binary.LittleEndian.Uint32(partial); got != 4096 {
		t.Errorf("partial get_config blk_size = %d, want 4096", got)
	}

	_, oobSize := fe.getConfig(t, virtioBlkConfigSize, 4)
	if oobSize != 0 {
		t.Errorf("out-of-bounds get_config size = %d, want 0", oobSize)
	}
}

func TestFullStackBlockOperations(t *testing.T) {
	t.Parallel()
	backend := newFakeBlockBackend(128*1024, 4096, false, "bowl-rootfs-12345")
	srv := startTestServer(t, backend)
	fe := newTestFrontend(t, srv.SocketPath())

	feats := fe.callUint64(t, vhostUserGetFeatures)
	pfeats := fe.callUint64(t, vhostUserGetProtocolFeatures)
	fe.sendUint64(t, vhostUserSetProtocolFeatures, pfeats, false)
	fe.send(t, vhostUserSetOwner, vhostUserNeedReply, nil, nil)
	if ack := fe.recvUint64Reply(t, vhostUserSetOwner); ack != 0 {
		t.Fatalf("set_owner ack = %d, want 0", ack)
	}
	if ack := fe.sendUint64(t, vhostUserSetFeatures, feats&^virtioFRingEventIdx, true); ack != 0 {
		t.Fatalf("set_features ack = %d, want 0", ack)
	}

	reg := fe.allocRegion(t, 0x100000, 0x7f0000100000, 256*1024)
	if ack := fe.setMemTable(t, []*testMemRegion{reg}, true); ack != 0 {
		t.Fatalf("set_mem_table ack = %d, want 0", ack)
	}
	q := fe.setupQueue(t, 0, 64, reg, 0, false, true)

	const (
		bufBase   = uint64(0x10000)
		hdrOff    = bufBase
		idOff     = bufBase + 64
		statusOff = bufBase + 128
	)

	t.Run("get_id", func(t *testing.T) {
		putBlkHeader(reg.raw[hdrOff:], virtioBlkTGetID, 0)
		reg.raw[statusOff] = 0xff
		d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
		q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
		q.putDesc(d1, reg.gpa+idOff, MaxBlockIDBytes, vringDescFWrite|vringDescFNext, d2)
		q.putDesc(d2, reg.gpa+statusOff, 1, vringDescFWrite, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick GET_ID: %v", err)
		}
		done, err := q.waitUsed(1)
		if err != nil {
			t.Fatalf("wait GET_ID: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSOK {
			t.Errorf("GET_ID status = %d, want %d", reg.raw[statusOff], virtioBlkSOK)
		}
		if done[0].usedLen != MaxBlockIDBytes+1 {
			t.Errorf("GET_ID usedLen = %d, want %d", done[0].usedLen, MaxBlockIDBytes+1)
		}
		gotID := string(bytes.TrimRight(reg.raw[idOff:idOff+MaxBlockIDBytes], "\x00"))
		if gotID != "bowl-rootfs-12345" {
			t.Errorf("GET_ID = %q, want %q", gotID, "bowl-rootfs-12345")
		}
	})

	writePattern := bytes.Repeat([]byte("BOWL-EXT4-BLOCK!"), 256)
	readPart1Off := bufBase + 0x4000
	readPart2Off := bufBase + 0x5000

	t.Run("scatter_gather_write_read", func(t *testing.T) {
		part1Off := bufBase + 0x1000
		part2Off := bufBase + 0x2000
		copy(reg.raw[part1Off:part1Off+1536], writePattern[:1536])
		copy(reg.raw[part2Off:part2Off+2560], writePattern[1536:])
		putBlkHeader(reg.raw[hdrOff:], virtioBlkTOut, 8)
		reg.raw[statusOff] = 0xff
		d0, d1, d2, d3 := q.allocDesc(), q.allocDesc(), q.allocDesc(), q.allocDesc()
		q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
		q.putDesc(d1, reg.gpa+part1Off, 1536, vringDescFNext, d2)
		q.putDesc(d2, reg.gpa+part2Off, 2560, vringDescFNext, d3)
		q.putDesc(d3, reg.gpa+statusOff, 1, vringDescFWrite, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick OUT: %v", err)
		}
		done, err := q.waitUsed(1)
		if err != nil {
			t.Fatalf("wait OUT: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSOK || done[0].usedLen != 1 {
			t.Fatalf("OUT (status, usedLen) = (%d, %d), want (%d, 1)", reg.raw[statusOff], done[0].usedLen, virtioBlkSOK)
		}

		putBlkHeader(reg.raw[hdrOff:], virtioBlkTIn, 8)
		reg.raw[statusOff] = 0xff
		d0, d1, d2, d3 = q.allocDesc(), q.allocDesc(), q.allocDesc(), q.allocDesc()
		q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
		q.putDesc(d1, reg.gpa+readPart1Off, 2048, vringDescFWrite|vringDescFNext, d2)
		q.putDesc(d2, reg.gpa+readPart2Off, 2048, vringDescFWrite|vringDescFNext, d3)
		q.putDesc(d3, reg.gpa+statusOff, 1, vringDescFWrite, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick IN: %v", err)
		}
		done, err = q.waitUsed(1)
		if err != nil {
			t.Fatalf("wait IN: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSOK || done[0].usedLen != 4096+1 {
			t.Fatalf("IN (status, usedLen) = (%d, %d), want (%d, 4097)", reg.raw[statusOff], done[0].usedLen, virtioBlkSOK)
		}
		gotRead := append(append([]byte{}, reg.raw[readPart1Off:readPart1Off+2048]...), reg.raw[readPart2Off:readPart2Off+2048]...)
		assertBytesEqual(t, "IN payload", gotRead, writePattern)
	})

	t.Run("flush", func(t *testing.T) {
		putBlkHeader(reg.raw[hdrOff:], virtioBlkTFlush, 0)
		reg.raw[statusOff] = 0xff
		d0, d1 := q.allocDesc(), q.allocDesc()
		q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
		q.putDesc(d1, reg.gpa+statusOff, 1, vringDescFWrite, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick FLUSH: %v", err)
		}
		if _, err := q.waitUsed(1); err != nil {
			t.Fatalf("wait FLUSH: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSOK {
			t.Errorf("FLUSH status = %d, want %d", reg.raw[statusOff], virtioBlkSOK)
		}
		if got := backend.flushes.Load(); got != 1 {
			t.Errorf("backend flushes = %d, want 1", got)
		}
	})

	t.Run("discard", func(t *testing.T) {
		discOff := bufBase + 0x6000
		putBlkHeader(reg.raw[hdrOff:], virtioBlkTDiscard, 0)
		binary.LittleEndian.PutUint64(reg.raw[discOff:discOff+8], 8)
		binary.LittleEndian.PutUint32(reg.raw[discOff+8:discOff+12], 8)
		binary.LittleEndian.PutUint32(reg.raw[discOff+12:discOff+16], 0)
		reg.raw[statusOff] = 0xff
		d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
		q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
		q.putDesc(d1, reg.gpa+discOff, virtioBlkDiscardSegSize, vringDescFNext, d2)
		q.putDesc(d2, reg.gpa+statusOff, 1, vringDescFWrite, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick DISCARD: %v", err)
		}
		if _, err := q.waitUsed(1); err != nil {
			t.Fatalf("wait DISCARD: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSOK {
			t.Errorf("DISCARD status = %d, want %d", reg.raw[statusOff], virtioBlkSOK)
		}
		discarded := backend.discardRecords()
		if len(discarded) != 1 || discarded[0].off != 4096 || discarded[0].length != 4096 {
			t.Errorf("discard records = %+v, want [{off:4096 length:4096}]", discarded)
		}
		got := make([]byte, 4096)
		if _, err := backend.ReadAt(got, 4096); err != nil {
			t.Fatalf("ReadAt discarded range: %v", err)
		}
		assertBytesEqual(t, "discarded bytes", got, make([]byte, 4096))
	})

	t.Run("indirect_descriptor", func(t *testing.T) {
		indirectOff := bufBase + 0x7000
		indDataOff := bufBase + 0x8000
		want := bytes.Repeat([]byte{0x5a}, 512)
		putBlkHeader(reg.raw[hdrOff:], virtioBlkTOut, 16)
		copy(reg.raw[indDataOff:indDataOff+512], want)
		reg.raw[statusOff] = 0xff
		ind := reg.raw[indirectOff : indirectOff+3*virtqDescSize]
		binary.LittleEndian.PutUint64(ind[0:8], reg.gpa+hdrOff)
		binary.LittleEndian.PutUint32(ind[8:12], virtioBlkReqHeaderSize)
		binary.LittleEndian.PutUint16(ind[12:14], vringDescFNext)
		binary.LittleEndian.PutUint16(ind[14:16], 1)
		binary.LittleEndian.PutUint64(ind[16:24], reg.gpa+indDataOff)
		binary.LittleEndian.PutUint32(ind[24:28], 512)
		binary.LittleEndian.PutUint16(ind[28:30], vringDescFNext)
		binary.LittleEndian.PutUint16(ind[30:32], 2)
		binary.LittleEndian.PutUint64(ind[32:40], reg.gpa+statusOff)
		binary.LittleEndian.PutUint32(ind[40:44], 1)
		binary.LittleEndian.PutUint16(ind[44:46], vringDescFWrite)
		binary.LittleEndian.PutUint16(ind[46:48], 0)
		d0 := q.allocDesc()
		q.putDesc(d0, reg.gpa+indirectOff, 3*virtqDescSize, vringDescFIndirect, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick indirect: %v", err)
		}
		if _, err := q.waitUsed(1); err != nil {
			t.Fatalf("wait indirect: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSOK {
			t.Errorf("indirect OUT status = %d, want %d", reg.raw[statusOff], virtioBlkSOK)
		}
		got := make([]byte, 512)
		if _, err := backend.ReadAt(got, 16*512); err != nil {
			t.Fatalf("ReadAt indirect sector 16: %v", err)
		}
		assertBytesEqual(t, "indirect OUT data", got, want)
	})

	t.Run("unsupported_op", func(t *testing.T) {
		putBlkHeader(reg.raw[hdrOff:], 99, 0)
		reg.raw[statusOff] = 0xff
		d0, d1 := q.allocDesc(), q.allocDesc()
		q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
		q.putDesc(d1, reg.gpa+statusOff, 1, vringDescFWrite, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick UNSUPP: %v", err)
		}
		if _, err := q.waitUsed(1); err != nil {
			t.Fatalf("wait UNSUPP: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSUnsupp {
			t.Errorf("unsupported op status = %d, want %d", reg.raw[statusOff], virtioBlkSUnsupp)
		}
	})

	t.Run("out_of_bounds_read", func(t *testing.T) {
		putBlkHeader(reg.raw[hdrOff:], virtioBlkTIn, uint64(backend.Size()/512)+10)
		reg.raw[statusOff] = 0xff
		d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
		q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
		q.putDesc(d1, reg.gpa+readPart1Off, 512, vringDescFWrite|vringDescFNext, d2)
		q.putDesc(d2, reg.gpa+statusOff, 1, vringDescFWrite, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick OOB: %v", err)
		}
		if _, err := q.waitUsed(1); err != nil {
			t.Fatalf("wait OOB: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSIOErr {
			t.Errorf("OOB read status = %d, want %d", reg.raw[statusOff], virtioBlkSIOErr)
		}
	})

	t.Run("get_vring_base", func(t *testing.T) {
		if base := fe.getVringBase(t, 0); base != uint32(q.availIdx) {
			t.Errorf("get_vring_base(0) = %d, want %d", base, q.availIdx)
		}
	})
}

func TestReadOnlyBackend(t *testing.T) {
	t.Parallel()
	backend := newFakeBlockBackend(16*1024, 512, true, "ro-vol")
	initial := bytes.Repeat([]byte{0xab}, 512)
	copy(backend.data[0:512], initial)

	srv := startTestServer(t, backend)
	fe := newTestFrontend(t, srv.SocketPath())

	feats := fe.callUint64(t, vhostUserGetFeatures)
	if feats&virtioBlkFRO == 0 {
		t.Errorf("features = 0x%x, want virtioBlkFRO (0x%x) set", feats, virtioBlkFRO)
	}
	if feats&virtioBlkFDiscard != 0 {
		t.Errorf("features = 0x%x, want virtioBlkFDiscard (0x%x) unset on read-only backend", feats, virtioBlkFDiscard)
	}
	pfeats := fe.callUint64(t, vhostUserGetProtocolFeatures)
	fe.sendUint64(t, vhostUserSetProtocolFeatures, pfeats, false)
	if ack := fe.sendUint64(t, vhostUserSetFeatures, feats, true); ack != 0 {
		t.Fatalf("set_features ack = %d, want 0", ack)
	}

	reg := fe.allocRegion(t, 0x200000, 0x7f0000200000, 128*1024)
	if ack := fe.setMemTable(t, []*testMemRegion{reg}, true); ack != 0 {
		t.Fatalf("set_mem_table ack = %d, want 0", ack)
	}
	q := fe.setupQueue(t, 0, 32, reg, 0, true, true)

	const (
		hdrOff    = uint64(0x10000)
		dataOff   = uint64(0x11000)
		statusOff = uint64(0x12000)
	)

	t.Run("write_rejected", func(t *testing.T) {
		putBlkHeader(reg.raw[hdrOff:], virtioBlkTOut, 0)
		copy(reg.raw[dataOff:dataOff+512], bytes.Repeat([]byte{0xcd}, 512))
		reg.raw[statusOff] = 0xff
		d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
		q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
		q.putDesc(d1, reg.gpa+dataOff, 512, vringDescFNext, d2)
		q.putDesc(d2, reg.gpa+statusOff, 1, vringDescFWrite, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick RO OUT: %v", err)
		}
		if _, err := q.waitUsed(1); err != nil {
			t.Fatalf("wait RO OUT: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSIOErr {
			t.Errorf("RO write status = %d, want %d", reg.raw[statusOff], virtioBlkSIOErr)
		}
		assertBytesEqual(t, "RO backend sector 0", backend.data[0:512], initial)
	})

	t.Run("discard_rejected", func(t *testing.T) {
		putBlkHeader(reg.raw[hdrOff:], virtioBlkTDiscard, 0)
		binary.LittleEndian.PutUint64(reg.raw[dataOff:dataOff+8], 0)
		binary.LittleEndian.PutUint32(reg.raw[dataOff+8:dataOff+12], 1)
		binary.LittleEndian.PutUint32(reg.raw[dataOff+12:dataOff+16], 0)
		reg.raw[statusOff] = 0xff
		d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
		q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
		q.putDesc(d1, reg.gpa+dataOff, virtioBlkDiscardSegSize, vringDescFNext, d2)
		q.putDesc(d2, reg.gpa+statusOff, 1, vringDescFWrite, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick RO DISCARD: %v", err)
		}
		if _, err := q.waitUsed(1); err != nil {
			t.Fatalf("wait RO DISCARD: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSIOErr {
			t.Errorf("RO discard status = %d, want %d", reg.raw[statusOff], virtioBlkSIOErr)
		}
	})

	t.Run("read_succeeds", func(t *testing.T) {
		putBlkHeader(reg.raw[hdrOff:], virtioBlkTIn, 0)
		reg.raw[statusOff] = 0xff
		d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
		q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
		q.putDesc(d1, reg.gpa+dataOff, 512, vringDescFWrite|vringDescFNext, d2)
		q.putDesc(d2, reg.gpa+statusOff, 1, vringDescFWrite, 0)
		q.pushAvail(d0)
		if err := q.kick(); err != nil {
			t.Fatalf("kick RO IN: %v", err)
		}
		if _, err := q.waitUsed(1); err != nil {
			t.Fatalf("wait RO IN: %v", err)
		}
		if reg.raw[statusOff] != virtioBlkSOK {
			t.Errorf("RO read status = %d, want %d", reg.raw[statusOff], virtioBlkSOK)
		}
		assertBytesEqual(t, "RO read sector 0", reg.raw[dataOff:dataOff+512], initial)
	})
}

func TestAddRemoveMemRegionsAndCrossRegionIO(t *testing.T) {
	t.Parallel()
	backend := newFakeBlockBackend(64*1024, 512, false, "cross-region")
	srv := startTestServer(t, backend)
	fe := newTestFrontend(t, srv.SocketPath())

	feats := fe.callUint64(t, vhostUserGetFeatures)
	pfeats := fe.callUint64(t, vhostUserGetProtocolFeatures)
	fe.sendUint64(t, vhostUserSetProtocolFeatures, pfeats, false)
	if ack := fe.sendUint64(t, vhostUserSetFeatures, feats&^virtioFRingEventIdx, true); ack != 0 {
		t.Fatalf("set_features ack = %d, want 0", ack)
	}

	reg0 := fe.allocRegion(t, 0x100000, 0x7f1000000000, 64*1024)
	reg1 := fe.allocRegion(t, 0x110000, 0x7f2000000000, 64*1024)
	if ack := fe.addMemRegion(t, reg0, true); ack != 0 {
		t.Fatalf("addMemRegion(reg0) ack = %d, want 0", ack)
	}
	if ack := fe.addMemRegion(t, reg1, true); ack != 0 {
		t.Fatalf("addMemRegion(reg1) ack = %d, want 0", ack)
	}

	q := fe.setupQueue(t, 0, 32, reg0, 0, false, true)

	payload := make([]byte, 4096)
	for i := range payload {
		payload[i] = byte((i*7 + 3) & 0xff)
	}
	crossStart := reg0.size - 1024
	copy(reg0.raw[crossStart:], payload[:1024])
	copy(reg1.raw[0:3072], payload[1024:])

	hdrOff := uint64(0x8000)
	statusOff := uint64(0x8100)
	putBlkHeader(reg0.raw[hdrOff:], virtioBlkTOut, 4)
	reg0.raw[statusOff] = 0xff

	d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg0.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
	q.putDesc(d1, reg0.gpa+crossStart, 4096, vringDescFNext, d2)
	q.putDesc(d2, reg0.gpa+statusOff, 1, vringDescFWrite, 0)
	q.pushAvail(d0)
	if err := q.kick(); err != nil {
		t.Fatalf("kick cross-region OUT: %v", err)
	}
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait cross-region OUT: %v", err)
	}
	if reg0.raw[statusOff] != virtioBlkSOK {
		t.Fatalf("cross-region OUT status = %d, want %d", reg0.raw[statusOff], virtioBlkSOK)
	}

	clear(reg0.raw[crossStart:])
	clear(reg1.raw[0:3072])
	putBlkHeader(reg0.raw[hdrOff:], virtioBlkTIn, 4)
	reg0.raw[statusOff] = 0xff
	d0, d1, d2 = q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg0.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
	q.putDesc(d1, reg0.gpa+crossStart, 4096, vringDescFWrite|vringDescFNext, d2)
	q.putDesc(d2, reg0.gpa+statusOff, 1, vringDescFWrite, 0)
	q.pushAvail(d0)
	if err := q.kick(); err != nil {
		t.Fatalf("kick cross-region IN: %v", err)
	}
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait cross-region IN: %v", err)
	}
	if reg0.raw[statusOff] != virtioBlkSOK {
		t.Errorf("cross-region IN status = %d, want %d", reg0.raw[statusOff], virtioBlkSOK)
	}
	got := append(append([]byte{}, reg0.raw[crossStart:]...), reg1.raw[0:3072]...)
	assertBytesEqual(t, "cross-region IN payload", got, payload)

	if ack := fe.remMemRegion(t, reg1, true); ack != 0 {
		t.Errorf("remMemRegion(reg1) ack = %d, want 0", ack)
	}
	fe.send(t, vhostUserResetDevice, vhostUserNeedReply, nil, nil)
	if ack := fe.recvUint64Reply(t, vhostUserResetDevice); ack != 0 {
		t.Errorf("reset_device ack = %d, want 0", ack)
	}
	fe.send(t, vhostUserResetOwner, vhostUserNeedReply, nil, nil)
	if ack := fe.recvUint64Reply(t, vhostUserResetOwner); ack != 0 {
		t.Errorf("reset_owner ack = %d, want 0", ack)
	}
}

func TestConcurrentRequestsAndMultiQueue(t *testing.T) {
	t.Parallel()
	backend := newFakeBlockBackend(512*1024, 4096, false, "bowl-mq")
	srv := startTestServer(t, backend, WithNumQueues(2), WithMaxQueueSize(256))
	fe := newTestFrontend(t, srv.SocketPath())

	feats := fe.callUint64(t, vhostUserGetFeatures)
	pfeats := fe.callUint64(t, vhostUserGetProtocolFeatures)
	fe.sendUint64(t, vhostUserSetProtocolFeatures, pfeats, false)
	if ack := fe.sendUint64(t, vhostUserSetFeatures, feats, true); ack != 0 {
		t.Fatalf("set_features ack = %d, want 0", ack)
	}

	reg := fe.allocRegion(t, 0x400000, 0x7f4000000000, 1024*1024)
	if ack := fe.setMemTable(t, []*testMemRegion{reg}, true); ack != 0 {
		t.Fatalf("set_mem_table ack = %d, want 0", ack)
	}

	q0 := fe.setupQueue(t, 0, 128, reg, 0x0, true, true)
	q1 := fe.setupQueue(t, 1, 128, reg, 0x8000, true, true)

	const numReqsPerQueue = 24
	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	runQueueBatch := func(q *testQueue, queueNum int, memBase uint64, sectorBase uint64) {
		defer wg.Done()

		statusOffs := make([]uint64, numReqsPerQueue+1)
		for i := range numReqsPerQueue {
			slotBase := memBase + uint64(i)*4096
			hdrOff := slotBase
			dataOff := slotBase + 64
			statusOff := slotBase + 64 + 512
			statusOffs[i] = statusOff
			sector := sectorBase + uint64(i)*2
			putBlkHeader(reg.raw[hdrOff:], virtioBlkTOut, sector)
			for j := range 512 {
				reg.raw[dataOff+uint64(j)] = byte((queueNum*97 + i*13 + j) & 0xff)
			}
			reg.raw[statusOff] = 0xff
			d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
			q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
			q.putDesc(d1, reg.gpa+dataOff, 512, vringDescFNext, d2)
			q.putDesc(d2, reg.gpa+statusOff, 1, vringDescFWrite, 0)
			q.pushAvail(d0)
		}

		flushBase := memBase + uint64(numReqsPerQueue)*4096
		statusOffs[numReqsPerQueue] = flushBase + 64
		putBlkHeader(reg.raw[flushBase:], virtioBlkTFlush, 0)
		reg.raw[flushBase+64] = 0xff
		fd0, fd1 := q.allocDesc(), q.allocDesc()
		q.putDesc(fd0, reg.gpa+flushBase, virtioBlkReqHeaderSize, vringDescFNext, fd1)
		q.putDesc(fd1, reg.gpa+flushBase+64, 1, vringDescFWrite, 0)
		q.pushAvail(fd0)

		if err := q.kick(); err != nil {
			errCh <- fmt.Errorf("q%d kick out: %w", queueNum, err)
			return
		}
		if _, err := q.waitUsed(numReqsPerQueue + 1); err != nil {
			errCh <- fmt.Errorf("q%d wait out: %w", queueNum, err)
			return
		}
		for i, sOff := range statusOffs {
			if reg.raw[sOff] != virtioBlkSOK {
				errCh <- fmt.Errorf("q%d out[%d] status = %d, want %d", queueNum, i, reg.raw[sOff], virtioBlkSOK)
				return
			}
		}

		for i := range numReqsPerQueue {
			slotBase := memBase + uint64(i)*4096
			hdrOff := slotBase
			dataOff := slotBase + 1024
			statusOff := slotBase + 1024 + 512
			sector := sectorBase + uint64(i)*2
			putBlkHeader(reg.raw[hdrOff:], virtioBlkTIn, sector)
			clear(reg.raw[dataOff : dataOff+512])
			reg.raw[statusOff] = 0xff
			d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
			q.putDesc(d0, reg.gpa+hdrOff, virtioBlkReqHeaderSize, vringDescFNext, d1)
			q.putDesc(d1, reg.gpa+dataOff, 512, vringDescFWrite|vringDescFNext, d2)
			q.putDesc(d2, reg.gpa+statusOff, 1, vringDescFWrite, 0)
			q.pushAvail(d0)
		}
		if err := q.kick(); err != nil {
			errCh <- fmt.Errorf("q%d kick in: %w", queueNum, err)
			return
		}
		if _, err := q.waitUsed(numReqsPerQueue); err != nil {
			errCh <- fmt.Errorf("q%d wait in: %w", queueNum, err)
			return
		}
		for i := range numReqsPerQueue {
			slotBase := memBase + uint64(i)*4096
			dataOff := slotBase + 1024
			statusOff := slotBase + 1024 + 512
			if reg.raw[statusOff] != virtioBlkSOK {
				errCh <- fmt.Errorf("q%d in[%d] status = %d, want %d", queueNum, i, reg.raw[statusOff], virtioBlkSOK)
				return
			}
			for j := range 512 {
				want := byte((queueNum*97 + i*13 + j) & 0xff)
				if got := reg.raw[dataOff+uint64(j)]; got != want {
					errCh <- fmt.Errorf("q%d in[%d] byte %d = 0x%x, want 0x%x", queueNum, i, j, got, want)
					return
				}
			}
		}
	}

	wg.Add(2)
	go runQueueBatch(q0, 0, 0x20000, 0)
	go runQueueBatch(q1, 1, 0x60000, 200)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
	if got := backend.flushes.Load(); got != 2 {
		t.Errorf("backend flushes = %d, want 2", got)
	}
}

func TestReconnectAndClose(t *testing.T) {
	t.Parallel()
	sockPath := filepath.Join(t.TempDir(), "vhost-reconn.sock")
	backend := newFakeBlockBackend(32*1024, 512, false, "reconn-disk")
	srv, err := NewDriver().Serve(t.Context(), sockPath, backend)
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() {
		_ = srv.Close()
	})

	fe1 := newTestFrontend(t, srv.SocketPath())
	if feats := fe1.callUint64(t, vhostUserGetFeatures); feats == 0 {
		t.Fatalf("fe1 features = 0, want non-zero")
	}
	fe1.close(t)

	fe2 := newTestFrontend(t, srv.SocketPath())
	if feats := fe2.callUint64(t, vhostUserGetFeatures); feats == 0 {
		t.Fatalf("fe2 features = 0, want non-zero")
	}
	fe2.close(t)

	if err := srv.Close(); err != nil {
		t.Fatalf("first srv.Close(): %v", err)
	}
	if err := srv.Close(); err != nil {
		t.Errorf("second srv.Close(): %v", err)
	}
	if _, err := os.Stat(sockPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("os.Stat(%q) err = %v, want %v", sockPath, err, os.ErrNotExist)
	}
}
