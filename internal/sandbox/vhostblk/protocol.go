package vhostblk

import (
	"encoding/binary"
	"fmt"
)

const (
	DefaultBlockSize uint32 = 512
	MaxMemSlots      uint64 = 32
	MaxBlockIDBytes         = 20
)

const (
	vhostUserVersion     uint32 = 0x1
	vhostUserVersionMask uint32 = 0x3
	vhostUserReplyFlag   uint32 = 0x4
	vhostUserNeedReply   uint32 = 0x8
)

const (
	vhostUserHeaderSize       = 12
	vhostUserMemoryRegionSize = 32
	vhostUserVringStateSize   = 8
	vhostUserVringAddrSize    = 40
	vhostUserConfigHeaderSize = 12
	vhostUserConfigMaxSize    = 256
	vhostUserSingleMemRegSize = 40
	vhostUserMaxPayloadSize   = 64 * 1024

	vhostUserVringIdxMask  uint64 = 0xff
	vhostUserVringNoFDMask uint64 = 1 << 8
)

const (
	vhostUserGetFeatures         uint32 = 1
	vhostUserSetFeatures         uint32 = 2
	vhostUserSetOwner            uint32 = 3
	vhostUserResetOwner          uint32 = 4
	vhostUserSetMemTable         uint32 = 5
	vhostUserSetLogBase          uint32 = 6
	vhostUserSetLogFD            uint32 = 7
	vhostUserSetVringNum         uint32 = 8
	vhostUserSetVringAddr        uint32 = 9
	vhostUserSetVringBase        uint32 = 10
	vhostUserGetVringBase        uint32 = 11
	vhostUserSetVringKick        uint32 = 12
	vhostUserSetVringCall        uint32 = 13
	vhostUserSetVringErr         uint32 = 14
	vhostUserGetProtocolFeatures uint32 = 15
	vhostUserSetProtocolFeatures uint32 = 16
	vhostUserGetQueueNum         uint32 = 17
	vhostUserSetVringEnable      uint32 = 18
	vhostUserGetConfig           uint32 = 24
	vhostUserSetConfig           uint32 = 25
	vhostUserResetDevice         uint32 = 34
	vhostUserGetMaxMemSlots      uint32 = 36
	vhostUserAddMemRegion        uint32 = 37
	vhostUserRemMemRegion        uint32 = 38
	vhostUserSetStatus           uint32 = 39
	vhostUserGetStatus           uint32 = 40
)

const (
	vhostUserProtocolFMQ                uint64 = 1 << 0
	vhostUserProtocolFReplyAck          uint64 = 1 << 3
	vhostUserProtocolFConfig            uint64 = 1 << 9
	vhostUserProtocolFResetDevice       uint64 = 1 << 13
	vhostUserProtocolFConfigureMemSlots uint64 = 1 << 15
	vhostUserProtocolFStatus            uint64 = 1 << 16
)

const (
	virtioBlkSectorSize        = 512
	virtioBlkConfigSize        = 60
	virtioBlkReqHeaderSize     = 16
	virtioBlkDiscardSegSize    = 16
	virtqDescSize              = 16
	virtioBlkMaxSegmentSize    = 1 << 20
	virtioBlkMaxDiscardSectors = 1 << 22
	virtioBlkMaxDiscardSeg     = 128
)

const (
	virtioBlkFSizeMax          uint64 = 1 << 1
	virtioBlkFSegMax           uint64 = 1 << 2
	virtioBlkFRO               uint64 = 1 << 5
	virtioBlkFBlkSize          uint64 = 1 << 6
	virtioBlkFFlush            uint64 = 1 << 9
	virtioBlkFMQ               uint64 = 1 << 12
	virtioBlkFDiscard          uint64 = 1 << 13
	virtioFRingIndirect        uint64 = 1 << 28
	virtioFRingEventIdx        uint64 = 1 << 29
	vhostUserFProtocolFeatures uint64 = 1 << 30
	virtioFVersion1            uint64 = 1 << 32
)

const (
	virtioBlkTIn      uint32 = 0
	virtioBlkTOut     uint32 = 1
	virtioBlkTFlush   uint32 = 4
	virtioBlkTGetID   uint32 = 8
	virtioBlkTDiscard uint32 = 11
)

const (
	virtioBlkSOK     uint8 = 0
	virtioBlkSIOErr  uint8 = 1
	virtioBlkSUnsupp uint8 = 2
)

const (
	vringDescFNext     uint16 = 1
	vringDescFWrite    uint16 = 2
	vringDescFIndirect uint16 = 4

	vringAvailFNoInterrupt uint16 = 1
)

type vhostUserHeader struct {
	Request uint32
	Flags   uint32
	Size    uint32
}

func (h vhostUserHeader) encodeInto(dst []byte) {
	binary.LittleEndian.PutUint32(dst[0:4], h.Request)
	binary.LittleEndian.PutUint32(dst[4:8], h.Flags)
	binary.LittleEndian.PutUint32(dst[8:12], h.Size)
}

func (h vhostUserHeader) encode() []byte {
	buf := make([]byte, vhostUserHeaderSize)
	h.encodeInto(buf)
	return buf
}

func decodeVhostUserHeader(b []byte) (vhostUserHeader, error) {
	if len(b) < vhostUserHeaderSize {
		return vhostUserHeader{}, fmt.Errorf("%w: short header: got %d, want >= %d", ErrProtocol, len(b), vhostUserHeaderSize)
	}
	return vhostUserHeader{
		Request: binary.LittleEndian.Uint32(b[0:4]),
		Flags:   binary.LittleEndian.Uint32(b[4:8]),
		Size:    binary.LittleEndian.Uint32(b[8:12]),
	}, nil
}

type vhostUserMemoryRegion struct {
	GuestPhysAddr uint64
	MemorySize    uint64
	UserspaceAddr uint64
	MmapOffset    uint64
}

func decodeVhostUserMemoryRegion(b []byte) (vhostUserMemoryRegion, error) {
	if len(b) < vhostUserMemoryRegionSize {
		return vhostUserMemoryRegion{}, fmt.Errorf("%w: short memory region: got %d, want >= %d", ErrProtocol, len(b), vhostUserMemoryRegionSize)
	}
	return vhostUserMemoryRegion{
		GuestPhysAddr: binary.LittleEndian.Uint64(b[0:8]),
		MemorySize:    binary.LittleEndian.Uint64(b[8:16]),
		UserspaceAddr: binary.LittleEndian.Uint64(b[16:24]),
		MmapOffset:    binary.LittleEndian.Uint64(b[24:32]),
	}, nil
}

type vhostUserVringState struct {
	Index uint32
	Num   uint32
}

func (s vhostUserVringState) encode() []byte {
	buf := make([]byte, vhostUserVringStateSize)
	binary.LittleEndian.PutUint32(buf[0:4], s.Index)
	binary.LittleEndian.PutUint32(buf[4:8], s.Num)
	return buf
}

func decodeVhostUserVringState(b []byte) (vhostUserVringState, error) {
	if len(b) != vhostUserVringStateSize {
		return vhostUserVringState{}, fmt.Errorf("%w: invalid vring state size: got %d, want %d", ErrProtocol, len(b), vhostUserVringStateSize)
	}
	return vhostUserVringState{
		Index: binary.LittleEndian.Uint32(b[0:4]),
		Num:   binary.LittleEndian.Uint32(b[4:8]),
	}, nil
}

type vhostUserVringAddr struct {
	Index         uint32
	Flags         uint32
	DescUserAddr  uint64
	UsedUserAddr  uint64
	AvailUserAddr uint64
	LogGuestAddr  uint64
}

func decodeVhostUserVringAddr(b []byte) (vhostUserVringAddr, error) {
	if len(b) != vhostUserVringAddrSize {
		return vhostUserVringAddr{}, fmt.Errorf("%w: invalid vring addr size: got %d, want %d", ErrProtocol, len(b), vhostUserVringAddrSize)
	}
	return vhostUserVringAddr{
		Index:         binary.LittleEndian.Uint32(b[0:4]),
		Flags:         binary.LittleEndian.Uint32(b[4:8]),
		DescUserAddr:  binary.LittleEndian.Uint64(b[8:16]),
		UsedUserAddr:  binary.LittleEndian.Uint64(b[16:24]),
		AvailUserAddr: binary.LittleEndian.Uint64(b[24:32]),
		LogGuestAddr:  binary.LittleEndian.Uint64(b[32:40]),
	}, nil
}

type virtioBlkConfig struct {
	Capacity               uint64
	SizeMax                uint32
	SegMax                 uint32
	Cylinders              uint16
	Heads                  uint8
	Sectors                uint8
	BlkSize                uint32
	PhysicalBlockExp       uint8
	AlignmentOffset        uint8
	MinIOSize              uint16
	OptIOSize              uint32
	Writeback              uint8
	Unused0                uint8
	NumQueues              uint16
	MaxDiscardSectors      uint32
	MaxDiscardSeg          uint32
	DiscardSectorAlignment uint32
	MaxWriteZeroesSectors  uint32
	MaxWriteZeroesSeg      uint32
	WriteZeroesMayUnmap    uint8
}

func buildBlkConfig(backend BlockBackend, numQueues, maxQueueSize uint16) virtioBlkConfig {
	size := max(backend.Size(), 0)
	capacity := uint64(size) / virtioBlkSectorSize
	blkSize := backend.BlockSize()
	if blkSize == 0 {
		blkSize = DefaultBlockSize
	}
	if numQueues == 0 {
		numQueues = 1
	}
	segMax := uint32(maxQueueSize)
	if segMax > 2 {
		segMax -= 2
	} else {
		segMax = 1
	}
	discardAlign := blkSize / virtioBlkSectorSize
	if discardAlign == 0 {
		discardAlign = 1
	}
	maxDiscard := uint32(min(capacity, virtioBlkMaxDiscardSectors))
	maxDiscardSeg := uint32(virtioBlkMaxDiscardSeg)
	if backend.ReadOnly() {
		maxDiscard = 0
		maxDiscardSeg = 0
		discardAlign = 0
	}
	return virtioBlkConfig{
		Capacity:               capacity,
		SizeMax:                virtioBlkMaxSegmentSize,
		SegMax:                 segMax,
		BlkSize:                blkSize,
		Writeback:              1,
		NumQueues:              numQueues,
		MaxDiscardSectors:      maxDiscard,
		MaxDiscardSeg:          maxDiscardSeg,
		DiscardSectorAlignment: discardAlign,
	}
}

func (c virtioBlkConfig) encode() []byte {
	buf := make([]byte, virtioBlkConfigSize)
	binary.LittleEndian.PutUint64(buf[0:8], c.Capacity)
	binary.LittleEndian.PutUint32(buf[8:12], c.SizeMax)
	binary.LittleEndian.PutUint32(buf[12:16], c.SegMax)
	binary.LittleEndian.PutUint16(buf[16:18], c.Cylinders)
	buf[18] = c.Heads
	buf[19] = c.Sectors
	binary.LittleEndian.PutUint32(buf[20:24], c.BlkSize)
	buf[24] = c.PhysicalBlockExp
	buf[25] = c.AlignmentOffset
	binary.LittleEndian.PutUint16(buf[26:28], c.MinIOSize)
	binary.LittleEndian.PutUint32(buf[28:32], c.OptIOSize)
	buf[32] = c.Writeback
	buf[33] = c.Unused0
	binary.LittleEndian.PutUint16(buf[34:36], c.NumQueues)
	binary.LittleEndian.PutUint32(buf[36:40], c.MaxDiscardSectors)
	binary.LittleEndian.PutUint32(buf[40:44], c.MaxDiscardSeg)
	binary.LittleEndian.PutUint32(buf[44:48], c.DiscardSectorAlignment)
	binary.LittleEndian.PutUint32(buf[48:52], c.MaxWriteZeroesSectors)
	binary.LittleEndian.PutUint32(buf[52:56], c.MaxWriteZeroesSeg)
	buf[56] = c.WriteZeroesMayUnmap
	return buf
}

type virtqDesc struct {
	addr  uint64
	len   uint32
	flags uint16
	next  uint16
}

func decodeVirtqDesc(b [virtqDescSize]byte) virtqDesc {
	return virtqDesc{
		addr:  binary.LittleEndian.Uint64(b[0:8]),
		len:   binary.LittleEndian.Uint32(b[8:12]),
		flags: binary.LittleEndian.Uint16(b[12:14]),
		next:  binary.LittleEndian.Uint16(b[14:16]),
	}
}

type virtioBlkReqHeader struct {
	reqType uint32
	sector  uint64
}

func decodeVirtioBlkReqHeader(b [virtioBlkReqHeaderSize]byte) virtioBlkReqHeader {
	return virtioBlkReqHeader{
		reqType: binary.LittleEndian.Uint32(b[0:4]),
		sector:  binary.LittleEndian.Uint64(b[8:16]),
	}
}

type virtioBlkDiscardSeg struct {
	sector     uint64
	numSectors uint32
	flags      uint32
}

func decodeVirtioBlkDiscardSeg(b [virtioBlkDiscardSegSize]byte) virtioBlkDiscardSeg {
	return virtioBlkDiscardSeg{
		sector:     binary.LittleEndian.Uint64(b[0:8]),
		numSectors: binary.LittleEndian.Uint32(b[8:12]),
		flags:      binary.LittleEndian.Uint32(b[12:16]),
	}
}

func supportedDeviceFeatures(backend BlockBackend, numQueues uint16) uint64 {
	feats := virtioBlkFSizeMax |
		virtioBlkFSegMax |
		virtioBlkFBlkSize |
		virtioBlkFFlush |
		virtioFRingIndirect |
		virtioFRingEventIdx |
		vhostUserFProtocolFeatures |
		virtioFVersion1
	if numQueues > 1 {
		feats |= virtioBlkFMQ
	}
	if backend.ReadOnly() {
		feats |= virtioBlkFRO
	} else {
		feats |= virtioBlkFDiscard
	}
	return feats
}

func supportedProtocolFeatures() uint64 {
	return vhostUserProtocolFMQ |
		vhostUserProtocolFReplyAck |
		vhostUserProtocolFConfig |
		vhostUserProtocolFResetDevice |
		vhostUserProtocolFConfigureMemSlots |
		vhostUserProtocolFStatus
}
