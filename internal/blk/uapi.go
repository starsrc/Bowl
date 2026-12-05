package blk

import (
	"unsafe"

	"github.com/starsrc/bowl/internal/disk"
)

const (
	iocNRShift   = 0
	iocTypeShift = 8
	iocSizeShift = 16
	iocDirShift  = 30

	iocWrite uint32 = 1
	iocRead  uint32 = 2
	iocRW    uint32 = iocRead | iocWrite

	ublkIoctlType uint32 = 'u'

	ublkCmdAddDev      uint32 = 0x04
	ublkCmdDelDev      uint32 = 0x05
	ublkCmdStartDev    uint32 = 0x06
	ublkCmdStopDev     uint32 = 0x07
	ublkCmdSetParams   uint32 = 0x08
	ublkCmdDelDevAsync uint32 = 0x14

	ublkIOFetchReq          uint32 = 0x20
	ublkIOCommitAndFetchReq uint32 = 0x21

	ctrlCmdSize uint32 = uint32(unsafe.Sizeof(ublksrvCtrlCmd{}))
	ioCmdSize   uint32 = uint32(unsafe.Sizeof(ublksrvIOCmd{}))
)

const (
	IoringOpNop            uint8  = 0
	IoringOpUringCmd       uint8  = 46
	IoringSetupCoopTaskrun uint32 = 1 << 8
	IoringSetupSQE128      uint32 = 1 << 10
	IoringEnterGetevents   uint32 = 1 << 0
	IoringFeatSingleMmap   uint32 = 1 << 0
	IoringSqTaskrun        uint32 = 1 << 2

	IoringOffSqRing int64 = 0
	IoringOffCqRing int64 = 0x8000000
	IoringOffSqes   int64 = 0x10000000

	UblkUCmdAddDev           uint32 = (iocRW << iocDirShift) | (ctrlCmdSize << iocSizeShift) | (ublkIoctlType << iocTypeShift) | (ublkCmdAddDev << iocNRShift)
	UblkUCmdDelDev           uint32 = (iocRW << iocDirShift) | (ctrlCmdSize << iocSizeShift) | (ublkIoctlType << iocTypeShift) | (ublkCmdDelDev << iocNRShift)
	UblkUCmdStartDev         uint32 = (iocRW << iocDirShift) | (ctrlCmdSize << iocSizeShift) | (ublkIoctlType << iocTypeShift) | (ublkCmdStartDev << iocNRShift)
	UblkUCmdStopDev          uint32 = (iocRW << iocDirShift) | (ctrlCmdSize << iocSizeShift) | (ublkIoctlType << iocTypeShift) | (ublkCmdStopDev << iocNRShift)
	UblkUCmdSetParams        uint32 = (iocRW << iocDirShift) | (ctrlCmdSize << iocSizeShift) | (ublkIoctlType << iocTypeShift) | (ublkCmdSetParams << iocNRShift)
	UblkUCmdDelDevAsync      uint32 = (iocRead << iocDirShift) | (ctrlCmdSize << iocSizeShift) | (ublkIoctlType << iocTypeShift) | (ublkCmdDelDevAsync << iocNRShift)
	UblkUIOFetchReq          uint32 = (iocRW << iocDirShift) | (ioCmdSize << iocSizeShift) | (ublkIoctlType << iocTypeShift) | (ublkIOFetchReq << iocNRShift)
	UblkUIOCommitAndFetchReq uint32 = (iocRW << iocDirShift) | (ioCmdSize << iocSizeShift) | (ublkIoctlType << iocTypeShift) | (ublkIOCommitAndFetchReq << iocNRShift)

	UblkFUserRecovery        uint64 = 1 << 3
	UblkFUserRecoveryReissue uint64 = 1 << 4
	UblkFCmdIoctlEncode      uint64 = 1 << 6

	UblkParamTypeBasic   uint32 = 1 << 0
	UblkParamTypeDiscard uint32 = 1 << 1
	UblkParamTypeDevt    uint32 = 1 << 2

	UblkAttrReadOnly uint32 = 1 << 0

	UblkIOOpRead        uint8 = 0
	UblkIOOpWrite       uint8 = 1
	UblkIOOpFlush       uint8 = 2
	UblkIOOpDiscard     uint8 = 3
	UblkIOOpWriteZeroes uint8 = 5

	UblkIOResOK    int32 = 0
	UblkIOResAbort int32 = -linuxENODEV

	UblkDevIDAuto       uint32 = ^uint32(0)
	UblkQueueIDAll      uint16 = ^uint16(0)
	UblkMaxQueueDepth   uint16 = 4096
	UblksrvCmdBufOffset int64  = 0

	ublkLogicalBSShift  uint8  = 9
	ublkPhysicalBSShift uint8  = 12
	ublkIOOptShift      uint8  = 12
	ublkIOMinShift      uint8  = 9
	ublkDiscardGran     uint32 = 4096
	ublkMaxDiscardSegs  uint16 = 1
	ublkMaxDiscardSects uint32 = uint32(disk.RootFSMaxDiscardBytes / disk.RootFSSectorSize)
)

type ioSqringOffsets struct {
	Head        uint32
	Tail        uint32
	RingMask    uint32
	RingEntries uint32
	Flags       uint32
	Dropped     uint32
	Array       uint32
	Resv1       uint32
	UserAddr    uint64
}

type ioCqringOffsets struct {
	Head        uint32
	Tail        uint32
	RingMask    uint32
	RingEntries uint32
	Overflow    uint32
	Cqes        uint32
	Flags       uint32
	Resv1       uint32
	UserAddr    uint64
}

type ioUringParams struct {
	SqEntries    uint32
	CqEntries    uint32
	Flags        uint32
	SqThreadCPU  uint32
	SqThreadIdle uint32
	Features     uint32
	WqFD         uint32
	Resv         [3]uint32
	SqOff        ioSqringOffsets
	CqOff        ioCqringOffsets
}

type ioUringSQE128 struct {
	Opcode        uint8
	Flags         uint8
	IOPrio        uint16
	FD            int32
	CmdOp         uint32
	Pad1          uint32
	Addr          uint64
	Len           uint32
	UringCmdFlags uint32
	UserData      uint64
	BufIndex      uint16
	Personality   uint16
	SpliceFDIn    int32
	Cmd           [80]byte
}

type ioUringCQE struct {
	UserData uint64
	Res      int32
	Flags    uint32
}

type ublksrvCtrlCmd struct {
	DevID      uint32
	QueueID    uint16
	Len        uint16
	Addr       uint64
	Data       [1]uint64
	DevPathLen uint16
	Pad        uint16
	Reserved   uint32
}

type ublksrvCtrlDevInfo struct {
	NrHWQueues    uint16
	QueueDepth    uint16
	State         uint16
	Pad0          uint16
	MaxIOBufBytes uint32
	DevID         uint32
	UblksrvPID    int32
	Pad1          uint32
	Flags         uint64
	UblksrvFlags  uint64
	OwnerUID      uint32
	OwnerGID      uint32
	Reserved1     uint64
	Reserved2     uint64
}

type ublksrvIODesc struct {
	OpFlags     uint32
	NrSectors   uint32
	StartSector uint64
	Addr        uint64
}

type ublksrvIOCmd struct {
	QID    uint16
	Tag    uint16
	Result int32
	Addr   uint64
}

type ublkParamBasic struct {
	Attrs            uint32
	LogicalBSShift   uint8
	PhysicalBSShift  uint8
	IOOptShift       uint8
	IOMinShift       uint8
	MaxSectors       uint32
	ChunkSectors     uint32
	DevSectors       uint64
	VirtBoundaryMask uint64
}

type ublkParamDiscard struct {
	DiscardAlignment      uint32
	DiscardGranularity    uint32
	MaxDiscardSectors     uint32
	MaxWriteZeroesSectors uint32
	MaxDiscardSegments    uint16
	Reserved0             uint16
}

type ublkParamDevt struct {
	CharMajor uint32
	CharMinor uint32
	DiskMajor uint32
	DiskMinor uint32
}

type ublkParamZoned struct {
	MaxOpenZones         uint32
	MaxActiveZones       uint32
	MaxZoneAppendSectors uint32
	Reserved             [20]uint8
}

type ublkParams struct {
	Len     uint32
	Types   uint32
	Basic   ublkParamBasic
	Discard ublkParamDiscard
	Devt    ublkParamDevt
	Zoned   ublkParamZoned
}

const (
	_ uint = uint(unsafe.Sizeof(ioSqringOffsets{})) - 40
	_ uint = 40 - uint(unsafe.Sizeof(ioSqringOffsets{}))
	_ uint = uint(unsafe.Offsetof(ioSqringOffsets{}.UserAddr)) - 32
	_ uint = 32 - uint(unsafe.Offsetof(ioSqringOffsets{}.UserAddr))

	_ uint = uint(unsafe.Sizeof(ioCqringOffsets{})) - 40
	_ uint = 40 - uint(unsafe.Sizeof(ioCqringOffsets{}))
	_ uint = uint(unsafe.Offsetof(ioCqringOffsets{}.UserAddr)) - 32
	_ uint = 32 - uint(unsafe.Offsetof(ioCqringOffsets{}.UserAddr))

	_ uint = uint(unsafe.Sizeof(ioUringParams{})) - 120
	_ uint = 120 - uint(unsafe.Sizeof(ioUringParams{}))
	_ uint = uint(unsafe.Offsetof(ioUringParams{}.SqOff)) - 40
	_ uint = 40 - uint(unsafe.Offsetof(ioUringParams{}.SqOff))
	_ uint = uint(unsafe.Offsetof(ioUringParams{}.CqOff)) - 80
	_ uint = 80 - uint(unsafe.Offsetof(ioUringParams{}.CqOff))

	_ uint = uint(unsafe.Sizeof(ioUringSQE128{})) - 128
	_ uint = 128 - uint(unsafe.Sizeof(ioUringSQE128{}))
	_ uint = uint(unsafe.Offsetof(ioUringSQE128{}.CmdOp)) - 8
	_ uint = 8 - uint(unsafe.Offsetof(ioUringSQE128{}.CmdOp))
	_ uint = uint(unsafe.Offsetof(ioUringSQE128{}.UserData)) - 32
	_ uint = 32 - uint(unsafe.Offsetof(ioUringSQE128{}.UserData))
	_ uint = uint(unsafe.Offsetof(ioUringSQE128{}.Cmd)) - 48
	_ uint = 48 - uint(unsafe.Offsetof(ioUringSQE128{}.Cmd))

	_ uint = uint(unsafe.Sizeof(ioUringCQE{})) - 16
	_ uint = 16 - uint(unsafe.Sizeof(ioUringCQE{}))
	_ uint = uint(unsafe.Offsetof(ioUringCQE{}.Res)) - 8
	_ uint = 8 - uint(unsafe.Offsetof(ioUringCQE{}.Res))
	_ uint = uint(unsafe.Offsetof(ioUringCQE{}.Flags)) - 12
	_ uint = 12 - uint(unsafe.Offsetof(ioUringCQE{}.Flags))

	_ uint = uint(unsafe.Sizeof(ublksrvCtrlCmd{})) - 32
	_ uint = 32 - uint(unsafe.Sizeof(ublksrvCtrlCmd{}))
	_ uint = uint(unsafe.Offsetof(ublksrvCtrlCmd{}.Addr)) - 8
	_ uint = 8 - uint(unsafe.Offsetof(ublksrvCtrlCmd{}.Addr))
	_ uint = uint(unsafe.Offsetof(ublksrvCtrlCmd{}.Data)) - 16
	_ uint = 16 - uint(unsafe.Offsetof(ublksrvCtrlCmd{}.Data))
	_ uint = uint(unsafe.Offsetof(ublksrvCtrlCmd{}.Reserved)) - 28
	_ uint = 28 - uint(unsafe.Offsetof(ublksrvCtrlCmd{}.Reserved))

	_ uint = uint(unsafe.Sizeof(ublksrvCtrlDevInfo{})) - 64
	_ uint = 64 - uint(unsafe.Sizeof(ublksrvCtrlDevInfo{}))
	_ uint = uint(unsafe.Offsetof(ublksrvCtrlDevInfo{}.MaxIOBufBytes)) - 8
	_ uint = 8 - uint(unsafe.Offsetof(ublksrvCtrlDevInfo{}.MaxIOBufBytes))
	_ uint = uint(unsafe.Offsetof(ublksrvCtrlDevInfo{}.DevID)) - 12
	_ uint = 12 - uint(unsafe.Offsetof(ublksrvCtrlDevInfo{}.DevID))
	_ uint = uint(unsafe.Offsetof(ublksrvCtrlDevInfo{}.Flags)) - 24
	_ uint = 24 - uint(unsafe.Offsetof(ublksrvCtrlDevInfo{}.Flags))
	_ uint = uint(unsafe.Offsetof(ublksrvCtrlDevInfo{}.Reserved2)) - 56
	_ uint = 56 - uint(unsafe.Offsetof(ublksrvCtrlDevInfo{}.Reserved2))

	_ uint = uint(unsafe.Sizeof(ublksrvIODesc{})) - 24
	_ uint = 24 - uint(unsafe.Sizeof(ublksrvIODesc{}))
	_ uint = uint(unsafe.Offsetof(ublksrvIODesc{}.StartSector)) - 8
	_ uint = 8 - uint(unsafe.Offsetof(ublksrvIODesc{}.StartSector))
	_ uint = uint(unsafe.Offsetof(ublksrvIODesc{}.Addr)) - 16
	_ uint = 16 - uint(unsafe.Offsetof(ublksrvIODesc{}.Addr))

	_ uint = uint(unsafe.Sizeof(ublksrvIOCmd{})) - 16
	_ uint = 16 - uint(unsafe.Sizeof(ublksrvIOCmd{}))
	_ uint = uint(unsafe.Offsetof(ublksrvIOCmd{}.Result)) - 4
	_ uint = 4 - uint(unsafe.Offsetof(ublksrvIOCmd{}.Result))
	_ uint = uint(unsafe.Offsetof(ublksrvIOCmd{}.Addr)) - 8
	_ uint = 8 - uint(unsafe.Offsetof(ublksrvIOCmd{}.Addr))

	_ uint = uint(unsafe.Sizeof(ublkParamBasic{})) - 32
	_ uint = 32 - uint(unsafe.Sizeof(ublkParamBasic{}))
	_ uint = uint(unsafe.Offsetof(ublkParamBasic{}.DevSectors)) - 16
	_ uint = 16 - uint(unsafe.Offsetof(ublkParamBasic{}.DevSectors))

	_ uint = uint(unsafe.Sizeof(ublkParamDiscard{})) - 20
	_ uint = 20 - uint(unsafe.Sizeof(ublkParamDiscard{}))
	_ uint = uint(unsafe.Offsetof(ublkParamDiscard{}.MaxDiscardSegments)) - 16
	_ uint = 16 - uint(unsafe.Offsetof(ublkParamDiscard{}.MaxDiscardSegments))

	_ uint = uint(unsafe.Sizeof(ublkParamDevt{})) - 16
	_ uint = 16 - uint(unsafe.Sizeof(ublkParamDevt{}))

	_ uint = uint(unsafe.Sizeof(ublkParamZoned{})) - 32
	_ uint = 32 - uint(unsafe.Sizeof(ublkParamZoned{}))

	_ uint = uint(unsafe.Sizeof(ublkParams{})) - 112
	_ uint = 112 - uint(unsafe.Sizeof(ublkParams{}))
	_ uint = uint(unsafe.Offsetof(ublkParams{}.Basic)) - 8
	_ uint = 8 - uint(unsafe.Offsetof(ublkParams{}.Basic))
	_ uint = uint(unsafe.Offsetof(ublkParams{}.Discard)) - 40
	_ uint = 40 - uint(unsafe.Offsetof(ublkParams{}.Discard))
	_ uint = uint(unsafe.Offsetof(ublkParams{}.Devt)) - 60
	_ uint = 60 - uint(unsafe.Offsetof(ublkParams{}.Devt))
	_ uint = uint(unsafe.Offsetof(ublkParams{}.Zoned)) - 76
	_ uint = 76 - uint(unsafe.Offsetof(ublkParams{}.Zoned))
)

func normalizeDeviceConfig(cfg DeviceConfig) DeviceConfig {
	if cfg.NrHWQueues == 0 {
		cfg.NrHWQueues = DefaultNrHWQueues
	}
	if cfg.NrHWQueues == 0 {
		cfg.NrHWQueues = 1
	}
	if cfg.QueueDepth == 0 {
		cfg.QueueDepth = DefaultQueueDepth
	}
	if cfg.QueueDepth > UblkMaxQueueDepth {
		cfg.QueueDepth = UblkMaxQueueDepth
	}
	if cfg.MaxIOBufBytes == 0 {
		cfg.MaxIOBufBytes = DefaultMaxIOBufBytes
	}
	return cfg
}

func buildUblkDevInfo(cfg DeviceConfig, pid int32) ublksrvCtrlDevInfo {
	cfg = normalizeDeviceConfig(cfg)
	return ublksrvCtrlDevInfo{
		NrHWQueues:    cfg.NrHWQueues,
		QueueDepth:    cfg.QueueDepth,
		MaxIOBufBytes: cfg.MaxIOBufBytes,
		DevID:         UblkDevIDAuto,
		UblksrvPID:    pid,
		Flags:         UblkFCmdIoctlEncode,
	}
}

func buildUblkParams(cfg DeviceConfig) ublkParams {
	cfg = normalizeDeviceConfig(cfg)
	var attrs uint32
	if cfg.ReadOnly {
		attrs |= UblkAttrReadOnly
	}
	maxSectors := cfg.MaxIOBufBytes / uint32(disk.RootFSSectorSize)
	if maxSectors == 0 {
		maxSectors = 1
	}
	return ublkParams{
		Len:   uint32(unsafe.Sizeof(ublkParams{})),
		Types: UblkParamTypeBasic | UblkParamTypeDiscard,
		Basic: ublkParamBasic{
			Attrs:           attrs,
			LogicalBSShift:  ublkLogicalBSShift,
			PhysicalBSShift: ublkPhysicalBSShift,
			IOOptShift:      ublkIOOptShift,
			IOMinShift:      ublkIOMinShift,
			MaxSectors:      maxSectors,
			DevSectors:      cfg.VirtualSizeBytes / disk.RootFSSectorSize,
		},
		Discard: ublkParamDiscard{
			DiscardAlignment:      0,
			DiscardGranularity:    ublkDiscardGran,
			MaxDiscardSectors:     ublkMaxDiscardSects,
			MaxWriteZeroesSectors: ublkMaxDiscardSects,
			MaxDiscardSegments:    ublkMaxDiscardSegs,
		},
	}
}
