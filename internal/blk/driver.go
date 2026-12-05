package blk

import (
	"context"
	"io/fs"
	"runtime"
)

const (
	DefaultQueueDepth    uint16 = 32
	DefaultMaxIOBufBytes uint32 = 128 << 10
	maxDefaultHWQueues   uint16 = 4
)

var DefaultNrHWQueues = defaultNrHWQueuesForCPU(runtime.NumCPU())

func defaultNrHWQueuesForCPU(numCPU int) uint16 {
	if numCPU <= 1 {
		return 1
	}
	if numCPU >= int(maxDefaultHWQueues) {
		return maxDefaultHWQueues
	}
	return uint16(numCPU)
}

type DeviceConfig struct {
	VirtualSizeBytes uint64
	ReadOnly         bool
	QueueDepth       uint16
	MaxIOBufBytes    uint32
	NrHWQueues       uint16
	ChmodDevice      func(path string, mode fs.FileMode) error
}

type IORequest struct {
	Op          uint8
	Flags       uint32
	StartSector uint64
	NrSectors   uint32
	Buf         []byte
}

type IOHandler func(ctx context.Context, req IORequest) int32

type DeviceHandle interface {
	DeviceID() uint32
	DevicePath() string
	Stop(ctx context.Context) error
	Wait() <-chan struct{}
}

type Driver interface {
	Attach(ctx context.Context, cfg DeviceConfig, handler IOHandler) (DeviceHandle, error)
}
