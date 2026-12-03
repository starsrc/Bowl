package blk

import (
	"context"
	"io/fs"
)

const (
	DefaultQueueDepth    uint16 = 64
	DefaultMaxIOBufBytes uint32 = 512 << 10
	DefaultNrHWQueues    uint16 = 1
)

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
