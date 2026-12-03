//go:build !linux

package blk

import "context"

type unsupportedDriver struct{}

func NewDefaultDriver() Driver {
	return unsupportedDriver{}
}

func (unsupportedDriver) Attach(_ context.Context, _ DeviceConfig, _ IOHandler) (DeviceHandle, error) {
	return nil, ErrUnsupportedPlatform
}
