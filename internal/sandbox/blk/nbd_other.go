//go:build !linux

package blk

import (
	"context"
	"errors"
)

var errNBDUnsupported = errors.New("blk: nbd is only supported on linux")

type NBDPool struct{}

type NBDAttachment struct {
	DevicePath string
}

func NewNBDPool(int) (*NBDPool, error) {
	return nil, errNBDUnsupported
}

func (*NBDPool) Attach(context.Context, *COWDisk) (*NBDAttachment, error) {
	return nil, errNBDUnsupported
}

func (*NBDAttachment) Sync() error {
	return errNBDUnsupported
}

func (*NBDAttachment) Detach() error {
	return errNBDUnsupported
}
