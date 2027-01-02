//go:build !linux && !darwin

package main

import (
	"context"
	"io"
)

func setupLocalTTY(context.Context, io.Reader, func(uint16, uint16)) (uint16, uint16, func()) {
	return 0, 0, func() {}
}
