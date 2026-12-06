//go:build !linux

package egress

import (
	"context"
	"net"
)

func spawnPlatformChild(_ context.Context, _ SupervisorConfig) (ChildProcess, net.Conn, error) {
	return nil, nil, ErrUnsupportedPlatform
}
