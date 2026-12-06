//go:build !linux

package egress

import (
	"context"
	"net"
)

func spawnPlatformChild(_ context.Context, _ SupervisorConfig) (proc ChildProcess, ipcConn, eventConn net.Conn, err error) {
	return nil, nil, nil, ErrUnsupportedPlatform
}
