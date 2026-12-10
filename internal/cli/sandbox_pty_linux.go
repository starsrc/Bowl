//go:build linux

package cli

import "golang.org/x/sys/unix"

const (
	termiosGetReq = unix.TCGETS
	termiosSetReq = unix.TCSETS
)
