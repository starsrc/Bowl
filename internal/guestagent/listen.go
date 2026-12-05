package guestagent

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func ListenAddr(addr string) (net.Listener, error) {
	trimmed := strings.TrimSpace(addr)
	scheme, rest, ok := strings.Cut(trimmed, "://")
	if !ok || rest == "" {
		return nil, fmt.Errorf("%w: invalid listen addr %q", ErrInvalidArgument, addr)
	}
	switch strings.ToLower(scheme) {
	case "vsock":
		portStr := rest
		if _, after, hasColon := strings.Cut(rest, ":"); hasColon {
			portStr = after
		}
		port64, err := strconv.ParseUint(portStr, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid vsock port %q", ErrInvalidArgument, portStr)
		}
		return ListenPrivilegedVsock(uint32(port64))
	case "unix":
		if err := os.MkdirAll(filepath.Dir(rest), 0o700); err != nil {
			return nil, err
		}
		if err := os.Remove(rest); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		return net.Listen("unix", rest)
	case "tcp":
		return net.Listen("tcp", rest)
	default:
		return nil, fmt.Errorf("%w: unsupported listen scheme %q", ErrInvalidArgument, scheme)
	}
}
