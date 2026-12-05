package guestproto

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	maxHandshakeLineBytes = 256
	defaultHybridHostPort = 1073741824
)

func HandshakeHybridVsock(ctx context.Context, conn net.Conn, guestPort uint32) error {
	if err := ValidatePrivilegedPort(guestPort); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
		defer func() { _ = conn.SetDeadline(time.Time{}) }()
	}
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
	})
	defer stopCancel()

	req := "CONNECT " + strconv.FormatUint(uint64(guestPort), 10) + "\n"
	if err := writeAll(conn, []byte(req)); err != nil {
		return fmt.Errorf("%w: write connect: %w", ErrHandshakeFailed, err)
	}
	line, err := readBoundedLine(conn, maxHandshakeLineBytes)
	if err != nil {
		return fmt.Errorf("%w: read reply: %w", ErrHandshakeFailed, err)
	}
	trimmed := strings.TrimSpace(line)
	if trimmed != "OK" && !strings.HasPrefix(trimmed, "OK ") {
		return fmt.Errorf("%w: unexpected reply %q", ErrHandshakeFailed, trimmed)
	}
	return nil
}

func DialHybridVsock(ctx context.Context, udsPath string, guestPort uint32) (net.Conn, error) {
	if err := ValidatePrivilegedPort(guestPort); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", udsPath)
	if err != nil {
		return nil, err
	}
	if err := HandshakeHybridVsock(ctx, conn, guestPort); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func AcceptHybridVsock(conn net.Conn) (uint32, error) {
	line, err := readBoundedLine(conn, maxHandshakeLineBytes)
	if err != nil {
		return 0, fmt.Errorf("%w: read connect: %w", ErrHandshakeFailed, err)
	}
	trimmed := strings.TrimSpace(line)
	portStr, ok := strings.CutPrefix(trimmed, "CONNECT ")
	if !ok {
		return 0, fmt.Errorf("%w: malformed connect line %q", ErrHandshakeFailed, trimmed)
	}
	port64, err := strconv.ParseUint(strings.TrimSpace(portStr), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid port %q", ErrHandshakeFailed, portStr)
	}
	port := uint32(port64)
	if err := ValidatePrivilegedPort(port); err != nil {
		return 0, err
	}
	reply := "OK " + strconv.Itoa(defaultHybridHostPort) + "\n"
	if err := writeAll(conn, []byte(reply)); err != nil {
		return 0, fmt.Errorf("%w: write ok: %w", ErrHandshakeFailed, err)
	}
	return port, nil
}

func readBoundedLine(r io.Reader, maxLen int) (string, error) {
	buf := make([]byte, 0, 64)
	var b [1]byte
	for len(buf) < maxLen {
		n, err := r.Read(b[:])
		if n > 0 {
			buf = append(buf, b[0])
			if b[0] == '\n' {
				return string(buf), nil
			}
		}
		if err != nil {
			return "", err
		}
	}
	return "", fmt.Errorf("%w: line exceeds %d bytes", ErrHandshakeFailed, maxLen)
}
