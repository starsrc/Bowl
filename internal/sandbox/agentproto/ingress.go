package agentproto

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
	IngressHandshakeMaxLineBytes = 64
	IngressHandshakeTimeout      = 5 * time.Second
)

func ReadLineExact(r io.Reader, limit int) (string, error) {
	if limit <= 0 {
		return "", fmt.Errorf("line exceeds %d bytes", limit)
	}
	var buf [1]byte
	out := make([]byte, 0, min(limit, 32))
	for len(out) < limit {
		n, err := r.Read(buf[:])
		if n > 0 {
			out = append(out, buf[0])
			if buf[0] == '\n' {
				return string(out), nil
			}
		}
		if err != nil {
			return string(out), err
		}
	}
	return string(out), fmt.Errorf("line exceeds %d bytes", limit)
}

func ParseIngressOpen(line string) (uint16, error) {
	if !strings.HasSuffix(line, "\n") {
		return 0, fmt.Errorf("%w: ingress open line missing newline", ErrInvalidRequest)
	}
	trimmed := strings.TrimRight(line, "\r\n")
	portStr, ok := strings.CutPrefix(trimmed, "OPEN ")
	if !ok {
		return 0, fmt.Errorf("%w: ingress open line missing OPEN prefix", ErrInvalidRequest)
	}
	if portStr == "" || strings.ContainsAny(portStr, " \t") {
		return 0, fmt.Errorf("%w: invalid ingress open port %q", ErrInvalidRequest, portStr)
	}
	n, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil || n == 0 {
		return 0, fmt.Errorf("%w: invalid ingress open port %q", ErrInvalidRequest, portStr)
	}
	return uint16(n), nil
}

func HandshakeIngress(ctx context.Context, conn net.Conn, guestPort uint16) (retErr error) {
	if ctx == nil {
		return ErrNilContext
	}
	if conn == nil {
		return fmt.Errorf("%w: nil connection", ErrInvalidRequest)
	}
	if guestPort == 0 {
		return fmt.Errorf("%w: guest port must be non-zero", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	deadline := time.Now().Add(IngressHandshakeTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return fmt.Errorf("set handshake deadline: %w", err)
	}

	var (
		fired chan struct{}
		stop  func() bool
	)
	if ctx.Done() != nil {
		fired = make(chan struct{})
		stop = context.AfterFunc(ctx, func() {
			defer close(fired)
			_ = conn.SetDeadline(aLongTimeAgo)
		})
	}
	defer func() {
		if stop != nil && !stop() {
			<-fired
		}
		if err := conn.SetDeadline(time.Time{}); err != nil && retErr == nil {
			retErr = fmt.Errorf("clear handshake deadline: %w", err)
		}
	}()

	cmd := fmt.Sprintf("OPEN %d\n", guestPort)
	if err := writeFull(conn, []byte(cmd)); err != nil {
		if ctxErr := contextDeadlineOrErr(ctx, err); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("write open: %w", err)
	}

	line, err := ReadLineExact(conn, IngressHandshakeMaxLineBytes)
	if err != nil {
		if ctxErr := contextDeadlineOrErr(ctx, err); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("read response: %w", err)
	}

	trimmed := strings.TrimRight(line, "\r\n")
	if trimmed != "OK" {
		return fmt.Errorf("unexpected response %q", trimmed)
	}
	return nil
}
