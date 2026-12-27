package vmm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

const maxFirecrackerVsockHandshakeLineBytes = 256

var aLongTimeAgo = time.Unix(1, 0)

func DialFirecrackerVsock(ctx context.Context, udsPath string, port uint32) (net.Conn, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if udsPath == "" {
		return nil, fmt.Errorf("%w: empty vsock uds path", ErrInvalidConfig)
	}
	if port == 0 {
		port = agentproto.DefaultPort
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", udsPath)
	if err != nil {
		return nil, err
	}
	if err := handshakeFirecrackerVsock(ctx, conn, port); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func handshakeFirecrackerVsock(ctx context.Context, conn net.Conn, port uint32) (retErr error) {
	if ctx == nil {
		return ErrNilContext
	}
	if conn == nil {
		return fmt.Errorf("%w: nil connection", ErrInvalidConfig)
	}
	if port == 0 {
		port = agentproto.DefaultPort
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if dl, has := ctx.Deadline(); has {
		if err := conn.SetDeadline(dl); err != nil {
			return fmt.Errorf("%w: set deadline: %w", ErrHandshakeFailed, err)
		}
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
			retErr = fmt.Errorf("%w: clear deadline: %w", ErrHandshakeFailed, err)
		}
	}()

	cmd := fmt.Sprintf("CONNECT %d\n", port)
	if _, err := io.WriteString(conn, cmd); err != nil {
		if ctxErr := contextDeadlineOrErr(ctx, err); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("%w: write connect: %v", ErrHandshakeFailed, err)
	}

	line, err := agentproto.ReadLineExact(conn, maxFirecrackerVsockHandshakeLineBytes)
	if err != nil {
		if ctxErr := contextDeadlineOrErr(ctx, err); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("%w: read response: %v", ErrHandshakeFailed, err)
	}

	trimmed := strings.TrimRight(line, "\r\n")
	if rest, ok := strings.CutPrefix(trimmed, "OK "); !ok || rest == "" {
		return fmt.Errorf("%w: unexpected response %q", ErrHandshakeFailed, trimmed)
	}
	return nil
}

func contextDeadlineOrErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		if _, has := ctx.Deadline(); has {
			return context.DeadlineExceeded
		}
	}
	return nil
}
