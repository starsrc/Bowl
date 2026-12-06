package guestagent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/guestproto"
)

const (
	defaultPreviewDialTimeout = 5 * time.Second
	previewCopyBufferSize     = 32 * 1024
)

type managedPreviewTunnel struct {
	id        uint64
	conn      net.Conn
	stream    *guestproto.Stream
	cancel    context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once
}

func (t *managedPreviewTunnel) close() {
	if t == nil {
		return
	}
	t.closeOnce.Do(func() {
		t.cancel()
		_ = t.conn.Close()
		_ = t.stream.Reset("agent shutdown")
	})
	<-t.done
}

func (a *Agent) removePreviewTunnel(id uint64, tunnel *managedPreviewTunnel) {
	a.mu.Lock()
	if cur, ok := a.previewTunnels[id]; ok && cur == tunnel {
		delete(a.previewTunnels, id)
	}
	a.mu.Unlock()
}

func (a *Agent) dialPreviewLoopback(ctx context.Context, port uint16) (net.Conn, error) {
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port)))
	if a.cfg.PreviewDialer != nil {
		return a.cfg.PreviewDialer(ctx, "tcp", addr)
	}
	d := net.Dialer{Timeout: defaultPreviewDialTimeout}
	return d.DialContext(ctx, "tcp", addr)
}

func (a *Agent) handlePreviewDial(ctx context.Context, req guestproto.PreviewDialRequest) (guestproto.PreviewDialResponse, error) {
	if req.Port == 0 {
		return guestproto.PreviewDialResponse{}, fmt.Errorf("%w: preview port must be between 1 and 65535", ErrInvalidArgument)
	}
	if a.isQuiesced() {
		return guestproto.PreviewDialResponse{}, ErrAgentQuiesced
	}

	a.mu.Lock()
	if a.shuttingDn {
		a.mu.Unlock()
		return guestproto.PreviewDialResponse{}, ErrAgentShuttingDown
	}
	if len(a.previewTunnels)+a.previewInFlight >= a.cfg.MaxPreviewStreams {
		a.mu.Unlock()
		return guestproto.PreviewDialResponse{}, ErrPreviewStreamLimitReached
	}
	a.previewInFlight++
	a.mu.Unlock()

	reserved := true
	defer func() {
		if reserved {
			a.mu.Lock()
			a.previewInFlight--
			a.mu.Unlock()
		}
	}()

	mux, err := a.currentDataMux(ctx)
	if err != nil {
		return guestproto.PreviewDialResponse{}, err
	}

	conn, err := a.dialPreviewLoopback(ctx, req.Port)
	if err != nil {
		return guestproto.PreviewDialResponse{}, err
	}

	streamID := a.allocStreamID()
	stream := mux.OpenStream(streamID)
	tunnelCtx, cancel := context.WithCancel(context.Background())
	tunnel := &managedPreviewTunnel{
		id:     streamID,
		conn:   conn,
		stream: stream,
		cancel: cancel,
		done:   make(chan struct{}),
	}

	a.mu.Lock()
	a.previewInFlight--
	reserved = false
	if a.shuttingDn {
		a.mu.Unlock()
		cancel()
		_ = conn.Close()
		_ = stream.Close()
		return guestproto.PreviewDialResponse{}, ErrAgentShuttingDown
	}
	a.previewTunnels[streamID] = tunnel
	a.mu.Unlock()

	a.startPreviewBridge(tunnelCtx, tunnel)

	return guestproto.PreviewDialResponse{StreamID: streamID}, nil
}

func (a *Agent) startPreviewBridge(tunnelCtx context.Context, tunnel *managedPreviewTunnel) {
	var wg sync.WaitGroup

	wg.Go(func() {
		buf := make([]byte, previewCopyBufferSize)
		for {
			n, rErr := tunnel.stream.ReadContext(tunnelCtx, buf)
			if n > 0 {
				if _, wErr := tunnel.conn.Write(buf[:n]); wErr != nil {
					_ = tunnel.stream.Reset(wErr.Error())
					tunnel.cancel()
					_ = tunnel.conn.Close()
					return
				}
			}
			if rErr != nil {
				if errors.Is(rErr, io.EOF) {
					if cw, ok := tunnel.conn.(interface{ CloseWrite() error }); ok {
						_ = cw.CloseWrite()
					}
					return
				}
				tunnel.cancel()
				_ = tunnel.conn.Close()
				return
			}
		}
	})

	wg.Go(func() {
		buf := make([]byte, previewCopyBufferSize)
		for {
			n, rErr := tunnel.conn.Read(buf)
			if n > 0 {
				if _, wErr := tunnel.stream.WriteContext(tunnelCtx, buf[:n]); wErr != nil {
					tunnel.cancel()
					_ = tunnel.conn.Close()
					return
				}
			}
			if rErr != nil {
				if errors.Is(rErr, io.EOF) {
					if tunnelCtx.Err() == nil {
						_ = tunnel.stream.CloseWrite()
					}
					return
				}
				if tunnelCtx.Err() == nil && !errors.Is(rErr, net.ErrClosed) {
					_ = tunnel.stream.Reset(rErr.Error())
				}
				tunnel.cancel()
				return
			}
		}
	})

	go func() {
		defer close(tunnel.done)
		wg.Wait()
		a.removePreviewTunnel(tunnel.id, tunnel)
		_ = tunnel.conn.Close()
		_ = tunnel.stream.Close()
		tunnel.cancel()
	}()
}
