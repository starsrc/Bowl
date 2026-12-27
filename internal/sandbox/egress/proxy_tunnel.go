package egress

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"
)

func (p *sandboxProxy) handleConnect(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	host, port, err := parseTargetHostPort(r.Host, r.URL.Host, 443)
	if err != nil {
		http.Error(w, "bad CONNECT target", http.StatusBadRequest)
		return
	}

	snap := p.currentSnapshot()
	if snap == nil || snap.policy == nil {
		http.Error(w, "egress policy denied", http.StatusForbidden)
		return
	}

	if action, reason := snap.policy.checkStage1("connect", host, port); action != ActionAllow {
		ev := p.newAuditEvent(start, "connect", http.MethodConnect, host, port)
		ev.Decision = ActionDeny
		ev.Reason = reason
		ev.StatusCode = http.StatusForbidden
		p.recordAudit(r.Context(), snap, ev)
		http.Error(w, "egress policy denied", http.StatusForbidden)
		return
	}

	if !p.acquireTunnelSlot() {
		ev := p.newAuditEvent(start, "connect", http.MethodConnect, host, port)
		ev.Decision = ActionDeny
		ev.Reason = "too_many_tunnels"
		ev.StatusCode = http.StatusTooManyRequests
		p.recordAudit(r.Context(), snap, ev)
		http.Error(w, "too many concurrent tunnels", http.StatusTooManyRequests)
		return
	}
	defer p.releaseTunnelSlot()

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "upstream connection failed", http.StatusInternalServerError)
		return
	}
	clientConn, clientBuf, err := hijacker.Hijack()
	if err != nil {
		return
	}

	if !p.beginTunnel(clientConn) {
		_ = clientConn.Close()
		return
	}
	defer p.endTunnel(clientConn)
	defer clientConn.Close()

	if _, err := io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}

	if len(snap.secretsForHost(host)) > 0 && p.ca != nil {
		p.serveMITM(r.Context(), start, clientConn, clientBuf, host, port)
		return
	}

	p.servePassthrough(r.Context(), start, clientConn, clientBuf, host, port)
}

func (p *sandboxProxy) servePassthrough(
	ctx context.Context,
	start time.Time,
	clientConn net.Conn,
	clientBuf *bufio.ReadWriter,
	host string,
	port int,
) {
	var clientReader io.Reader = clientConn
	if clientBuf != nil && clientBuf.Reader.Buffered() > 0 {
		clientReader = io.MultiReader(clientBuf.Reader, clientConn)
	}

	sni, peeked, err := peekTLSClientHello(clientReader, clientConn, p.connectPeekTimeout, defaultConnectPeekMaxBytes)
	snap := p.currentSnapshot()
	if err != nil {
		ev := p.newAuditEvent(start, "connect", http.MethodConnect, host, port)
		ev.Decision = ActionDeny
		ev.Reason = "connect_non_tls"
		ev.StatusCode = http.StatusForbidden
		p.recordAudit(ctx, snap, ev)
		return
	}

	if !connectSNIMatchesHost(sni, host) {
		ev := p.newAuditEvent(start, "connect", http.MethodConnect, host, port)
		ev.Decision = ActionDeny
		ev.Reason = "connect_sni_mismatch"
		ev.StatusCode = http.StatusForbidden
		p.recordAudit(ctx, snap, ev)
		return
	}

	upstreamConn, resolvedIP, reason, status, decision, err := p.dialPolicyHost(ctx, snap, "connect", host, port)
	if err != nil {
		ev := p.newAuditEvent(start, "connect", http.MethodConnect, host, port)
		ev.ResolvedIP = addrString(resolvedIP)
		ev.Decision = decision
		ev.Reason = reason
		ev.StatusCode = status
		p.recordAudit(ctx, snap, ev)
		return
	}
	if !p.trackConn(upstreamConn) {
		_ = upstreamConn.Close()
		return
	}
	defer p.untrackConn(upstreamConn)
	defer upstreamConn.Close()

	maxDeadline := time.Now().Add(defaultMaxTunnelLifetime)
	lifeTimer := time.AfterFunc(defaultMaxTunnelLifetime, func() {
		_ = clientConn.Close()
		_ = upstreamConn.Close()
	})
	defer lifeTimer.Stop()

	replayReader := io.MultiReader(bytes.NewReader(peeked), clientReader)

	var sent, received atomic.Int64
	var wg sync.WaitGroup
	wg.Go(func() {
		n, _ := copyWithIdleTimeout(upstreamConn, replayReader, clientConn, defaultTunnelIdleTimeout, maxDeadline)
		sent.Store(n)
		closeWrite(upstreamConn)
	})
	wg.Go(func() {
		n, _ := copyWithIdleTimeout(clientConn, upstreamConn, upstreamConn, defaultTunnelIdleTimeout, maxDeadline)
		received.Store(n)
		closeWrite(clientConn)
	})
	wg.Wait()

	ev := p.newAuditEvent(start, "connect", http.MethodConnect, host, port)
	ev.ResolvedIP = addrString(resolvedIP)
	ev.Decision = ActionAllow
	ev.Reason = reason
	ev.StatusCode = http.StatusOK
	ev.BytesSent = sent.Load()
	ev.BytesReceived = received.Load()
	p.recordAudit(ctx, p.currentSnapshot(), ev)
}

func connectSNIMatchesHost(sni, connectHost string) bool {
	normHost := NormalizeHost(connectHost)
	if normHost == "" {
		return false
	}
	if _, err := netip.ParseAddr(normHost); err == nil {
		return sni == "" || NormalizeHost(sni) == normHost
	}
	if sni == "" {
		return false
	}
	return NormalizeHost(sni) == normHost
}

var (
	errPeekComplete = errors.New("egress: tls client hello peeked")
	errPeekReadOnly = errors.New("egress: peek conn is read-only")
	errPeekTooLarge = errors.New("egress: tls client hello exceeds max peek size")
)

func peekTLSClientHello(r io.Reader, conn net.Conn, timeout time.Duration, maxBytes int) (string, []byte, error) {
	if timeout <= 0 {
		timeout = defaultConnectPeekTimeout
	}
	if maxBytes <= 0 {
		maxBytes = defaultConnectPeekMaxBytes
	}
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	defer conn.SetReadDeadline(time.Time{})

	pc := &peekConn{
		reader:   r,
		maxBytes: maxBytes,
	}

	var (
		sni            string
		gotClientHello bool
	)
	tlsSrv := tls.Server(pc, &tls.Config{
		MinVersion: tls.VersionTLS10,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			sni = hello.ServerName
			gotClientHello = true
			return nil, errPeekComplete
		},
	})
	err := tlsSrv.Handshake()
	if !errors.Is(err, errPeekComplete) || !gotClientHello {
		if err == nil {
			err = errors.New("egress: invalid TLS ClientHello")
		}
		return "", nil, err
	}
	return sni, pc.buf.Bytes(), nil
}

type peekConn struct {
	reader   io.Reader
	buf      bytes.Buffer
	maxBytes int
}

func (c *peekConn) Read(p []byte) (int, error) {
	remaining := c.maxBytes - c.buf.Len()
	if remaining <= 0 {
		return 0, errPeekTooLarge
	}
	if len(p) > remaining {
		p = p[:remaining]
	}
	n, err := c.reader.Read(p)
	if n > 0 {
		c.buf.Write(p[:n])
	}
	return n, err
}

func (c *peekConn) Write(_ []byte) (int, error)        { return 0, errPeekReadOnly }
func (c *peekConn) Close() error                       { return nil }
func (c *peekConn) LocalAddr() net.Addr                { return dummyAddr{} }
func (c *peekConn) RemoteAddr() net.Addr               { return dummyAddr{} }
func (c *peekConn) SetDeadline(_ time.Time) error      { return nil }
func (c *peekConn) SetReadDeadline(_ time.Time) error  { return nil }
func (c *peekConn) SetWriteDeadline(_ time.Time) error { return nil }

type dummyAddr struct{}

func (dummyAddr) Network() string { return "tcp" }
func (dummyAddr) String() string  { return "0.0.0.0:0" }

func copyWithIdleTimeout(dst net.Conn, src io.Reader, srcConn net.Conn, idleTimeout time.Duration, maxDeadline time.Time) (int64, error) {
	buf := make([]byte, 32*1024)
	var total int64
	for {
		_ = srcConn.SetReadDeadline(minTime(time.Now().Add(idleTimeout), maxDeadline))
		nr, er := src.Read(buf)
		if nr > 0 {
			_ = dst.SetWriteDeadline(minTime(time.Now().Add(idleTimeout), maxDeadline))
			nw, ew := dst.Write(buf[:nr])
			if nw > 0 {
				total += int64(nw)
			}
			if ew != nil {
				return total, ew
			}
			if nr != nw {
				return total, io.ErrShortWrite
			}
		}
		if er != nil {
			if errors.Is(er, io.EOF) {
				return total, nil
			}
			return total, er
		}
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
}
