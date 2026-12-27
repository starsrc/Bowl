package egress

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

func (p *sandboxProxy) serveMITM(
	ctx context.Context,
	start time.Time,
	clientConn net.Conn,
	clientBuf *bufio.ReadWriter,
	host string,
	port int,
) {
	tlsClient, ok := p.handshakeMITMClient(ctx, start, clientConn, clientBuf, host, port)
	if !ok {
		return
	}
	defer tlsClient.Close()

	upstreamConn, tlsUpstream, resolvedIPStr, reason, ok := p.handshakeMITMUpstream(ctx, start, host, port)
	if !ok {
		return
	}
	defer p.untrackConn(upstreamConn)
	defer upstreamConn.Close()
	defer tlsUpstream.Close()

	maxDeadline := time.Now().Add(defaultMaxTunnelLifetime)
	lifeTimer := time.AfterFunc(defaultMaxTunnelLifetime, func() {
		_ = clientConn.Close()
		_ = upstreamConn.Close()
	})
	defer lifeTimer.Stop()

	clientReader := bufio.NewReader(tlsClient)
	upstreamReader := bufio.NewReader(tlsUpstream)

	for p.serveMITMRequest(ctx, host, port, resolvedIPStr, reason, maxDeadline, tlsClient, clientReader, tlsUpstream, upstreamReader) {
	}
}

func (p *sandboxProxy) handshakeMITMClient(
	ctx context.Context,
	start time.Time,
	clientConn net.Conn,
	clientBuf *bufio.ReadWriter,
	host string,
	port int,
) (*tls.Conn, bool) {
	wrappedClient := clientConn
	if clientBuf != nil && clientBuf.Reader.Buffered() > 0 {
		wrappedClient = &bufferedConn{Conn: clientConn, reader: io.MultiReader(clientBuf.Reader, clientConn)}
	}

	tlsClient := tls.Server(wrappedClient, p.ca.tlsConfigForHost(host))
	clientHSCtx, cancel := context.WithTimeout(ctx, defaultTLSHandshakeTimeout)
	err := tlsClient.HandshakeContext(clientHSCtx)
	cancel()
	if err == nil {
		return tlsClient, true
	}

	ev := p.newAuditEvent(start, "https_mitm", http.MethodConnect, host, port)
	ev.Decision = ActionAllow
	ev.Reason = "client_tls_handshake_failed"
	ev.StatusCode = http.StatusBadGateway
	if errors.Is(err, ErrPolicyDenied) {
		ev.Decision = ActionDeny
		ev.Reason = "client_tls_sni_mismatch"
		ev.StatusCode = http.StatusForbidden
	}
	p.recordAudit(ctx, p.currentSnapshot(), ev)
	return nil, false
}

func (p *sandboxProxy) handshakeMITMUpstream(
	ctx context.Context,
	start time.Time,
	host string,
	port int,
) (net.Conn, *tls.Conn, string, string, bool) {
	snap := p.currentSnapshot()
	upstreamConn, resolvedIP, reason, status, decision, err := p.dialPolicyHost(ctx, snap, "connect", host, port)
	if err != nil {
		ev := p.newAuditEvent(start, "https_mitm", http.MethodConnect, host, port)
		ev.ResolvedIP = addrString(resolvedIP)
		ev.Decision = decision
		ev.Reason = reason
		ev.StatusCode = status
		p.recordAudit(ctx, snap, ev)
		return nil, nil, "", "", false
	}
	if !p.trackConn(upstreamConn) {
		_ = upstreamConn.Close()
		return nil, nil, "", "", false
	}

	tlsUpstream := tls.Client(upstreamConn, p.upstreamTLSForHost(host))
	upHSCtx, cancel := context.WithTimeout(ctx, defaultTLSHandshakeTimeout)
	err = tlsUpstream.HandshakeContext(upHSCtx)
	cancel()
	if err != nil {
		p.untrackConn(upstreamConn)
		_ = upstreamConn.Close()
		ev := p.newAuditEvent(start, "https_mitm", http.MethodConnect, host, port)
		ev.ResolvedIP = addrString(resolvedIP)
		ev.Decision = ActionAllow
		ev.Reason = "upstream_tls_handshake_failed"
		ev.StatusCode = http.StatusBadGateway
		p.recordAudit(ctx, p.currentSnapshot(), ev)
		return nil, nil, "", "", false
	}
	return upstreamConn, tlsUpstream, addrString(resolvedIP), reason, true
}

func (p *sandboxProxy) serveMITMRequest(
	ctx context.Context,
	host string,
	port int,
	resolvedIPStr string,
	reason string,
	maxDeadline time.Time,
	tlsClient *tls.Conn,
	clientReader *bufio.Reader,
	tlsUpstream *tls.Conn,
	upstreamReader *bufio.Reader,
) bool {
	reqStart := time.Now()
	_ = tlsClient.SetReadDeadline(minTime(time.Now().Add(defaultTunnelIdleTimeout), maxDeadline))
	req, err := http.ReadRequest(clientReader)
	if err != nil {
		return false
	}

	snap := p.currentSnapshot()
	if snap == nil || snap.policy == nil {
		writeRawHTTPResponse(tlsClient, http.StatusForbidden, "Forbidden", "egress policy denied\n")
		return false
	}
	if action, denyReason := snap.policy.checkStage1("connect", host, port); action != ActionAllow {
		writeRawHTTPResponse(tlsClient, http.StatusForbidden, "Forbidden", "egress policy denied\n")
		ev := p.newAuditEvent(reqStart, "https_mitm", req.Method, host, port)
		ev.ResolvedIP = resolvedIPStr
		ev.Path = req.URL.Path
		ev.Decision = ActionDeny
		ev.Reason = denyReason
		ev.StatusCode = http.StatusForbidden
		p.recordAudit(ctx, snap, ev)
		return false
	}

	if req.Host == "" || !hostHeaderMatchesTarget(req.Host, host, port) ||
		(req.URL.Host != "" && !hostHeaderMatchesTarget(req.URL.Host, host, port)) {
		writeRawHTTPResponse(tlsClient, http.StatusMisdirectedRequest, "Misdirected Request", "misdirected request\n")
		ev := p.newAuditEvent(reqStart, "https_mitm", req.Method, host, port)
		ev.ResolvedIP = resolvedIPStr
		ev.Path = req.URL.Path
		ev.Decision = ActionDeny
		ev.Reason = "mitm_host_mismatch"
		ev.StatusCode = http.StatusMisdirectedRequest
		p.recordAudit(ctx, snap, ev)
		return false
	}

	if leaked := snap.detectPlaceholders(req.Header, host); len(leaked) > 0 {
		writeRawHTTPResponse(tlsClient, http.StatusForbidden, "Forbidden", "egress policy denied\n")
		ev := p.newAuditEvent(reqStart, "https_mitm", req.Method, host, port)
		ev.ResolvedIP = resolvedIPStr
		ev.Path = req.URL.Path
		ev.Decision = ActionDeny
		ev.Reason = "placeholder_host_mismatch"
		ev.StatusCode = http.StatusForbidden
		ev.SecretIDs = leaked
		p.recordAudit(ctx, snap, ev)
		return false
	}

	req.RequestURI = ""
	stripHopByHopHeaders(req.Header)
	injectedIDs := snap.injectSecrets(host, req.Header)

	var reqBytes atomic.Int64
	if req.Body != nil && req.Body != http.NoBody {
		req.Body = &countingReadCloser{rc: req.Body, count: &reqBytes}
	}

	_ = tlsUpstream.SetDeadline(minTime(time.Now().Add(defaultTunnelIdleTimeout), maxDeadline))
	if err := req.Write(tlsUpstream); err != nil {
		ev := p.newAuditEvent(reqStart, "https_mitm", req.Method, host, port)
		ev.ResolvedIP = resolvedIPStr
		ev.Path = req.URL.Path
		ev.Decision = ActionAllow
		ev.Reason = "upstream_write_failed"
		ev.StatusCode = http.StatusBadGateway
		ev.SecretInjected = len(injectedIDs) > 0
		ev.SecretIDs = injectedIDs
		ev.BytesSent = reqBytes.Load()
		p.recordAudit(ctx, snap, ev)
		return false
	}

	resp, err := http.ReadResponse(upstreamReader, req)
	if err != nil {
		ev := p.newAuditEvent(reqStart, "https_mitm", req.Method, host, port)
		ev.ResolvedIP = resolvedIPStr
		ev.Path = req.URL.Path
		ev.Decision = ActionAllow
		ev.Reason = "upstream_read_failed"
		ev.StatusCode = http.StatusBadGateway
		ev.SecretInjected = len(injectedIDs) > 0
		ev.SecretIDs = injectedIDs
		ev.BytesSent = reqBytes.Load()
		p.recordAudit(ctx, snap, ev)
		return false
	}

	var respBytes atomic.Int64
	if resp.Body != nil && resp.Body != http.NoBody {
		resp.Body = &countingReadCloser{rc: resp.Body, count: &respBytes}
	}
	_ = tlsClient.SetWriteDeadline(minTime(time.Now().Add(defaultTunnelIdleTimeout), maxDeadline))
	writeErr := resp.Write(tlsClient)
	_ = resp.Body.Close()

	ev := p.newAuditEvent(reqStart, "https_mitm", req.Method, host, port)
	ev.ResolvedIP = resolvedIPStr
	ev.Path = req.URL.Path
	ev.Decision = ActionAllow
	ev.Reason = reason
	ev.StatusCode = resp.StatusCode
	ev.SecretInjected = len(injectedIDs) > 0
	ev.SecretIDs = injectedIDs
	ev.BytesSent = reqBytes.Load()
	ev.BytesReceived = respBytes.Load()
	p.recordAudit(ctx, snap, ev)

	return writeErr == nil && !req.Close && !resp.Close
}

func (p *sandboxProxy) upstreamTLSForHost(host string) *tls.Config {
	var cfg *tls.Config
	if p.upstreamTLSConfig != nil {
		cfg = p.upstreamTLSConfig.Clone()
	} else {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if cfg.ServerName == "" {
		cfg.ServerName = NormalizeHost(host)
	}
	return cfg
}

func writeRawHTTPResponse(w io.Writer, status int, statusText, body string) {
	_, _ = fmt.Fprintf(
		w,
		"HTTP/1.1 %d %s\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
		status, statusText, len(body), body,
	)
}

type bufferedConn struct {
	net.Conn
	reader io.Reader
}

func (b *bufferedConn) Read(p []byte) (int, error) {
	return b.reader.Read(p)
}
