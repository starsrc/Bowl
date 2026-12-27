package egress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var hopByHopHeaders = []string{
	"Connection",
	"Proxy-Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Te",
	"Trailers",
	"Transfer-Encoding",
	"Upgrade",
}

var hopByHopHeaderSet = func() map[string]struct{} {
	m := make(map[string]struct{}, len(hopByHopHeaders))
	for _, k := range hopByHopHeaders {
		m[textproto.CanonicalMIMEHeaderKey(k)] = struct{}{}
	}
	return m
}()

func (p *sandboxProxy) handleHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	host, port, err := parseTargetHostPort(r.URL.Host, r.Host, 80)
	if err != nil {
		http.Error(w, "bad proxy target", http.StatusBadRequest)
		return
	}

	snap := p.currentSnapshot()

	if r.Host != "" && !hostHeaderMatchesTarget(r.Host, host, port) {
		ev := p.newAuditEvent(start, "http", r.Method, host, port)
		ev.Path = r.URL.Path
		ev.Decision = ActionDeny
		ev.Reason = "host_mismatch"
		ev.StatusCode = http.StatusBadRequest
		p.recordAudit(r.Context(), snap, ev)
		http.Error(w, "request host mismatch", http.StatusBadRequest)
		return
	}

	if leaked := snap.detectPlaceholders(r.Header, ""); len(leaked) > 0 {
		ev := p.newAuditEvent(start, "http", r.Method, host, port)
		ev.Path = r.URL.Path
		ev.Decision = ActionDeny
		ev.Reason = "placeholder_over_plaintext_http"
		ev.StatusCode = http.StatusForbidden
		ev.SecretIDs = leaked
		p.recordAudit(r.Context(), snap, ev)
		http.Error(w, "egress policy denied", http.StatusForbidden)
		return
	}

	conn, resolvedIP, reason, status, decision, err := p.dialPolicyHost(r.Context(), snap, "http", host, port)
	if err != nil {
		body := "upstream connection failed"
		if decision == ActionDeny {
			body = "egress policy denied"
		}
		ev := p.newAuditEvent(start, "http", r.Method, host, port)
		ev.ResolvedIP = addrString(resolvedIP)
		ev.Path = r.URL.Path
		ev.Decision = decision
		ev.Reason = reason
		ev.StatusCode = status
		p.recordAudit(r.Context(), snap, ev)
		http.Error(w, body, status)
		return
	}

	outReq := r.Clone(r.Context())
	outReq.RequestURI = ""
	if outReq.URL.Scheme == "" {
		outReq.URL.Scheme = "http"
	}
	if outReq.URL.Host == "" {
		outReq.URL.Host = r.Host
	}
	outReq.Host = outReq.URL.Host
	stripHopByHopHeaders(outReq.Header)

	var dialOnce sync.Once
	tr := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
			var c net.Conn
			dialOnce.Do(func() {
				c = conn
			})
			if c == nil {
				return nil, errors.New("egress: connection already consumed")
			}
			return c, nil
		},
	}
	defer tr.CloseIdleConnections()

	var reqBytes atomic.Int64
	if outReq.Body != nil && outReq.Body != http.NoBody {
		outReq.Body = &countingReadCloser{rc: outReq.Body, count: &reqBytes}
	}

	resp, err := tr.RoundTrip(outReq)
	if err != nil {
		_ = conn.Close()
		ev := p.newAuditEvent(start, "http", r.Method, host, port)
		ev.ResolvedIP = addrString(resolvedIP)
		ev.Path = r.URL.Path
		ev.Decision = ActionAllow
		ev.Reason = "upstream_error"
		ev.StatusCode = http.StatusBadGateway
		ev.BytesSent = reqBytes.Load()
		p.recordAudit(r.Context(), snap, ev)
		http.Error(w, "upstream connection failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	copyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	respBytes, _ := io.Copy(w, resp.Body)

	ev := p.newAuditEvent(start, "http", r.Method, host, port)
	ev.ResolvedIP = addrString(resolvedIP)
	ev.Path = r.URL.Path
	ev.Decision = ActionAllow
	ev.Reason = reason
	ev.StatusCode = resp.StatusCode
	ev.BytesSent = reqBytes.Load()
	ev.BytesReceived = respBytes
	p.recordAudit(r.Context(), snap, ev)
}

func parseTargetHostPort(primary, fallback string, defaultPort int) (string, int, error) {
	raw := strings.TrimSpace(primary)
	if raw == "" {
		raw = strings.TrimSpace(fallback)
	}
	if raw == "" {
		return "", 0, fmt.Errorf("%w: empty target host", ErrInvalidInput)
	}
	if host, portStr, err := net.SplitHostPort(raw); err == nil {
		port, err := strconv.Atoi(portStr)
		if err != nil || port < 1 || port > 65535 {
			return "", 0, fmt.Errorf("%w: invalid port %q", ErrInvalidInput, portStr)
		}
		return host, port, nil
	}
	return raw, defaultPort, nil
}

func hostHeaderMatchesTarget(hostHeader, targetHost string, targetPort int) bool {
	trimmed := strings.TrimSpace(hostHeader)
	if trimmed == "" {
		return false
	}
	normTarget := NormalizeHost(targetHost)
	if h, pStr, err := net.SplitHostPort(trimmed); err == nil {
		p, err := strconv.Atoi(pStr)
		if err != nil || p != targetPort {
			return false
		}
		return NormalizeHost(h) == normTarget
	}
	return NormalizeHost(trimmed) == normTarget
}

func stripHopByHopHeaders(h http.Header) {
	for _, connVal := range h.Values("Connection") {
		for field := range strings.SplitSeq(connVal, ",") {
			if f := strings.TrimSpace(field); f != "" {
				h.Del(f)
			}
		}
	}
	for _, k := range hopByHopHeaders {
		h.Del(k)
	}
}

func copyResponseHeaders(dst, src http.Header) {
	var extraSkip map[string]struct{}
	for _, connVal := range src.Values("Connection") {
		for field := range strings.SplitSeq(connVal, ",") {
			if f := strings.TrimSpace(field); f != "" {
				if extraSkip == nil {
					extraSkip = make(map[string]struct{})
				}
				extraSkip[textproto.CanonicalMIMEHeaderKey(f)] = struct{}{}
			}
		}
	}
	for k, vals := range src {
		canon := textproto.CanonicalMIMEHeaderKey(k)
		if _, isHop := hopByHopHeaderSet[canon]; isHop {
			continue
		}
		if _, isHop := extraSkip[canon]; isHop {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func addrString(addr netip.Addr) string {
	if !addr.IsValid() {
		return ""
	}
	return addr.String()
}

type countingReadCloser struct {
	rc    io.ReadCloser
	count *atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if n > 0 {
		c.count.Add(int64(n))
	}
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.rc.Close()
}
