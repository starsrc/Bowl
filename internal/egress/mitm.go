package egress

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

const (
	defaultHITLTimeout = 30 * time.Second
	tlsPeekBytes       = 5
)

type EventDispatcher interface {
	EmitCanaryLeak(ev CanaryLeakEvent)
	RequestHITL(ctx context.Context, req HITLRequest) (HITLDecision, error)
}

type MITMHandlerOptions struct {
	CA                  *MITMCA
	CASource            func() *MITMCA
	UpstreamTLSConfig   *tls.Config
	Events              EventDispatcher
	MaxInspectBodyBytes int64
	DefaultHITLTimeout  time.Duration
	Now                 func() time.Time
	Logger              *slog.Logger
}

type MITMConnHandler struct {
	ca                 *MITMCA
	caSource           func() *MITMCA
	upstreamTLSConfig  *tls.Config
	events             EventDispatcher
	maxInspectBytes    int64
	defaultHITLTimeout time.Duration
	nowFn              func() time.Time
	logger             *slog.Logger
}

var _ ConnHandler = (*MITMConnHandler)(nil)

func NewMITMConnHandler(opts MITMHandlerOptions) *MITMConnHandler {
	maxBytes := opts.MaxInspectBodyBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxInspectBodyBytes
	}
	hitlTimeout := opts.DefaultHITLTimeout
	if hitlTimeout <= 0 {
		hitlTimeout = defaultHITLTimeout
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	var upstreamCfg *tls.Config
	if opts.UpstreamTLSConfig != nil {
		upstreamCfg = opts.UpstreamTLSConfig.Clone()
	}
	return &MITMConnHandler{
		ca:                 opts.CA,
		caSource:           opts.CASource,
		upstreamTLSConfig:  upstreamCfg,
		events:             opts.Events,
		maxInspectBytes:    maxBytes,
		defaultHITLTimeout: hitlTimeout,
		nowFn:              nowFn,
		logger:             logger,
	}
}

func (h *MITMConnHandler) getCA() *MITMCA {
	if h.caSource != nil {
		if ca := h.caSource(); ca != nil {
			return ca
		}
	}
	return h.ca
}

func (h *MITMConnHandler) HandleTCP(ctx context.Context, meta ConnMeta, clientConn net.Conn, upstreamDialer UpstreamDialer) error {
	slot := meta.Slot
	hasSecrets := slot != nil && len(slot.Secrets) > 0
	hasHITL := slot != nil && len(slot.HITLRules) > 0
	mitmEnabled := slot != nil && slot.MITMEnabled

	if !hasSecrets && !mitmEnabled && !hasHITL {
		return defaultHandleTCP(ctx, meta, clientConn, upstreamDialer)
	}

	if hasSecrets && !mitmEnabled {
		recordMetaDenial(meta, DenialPolicyDenied, meta.OriginalDst.String())
		return ErrMITMRequired
	}

	prefix, err := peekInitialBytes(clientConn, tlsPeekBytes)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
			return nil
		}
		return err
	}
	wrappedConn := newPeekedConn(clientConn, prefix)
	isTLS := len(prefix) >= 3 && prefix[0] == 0x16 && prefix[1] == 0x03

	if !isTLS {
		if hasSecrets || mitmEnabled {
			recordMetaDenial(meta, DenialPolicyDenied, meta.OriginalDst.String())
			return ErrMITMRequired
		}
		if hitlErr := h.enforceHITL(ctx, meta, meta.ResolvedDomain, meta.OriginalDst.Port(), "", ""); hitlErr != nil {
			return hitlErr
		}
		return defaultHandleTCP(ctx, meta, wrappedConn, upstreamDialer)
	}

	if !mitmEnabled && !hasSecrets && hasHITL {
		targetHost, passthroughConn := peekClientHelloSNI(wrappedConn, meta.ResolvedDomain)
		if hitlErr := h.enforceHITL(ctx, meta, targetHost, meta.OriginalDst.Port(), "", ""); hitlErr != nil {
			return hitlErr
		}
		return defaultHandleTCP(ctx, meta, passthroughConn, upstreamDialer)
	}

	ca := h.getCA()
	if ca == nil {
		recordMetaDenial(meta, DenialPolicyDenied, meta.OriginalDst.String())
		return ErrMITMRequired
	}

	return h.handleMITMTLS(ctx, meta, wrappedConn, upstreamDialer, ca)
}

func (h *MITMConnHandler) handleMITMTLS(ctx context.Context, meta ConnMeta, clientConn net.Conn, upstreamDialer UpstreamDialer, ca *MITMCA) error {
	slot := meta.Slot
	serverCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"http/1.1"},
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			sni := normalizeDomain(hello.ServerName)
			if sni == "" {
				recordMetaDenial(meta, DenialPolicyDenied, meta.OriginalDst.String())
				return nil, fmt.Errorf("%w: missing tls sni", ErrPolicyDenied)
			}
			if _, parseErr := netip.ParseAddr(sni); parseErr == nil {
				recordMetaDenial(meta, DenialPolicyDenied, sni)
				return nil, fmt.Errorf("%w: ip literal sni not allowed", ErrPolicyDenied)
			}
			if slot != nil && slot.Compiled != nil {
				if polErr := slot.Compiled.AllowDomain(sni); polErr != nil {
					recordMetaDenial(meta, DenialPolicyDenied, sni)
					return nil, polErr
				}
			}
			leaf, signErr := ca.SignLeaf(sni)
			if signErr != nil {
				recordMetaDenial(meta, DenialPolicyDenied, sni)
				return nil, signErr
			}
			return &leaf, nil
		},
	}

	tlsConn := tls.Server(clientConn, serverCfg)
	defer func() { _ = tlsConn.Close() }()

	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return err
	}

	sni := normalizeDomain(tlsConn.ConnectionState().ServerName)
	if sni == "" {
		recordMetaDenial(meta, DenialPolicyDenied, meta.OriginalDst.String())
		return ErrPolicyDenied
	}

	br := bufio.NewReader(tlsConn)
	for {
		req, err := http.ReadRequest(br)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return err
		}

		reqErr := h.handleMITMHTTPRequest(ctx, meta, sni, tlsConn, req, upstreamDialer)
		if reqErr != nil {
			return reqErr
		}
		if req.Close {
			return nil
		}
	}
}

func (h *MITMConnHandler) handleMITMHTTPRequest(ctx context.Context, meta ConnMeta, sni string, tlsConn *tls.Conn, req *http.Request, upstreamDialer UpstreamDialer) error {
	defer func() {
		if req.Body != nil {
			_ = req.Body.Close()
		}
	}()

	if strings.EqualFold(req.Method, http.MethodConnect) {
		recordMetaDenial(meta, DenialPolicyDenied, sni)
		writeSimpleHTTPResponse(tlsConn, http.StatusForbidden, "bowl egress: connect tunnel forbidden under mitm")
		return ErrPolicyDenied
	}

	httpHost := normalizeDomain(stripHostPort(req.Host))
	if httpHost == "" || httpHost != sni {
		recordMetaDenial(meta, DenialPolicyDenied, sni)
		writeSimpleHTTPResponse(tlsConn, http.StatusForbidden, "bowl egress: tls sni does not match http host")
		return ErrSNIHostMismatch
	}

	slot := meta.Slot
	if slot != nil && slot.Compiled != nil {
		if err := slot.Compiled.AllowDomain(sni); err != nil {
			recordMetaDenial(meta, DenialPolicyDenied, sni)
			writeSimpleHTTPResponse(tlsConn, http.StatusForbidden, "bowl egress: domain policy denied")
			return ErrPolicyDenied
		}
	}

	reqBody, err := readBoundedBody(req.Body, h.maxInspectBytes)
	if err != nil {
		recordMetaDenial(meta, DenialPolicyDenied, sni)
		writeSimpleHTTPResponse(tlsConn, http.StatusRequestEntityTooLarge, "bowl egress: request body exceeds inspection limit")
		return err
	}

	port := meta.OriginalDst.Port()
	if port == 0 {
		port = 443
	}

	if hitlErr := h.enforceHITL(ctx, meta, sni, port, req.Method, req.URL.RequestURI()); hitlErr != nil {
		if errors.Is(hitlErr, ErrHITLTimeout) {
			writeSimpleHTTPResponse(tlsConn, http.StatusForbidden, "bowl egress: hitl approval timed out")
		} else {
			writeSimpleHTTPResponse(tlsConn, http.StatusForbidden, "bowl egress: hitl approval denied")
		}
		return hitlErr
	}

	var realSecrets [][]byte
	if slot != nil && len(slot.Secrets) > 0 {
		var subErr error
		reqBody, subErr = h.inspectAndSubstituteSecrets(meta, sni, req, reqBody, slot.Secrets)
		if subErr != nil {
			writeSimpleHTTPResponse(tlsConn, http.StatusForbidden, "bowl egress: secret guard blocked unauthorized destination")
			return subErr
		}
		for i := range slot.Secrets {
			if !slot.Secrets[i].IsCanary && len(slot.Secrets[i].RealValue) > 0 {
				realSecrets = append(realSecrets, slot.Secrets[i].RealValue)
			}
		}
	}

	req.RequestURI = ""
	req.URL.Scheme = ""
	req.URL.Host = ""
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Del("Transfer-Encoding")
	req.TransferEncoding = nil
	req.Body = io.NopCloser(bytes.NewReader(reqBody))
	req.ContentLength = int64(len(reqBody))
	if len(reqBody) > 0 || req.Header.Get("Content-Length") != "" {
		req.Header.Set("Content-Length", strconv.Itoa(len(reqBody)))
	}

	verifiedTarget := net.JoinHostPort(sni, strconv.Itoa(int(port)))
	rawUpstream, err := upstreamDialer.DialContext(ctx, "tcp", verifiedTarget)
	if err != nil {
		return err
	}
	defer func() { _ = rawUpstream.Close() }()

	upTLSConf := h.buildUpstreamTLSConfig(sni)
	upTLS := tls.Client(rawUpstream, upTLSConf)
	defer func() { _ = upTLS.Close() }()

	if hsErr := upTLS.HandshakeContext(ctx); hsErr != nil {
		return hsErr
	}

	if writeErr := req.Write(upTLS); writeErr != nil {
		return writeErr
	}

	resp, err := http.ReadResponse(bufio.NewReader(upTLS), req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if len(realSecrets) > 0 {
		ScrubHeader(resp.Header, realSecrets)
		decodedBody, wasGzip, decErr := DecodeBoundedResponseBody(resp.Body, resp.Header.Get("Content-Encoding"), h.maxInspectBytes)
		if decErr != nil {
			recordMetaDenial(meta, DenialPolicyDenied, sni)
			writeSimpleHTTPResponse(tlsConn, http.StatusBadGateway, "bowl egress: response scrubbing failed")
			return decErr
		}
		scrubbedBody := ScrubBytes(decodedBody, realSecrets)
		if wasGzip {
			resp.Header.Del("Content-Encoding")
		}
		resp.Header.Del("Transfer-Encoding")
		resp.TransferEncoding = nil
		resp.ContentLength = int64(len(scrubbedBody))
		resp.Header.Set("Content-Length", strconv.Itoa(len(scrubbedBody)))
		resp.Body = io.NopCloser(bytes.NewReader(scrubbedBody))
	}

	return resp.Write(tlsConn)
}

func (h *MITMConnHandler) buildUpstreamTLSConfig(verifiedHost string) *tls.Config {
	var cfg *tls.Config
	if h.upstreamTLSConfig != nil {
		cfg = h.upstreamTLSConfig.Clone()
	} else {
		cfg = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}
	cfg.ServerName = verifiedHost
	cfg.InsecureSkipVerify = false
	cfg.NextProtos = []string{"http/1.1"}
	return cfg
}

func (h *MITMConnHandler) inspectAndSubstituteSecrets(meta ConnMeta, sni string, req *http.Request, body []byte, secrets []SlotSecretBinding) ([]byte, error) {
	updatedBody := body
	for i := range secrets {
		sec := &secrets[i]
		if sec.Placeholder == "" {
			continue
		}
		if !requestContainsSecretPlaceholder(req, updatedBody, sec.Placeholder) {
			continue
		}
		if sec.IsCanary || !secretAllowsHost(sec, sni) {
			recordMetaDenial(meta, DenialCanaryLeak, sni)
			if h.events != nil {
				h.events.EmitCanaryLeak(CanaryLeakEvent{
					SandboxInstanceUID: meta.SandboxInstanceUID,
					Generation:         meta.Generation,
					SecretName:         sec.Name,
					TargetHost:         sni,
					Timestamp:          h.nowFn().UTC(),
				})
			}
			return nil, ErrCanaryLeak
		}
		if len(sec.RealValue) == 0 {
			continue
		}
		realVal := string(sec.RealValue)
		replacePlaceholderInRequest(req, sec.Placeholder, realVal)
		updatedBody = bytes.ReplaceAll(updatedBody, []byte(sec.Placeholder), sec.RealValue)
	}
	return updatedBody, nil
}

func requestContainsSecretPlaceholder(req *http.Request, body []byte, placeholder string) bool {
	needles := buildScrubNeedles([][]byte{[]byte(placeholder)})
	if req.URL != nil {
		rawURI := []byte(req.URL.RequestURI())
		for _, n := range needles {
			if bytes.Contains(rawURI, n) {
				return true
			}
		}
	}
	for _, vals := range req.Header {
		for _, v := range vals {
			vb := []byte(v)
			for _, n := range needles {
				if bytes.Contains(vb, n) {
					return true
				}
			}
		}
	}
	if len(body) > 0 {
		for _, n := range needles {
			if bytes.Contains(body, n) {
				return true
			}
		}
	}
	return false
}

func replacePlaceholderInRequest(req *http.Request, placeholder, realVal string) {
	if req.URL != nil {
		if strings.Contains(req.URL.Path, placeholder) {
			req.URL.Path = strings.ReplaceAll(req.URL.Path, placeholder, realVal)
		}
		if strings.Contains(req.URL.RawPath, placeholder) {
			req.URL.RawPath = strings.ReplaceAll(req.URL.RawPath, placeholder, realVal)
		}
		if strings.Contains(req.URL.RawQuery, placeholder) {
			req.URL.RawQuery = strings.ReplaceAll(req.URL.RawQuery, placeholder, realVal)
		}
	}
	for k, vals := range req.Header {
		for i, v := range vals {
			if strings.Contains(v, placeholder) {
				req.Header[k][i] = strings.ReplaceAll(v, placeholder, realVal)
			}
		}
	}
}

func secretAllowsHost(sec *SlotSecretBinding, normHost string) bool {
	if sec == nil || sec.IsCanary || len(sec.AllowedHosts) == 0 || normHost == "" {
		return false
	}
	for _, rawPat := range sec.AllowedHosts {
		pat, err := parseDomainPattern(rawPat)
		if err != nil {
			continue
		}
		if pat.matches(normHost) {
			return true
		}
	}
	return false
}

func (h *MITMConnHandler) enforceHITL(ctx context.Context, meta ConnMeta, host string, port uint16, method, reqPath string) error {
	slot := meta.Slot
	if slot == nil || len(slot.HITLRules) == 0 {
		return nil
	}
	normHost := normalizeDomain(host)
	rule, matched := matchHITLRule(slot.HITLRules, normHost)
	if !matched {
		return nil
	}
	action := rule.Action
	if action == "" {
		action = HITLActionDeny
	}
	target := normHost
	if target == "" {
		target = meta.OriginalDst.String()
	}
	if action == HITLActionDeny {
		recordMetaDenial(meta, DenialHITLDenied, target)
		return ErrHITLDenied
	}
	if h.events == nil {
		recordMetaDenial(meta, DenialHITLTimeout, target)
		return ErrHITLTimeout
	}
	timeout := rule.Timeout
	if timeout <= 0 {
		timeout = h.defaultHITLTimeout
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	dec, err := h.events.RequestHITL(waitCtx, HITLRequest{
		SandboxInstanceUID: meta.SandboxInstanceUID,
		Generation:         meta.Generation,
		TargetHost:         target,
		Port:               port,
		Method:             method,
		Path:               reqPath,
		Timeout:            timeout,
		Timestamp:          h.nowFn().UTC(),
	})
	if err != nil {
		recordMetaDenial(meta, DenialHITLTimeout, target)
		return ErrHITLTimeout
	}
	if !dec.Approved {
		recordMetaDenial(meta, DenialHITLDenied, target)
		return ErrHITLDenied
	}
	return nil
}

func matchHITLRule(rules []HITLRule, normHost string) (HITLRule, bool) {
	if normHost == "" {
		return HITLRule{}, false
	}
	for i := range rules {
		for _, rawPat := range rules[i].DomainPatterns {
			pat, err := parseDomainPattern(rawPat)
			if err != nil {
				continue
			}
			if pat.matches(normHost) {
				return rules[i], true
			}
		}
	}
	return HITLRule{}, false
}

func recordMetaDenial(meta ConnMeta, reason DenialReason, target string) {
	if meta.RecordDenial != nil {
		meta.RecordDenial(reason, target)
	}
}

func stripHostPort(rawHost string) string {
	trimmed := strings.TrimSpace(rawHost)
	if trimmed == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(trimmed); err == nil {
		return host
	}
	return strings.Trim(trimmed, "[]")
}

func peekInitialBytes(conn net.Conn, n int) ([]byte, error) {
	buf := make([]byte, n)
	got, err := conn.Read(buf)
	if got > 0 {
		return buf[:got], nil
	}
	return nil, err
}

func readBoundedBody(body io.Reader, maxBytes int64) ([]byte, error) {
	if body == nil {
		return nil, nil
	}
	raw, err := io.ReadAll(io.LimitReader(body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, ErrResponseTooLarge
	}
	return raw, nil
}

func writeSimpleHTTPResponse(w io.Writer, status int, body string) {
	resp := &http.Response{
		StatusCode:    status,
		Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        make(http.Header),
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
		Close:         true,
	}
	resp.Header.Set("Content-Type", "text/plain; charset=utf-8")
	resp.Header.Set("Connection", "close")
	_ = resp.Write(w)
}

var errStopClientHelloPeek = errors.New("stop client hello peek")

func peekClientHelloSNI(conn net.Conn, fallback string) (string, net.Conn) {
	var captured bytes.Buffer
	tee := &readOnlyPeekConn{
		r: io.TeeReader(conn, &captured),
	}
	var sni string
	srv := tls.Server(tee, &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			sni = normalizeDomain(hello.ServerName)
			return nil, errStopClientHelloPeek
		},
	})
	_ = srv.Handshake()
	if sni == "" {
		sni = normalizeDomain(fallback)
	}
	return sni, newPeekedConn(conn, captured.Bytes())
}

type readOnlyPeekConn struct {
	r io.Reader
}

func (c *readOnlyPeekConn) Read(p []byte) (int, error)         { return c.r.Read(p) }
func (c *readOnlyPeekConn) Write(_ []byte) (int, error)        { return 0, io.ErrClosedPipe }
func (c *readOnlyPeekConn) Close() error                       { return nil }
func (c *readOnlyPeekConn) LocalAddr() net.Addr                { return nil }
func (c *readOnlyPeekConn) RemoteAddr() net.Addr               { return nil }
func (c *readOnlyPeekConn) SetDeadline(_ time.Time) error      { return nil }
func (c *readOnlyPeekConn) SetReadDeadline(_ time.Time) error  { return nil }
func (c *readOnlyPeekConn) SetWriteDeadline(_ time.Time) error { return nil }
