package mcp

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	maxStdioLineBytes   = 8 << 20
	maxHTTPBodyBytes    = 8 << 20
	httpReadHeaderTime  = 10 * time.Second
	httpShutdownTimeout = 5 * time.Second
)

type stdioLine struct {
	data []byte
	err  error
	eof  bool
}

func (s *Server) ServeStdio(ctx context.Context, in io.Reader, out io.Writer) error {
	if in == nil {
		return errors.New("stdio input reader is nil")
	}
	if out == nil {
		return errors.New("stdio output writer is nil")
	}

	lines := make(chan stdioLine, 1)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(in)
		scanner.Buffer(make([]byte, 0, 64*1024), maxStdioLineBytes)
		for scanner.Scan() {
			raw := append([]byte(nil), scanner.Bytes()...)
			select {
			case lines <- stdioLine{data: raw}:
			case <-ctx.Done():
				return
			}
		}
		if scanErr := scanner.Err(); scanErr != nil {
			select {
			case lines <- stdioLine{err: scanErr}:
			case <-ctx.Done():
			}
			return
		}
		select {
		case lines <- stdioLine{eof: true}:
		case <-ctx.Done():
		}
	}()

	var writeMu sync.Mutex
	writeResp := func(payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		line := make([]byte, len(payload)+1)
		copy(line, payload)
		line[len(payload)] = '\n'
		_, err := out.Write(line)
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case item, ok := <-lines:
			if !ok || item.eof {
				return nil
			}
			if item.err != nil {
				if errors.Is(item.err, bufio.ErrTooLong) {
					if errPayload, mErr := marshalRPCError([]byte("null"), codeParseError, "message exceeds maximum line size"); mErr == nil {
						_ = writeResp(errPayload)
					}
				}
				return item.err
			}
			resp, err := s.handleMessage(ctx, item.data)
			if err != nil {
				return err
			}
			if len(resp) > 0 {
				if err := writeResp(resp); err != nil {
					return err
				}
			}
		}
	}
}

func (s *Server) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", s.handleHTTPMCP)
	return mux
}

func (s *Server) ServeHTTP(ctx context.Context, listenAddr string) error {
	addr := strings.TrimSpace(listenAddr)
	if addr == "" {
		addr = DefaultListenAddr
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}

	httpSrv := &http.Server{
		Handler:           s.HTTPHandler(),
		ReadHeaderTimeout: httpReadHeaderTime,
	}

	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), httpShutdownTimeout)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
	}()

	serveErr := httpSrv.Serve(ln)
	if errors.Is(serveErr, http.ErrServerClosed) {
		select {
		case <-ctx.Done():
			<-shutdownDone
			return nil
		default:
		}
	}
	return serveErr
}

func (s *Server) handleHTTPMCP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeHTTPJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	if !s.isOriginAllowed(r.Header.Get("Origin")) {
		writeHTTPJSONError(w, http.StatusForbidden, "origin not allowed")
		return
	}

	if !s.isAuthorized(r.Header.Get("Authorization")) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeHTTPJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxHTTPBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeHTTPJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeHTTPJSONError(w, http.StatusBadRequest, "failed to read request body")
		return
	}

	resp, handleErr := s.handleMessage(r.Context(), body)
	if handleErr != nil {
		writeHTTPJSONError(w, http.StatusInternalServerError, "internal server error")
		return
	}
	if len(resp) == 0 {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(resp)
}

func (s *Server) isAuthorized(authHeader string) bool {
	if s.httpAuthToken == "" {
		return true
	}
	scheme, token, ok := strings.Cut(strings.TrimSpace(authHeader), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return false
	}
	gotHash := sha256.Sum256([]byte(token))
	wantHash := sha256.Sum256([]byte(s.httpAuthToken))
	hashMatch := subtle.ConstantTimeCompare(gotHash[:], wantHash[:]) == 1
	rawMatch := subtle.ConstantTimeCompare([]byte(token), []byte(s.httpAuthToken)) == 1
	return hashMatch && rawMatch
}

func (s *Server) isOriginAllowed(rawOrigin string) bool {
	trimmed := strings.TrimSpace(rawOrigin)
	if trimmed == "" {
		return true
	}
	norm, ok := normalizeOrigin(trimmed)
	if !ok {
		return false
	}
	if isLoopbackOrigin(norm) {
		return true
	}
	_, allowed := s.allowedOrigins[norm]
	return allowed
}

func normalizeOrigin(raw string) (string, bool) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", false
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", false
	}
	if u.User != nil || u.Host == "" || u.Hostname() == "" {
		return "", false
	}
	if u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return "", false
	}
	return scheme + "://" + strings.ToLower(u.Host), true
}

func isLoopbackOrigin(normOrigin string) bool {
	u, err := url.Parse(normOrigin)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if host == "localhost" {
		return true
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return addr.IsLoopback()
}

func writeHTTPJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"error":"` + msg + `"}`))
}
