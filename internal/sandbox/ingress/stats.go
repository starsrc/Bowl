package ingress

import (
	"bufio"
	"net"
	"net/http"
	"sync/atomic"
)

type Stats struct {
	Requests2xx    int64
	Requests3xx    int64
	Requests4xx    int64
	Requests5xx    int64
	BytesOut       int64
	UpstreamErrors int64
}

type proxyStats struct {
	requests2xx    atomic.Int64
	requests3xx    atomic.Int64
	requests4xx    atomic.Int64
	requests5xx    atomic.Int64
	bytesOut       atomic.Int64
	upstreamErrors atomic.Int64
}

func (s *proxyStats) recordResponse(status int, bytes int64) {
	if bytes > 0 {
		s.bytesOut.Add(bytes)
	}
	switch {
	case status >= 200 && status < 300:
		s.requests2xx.Add(1)
	case status >= 300 && status < 400:
		s.requests3xx.Add(1)
	case status >= 400 && status < 500:
		s.requests4xx.Add(1)
	case status >= 500:
		s.requests5xx.Add(1)
	}
}

func (s *proxyStats) recordUpstreamError() {
	s.upstreamErrors.Add(1)
}

func (s *proxyStats) snapshot() Stats {
	return Stats{
		Requests2xx:    s.requests2xx.Load(),
		Requests3xx:    s.requests3xx.Load(),
		Requests4xx:    s.requests4xx.Load(),
		Requests5xx:    s.requests5xx.Load(),
		BytesOut:       s.bytesOut.Load(),
		UpstreamErrors: s.upstreamErrors.Load(),
	}
}

type metricsResponseWriter struct {
	w           http.ResponseWriter
	status      int
	wroteHeader bool
	bytes       int64
}

func (mw *metricsResponseWriter) Header() http.Header {
	return mw.w.Header()
}

func (mw *metricsResponseWriter) WriteHeader(code int) {
	if !mw.wroteHeader && (code < 100 || code >= 200 || code == http.StatusSwitchingProtocols) {
		mw.status = code
		mw.wroteHeader = true
	}
	mw.w.WriteHeader(code)
}

func (mw *metricsResponseWriter) Write(p []byte) (int, error) {
	if !mw.wroteHeader {
		mw.status = http.StatusOK
		mw.wroteHeader = true
	}
	n, err := mw.w.Write(p)
	mw.bytes += int64(n)
	return n, err
}

func (mw *metricsResponseWriter) Flush() {
	if f, ok := mw.w.(http.Flusher); ok {
		f.Flush()
	}
}

func (mw *metricsResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := mw.w.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	return h.Hijack()
}

func (mw *metricsResponseWriter) Unwrap() http.ResponseWriter {
	return mw.w
}
