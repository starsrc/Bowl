package ingress_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/ingress"
)

func TestProxy_StatsAndErrorLogging(t *testing.T) {
	t.Parallel()

	guestAddr := startGuestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok-body"))
	}))

	errDialRefused := errors.New("dial refused")
	dialer := ingress.GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
		switch guestPort {
		case 8080:
			var d net.Dialer
			return d.DialContext(ctx, "tcp", guestAddr)
		case 8081:
			return nil, errDialRefused
		case 8082:
			return nil, context.DeadlineExceeded
		default:
			return nil, errors.New("unexpected port")
		}
	})

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	store := ingress.NewMemoryRouteStore()
	mustRegister(t, store, ingress.Route{
		SandboxID:    "sb-obs",
		ExposedPorts: map[uint16]struct{}{8080: {}, 8081: {}, 8082: {}},
		Public:       true,
	})

	proxy := newTestProxy(t, ingress.ProxyOptions{
		Store:             store,
		Dialer:            dialer,
		AllowInsecureHTTP: true,
		Logger:            logger,
	})

	requests := []struct {
		name     string
		url      string
		wantCode int
	}{
		{"ok", "http://8080-sb-obs." + testSandboxDomain + "/hello", http.StatusOK},
		{"unexposed_port", "http://9999-sb-obs." + testSandboxDomain + "/missing", http.StatusNotFound},
		{"dial_refused", "http://8081-sb-obs." + testSandboxDomain + "/bad", http.StatusBadGateway},
		{"dial_timeout", "http://8082-sb-obs." + testSandboxDomain + "/slow", http.StatusGatewayTimeout},
	}
	for _, tc := range requests {
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tc.url, nil)
		proxy.ServeHTTP(rec, req)
		if rec.Code != tc.wantCode {
			t.Errorf("%s: GET %s status = %d, want %d", tc.name, tc.url, rec.Code, tc.wantCode)
		}
	}

	st := proxy.Stats()
	if st.BytesOut < int64(len("ok-body")) {
		t.Errorf("Stats.BytesOut = %d, want >= %d", st.BytesOut, len("ok-body"))
	}
	gotCounts := st
	gotCounts.BytesOut = 0
	wantCounts := ingress.Stats{
		Requests2xx:    1,
		Requests4xx:    1,
		Requests5xx:    2,
		UpstreamErrors: 2,
	}
	if gotCounts != wantCounts {
		t.Errorf("proxy.Stats() counts = %+v, want %+v", gotCounts, wantCounts)
	}

	type proxyErrorLog struct {
		Msg    string `json:"msg"`
		Status int    `json:"status"`
		Path   string `json:"path"`
		Error  string `json:"error"`
	}

	var gotLogs []proxyErrorLog
	dec := json.NewDecoder(&logBuf)
	for {
		var entry proxyErrorLog
		err := dec.Decode(&entry)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode proxy error log: %v", err)
		}
		gotLogs = append(gotLogs, entry)
	}

	wantLogs := []struct {
		status        int
		path          string
		wantErrSubstr string
	}{
		{http.StatusBadGateway, "/bad", errDialRefused.Error()},
		{http.StatusGatewayTimeout, "/slow", ""},
	}
	if len(gotLogs) != len(wantLogs) {
		t.Fatalf("proxy error logs count = %d, want %d; raw:\n%s", len(gotLogs), len(wantLogs), logBuf.String())
	}
	for i, want := range wantLogs {
		got := gotLogs[i]
		if got.Msg != "ingress.proxy_error" {
			t.Errorf("log[%d].Msg = %q, want %q", i, got.Msg, "ingress.proxy_error")
		}
		if got.Status != want.status {
			t.Errorf("log[%d].Status = %d, want %d", i, got.Status, want.status)
		}
		if got.Path != want.path {
			t.Errorf("log[%d].Path = %q, want %q", i, got.Path, want.path)
		}
		if want.wantErrSubstr != "" && !strings.Contains(got.Error, want.wantErrSubstr) {
			t.Errorf("log[%d].Error = %q, want substring %q", i, got.Error, want.wantErrSubstr)
		}
	}
}
