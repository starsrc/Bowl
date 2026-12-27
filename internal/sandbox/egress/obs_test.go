package egress_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/egress"
)

type failingAuditSink struct {
	err error
}

func (f failingAuditSink) Record(_ context.Context, _ egress.AuditEvent) error {
	return f.err
}

type auditLogRecord struct {
	Msg       string `json:"msg"`
	SandboxID string `json:"sandbox_id"`
}

func TestEgressManagerStatsAndAuditErrorLogging(t *testing.T) {
	t.Parallel()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello-egress"))
	}))
	t.Cleanup(upstream.Close)

	port := serverPort(t, upstream.URL)
	portStr := strconv.Itoa(port)

	var logBuf syncBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	resolver := newFakeResolver(map[string][]string{
		"allowed.example.com": {"127.0.0.1"},
		"denied.example.com":  {"127.0.0.1"},
	})

	mgr := newTestManager(t, egress.ManagerOptions{
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		AuditSink: failingAuditSink{err: errors.New("audit db unavailable")},
		Logger:    logger,
	})

	att, err := mgr.Attach(t.Context(), egress.AttachOptions{
		SandboxID: "sb-obs-1",
		InlinePolicy: &egress.Policy{
			DefaultAction:   egress.ActionDeny,
			AllowDomains:    []string{"allowed.example.com"},
			AllowedPorts:    []int{port},
			AllowPrivateIPs: true,
		},
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}

	proxyURL, err := url.Parse(att.ProxyURL)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}
	client := &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyURL(proxyURL),
		},
	}
	t.Cleanup(client.CloseIdleConnections)

	reqAllow := newRequest(t, http.MethodPost, "http://allowed.example.com:"+portStr+"/ok", strings.NewReader("payload"))
	reqAllow.Header.Set("Content-Type", "text/plain")
	resp, err := client.Do(reqAllow)
	if err != nil {
		t.Fatalf("allowed request: %v", err)
	}
	allowBody, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read allowed body: %v", err)
	}
	if resp.StatusCode != http.StatusOK || string(allowBody) != "hello-egress" {
		t.Errorf("allowed response = (%d, %q), want (200, hello-egress)", resp.StatusCode, string(allowBody))
	}

	reqDeny := newRequest(t, http.MethodGet, "http://denied.example.com:"+portStr+"/blocked", nil)
	respDeny, err := client.Do(reqDeny)
	if err != nil {
		t.Fatalf("denied request: %v", err)
	}
	if _, err := io.ReadAll(respDeny.Body); err != nil {
		t.Fatalf("read denied body: %v", err)
	}
	_ = respDeny.Body.Close()
	if respDeny.StatusCode != http.StatusForbidden {
		t.Errorf("denied status = %d, want 403", respDeny.StatusCode)
	}

	st := mgr.Stats()
	if st.RequestsAllow != 1 || st.RequestsDeny != 1 {
		t.Errorf("requests allow=%d deny=%d, want 1, 1", st.RequestsAllow, st.RequestsDeny)
	}
	if st.BytesSent != int64(len("payload")) || st.BytesReceived != int64(len("hello-egress")) {
		t.Errorf("bytes sent=%d received=%d, want %d, %d", st.BytesSent, st.BytesReceived, len("payload"), len("hello-egress"))
	}
	if st.AuditErrors != 2 || st.AuditDuration.Count != 2 {
		t.Errorf("audit errors=%d dur.count=%d, want 2, 2", st.AuditErrors, st.AuditDuration.Count)
	}

	dec := json.NewDecoder(bytes.NewReader(logBuf.Bytes()))
	var recs []auditLogRecord
	for {
		var rec auditLogRecord
		err := dec.Decode(&rec)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode log line: %v", err)
		}
		recs = append(recs, rec)
	}
	if len(recs) < 2 {
		t.Fatalf("decoded %d log records, want >= 2 (raw=%q)", len(recs), logBuf.String())
	}
	for i := range 2 {
		if recs[i].Msg != "egress.audit_record_failed" || recs[i].SandboxID != "sb-obs-1" {
			t.Errorf("log[%d] = %+v, want {Msg:egress.audit_record_failed SandboxID:sb-obs-1}", i, recs[i])
		}
	}
}
