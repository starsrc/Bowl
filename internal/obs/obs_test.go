package obs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/obs"
)

func TestTraceExtractionAndFormat(t *testing.T) {
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"

	h := http.Header{}
	h.Set(obs.HeaderTraceparent, "00-"+traceID+"-00f067aa0ba902b7-01")
	if got := obs.ExtractOrNewTraceID(h); got != traceID {
		t.Fatalf("ExtractOrNewTraceID(traceparent) = %q, want %q", got, traceID)
	}

	tp := obs.FormatTraceparent(traceID)
	if !strings.HasPrefix(tp, "00-"+traceID+"-") || !strings.HasSuffix(tp, "-01") {
		t.Fatalf("FormatTraceparent = %q", tp)
	}

	if generated := obs.ExtractOrNewTraceID(http.Header{}); len(generated) != 32 {
		t.Fatalf("generated trace ID len = %d, want 32", len(generated))
	}
}

func TestLoggerTraceInjectionAndFailFast(t *testing.T) {
	var buf bytes.Buffer
	logger, err := obs.NewLogger(&buf, "info", "json")
	if err != nil {
		t.Fatalf("NewLogger: %v", err)
	}

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	ctx := obs.WithTraceID(context.Background(), traceID)
	logger.InfoContext(ctx, "hello")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("unmarshal log: %v", err)
	}
	if entry["trace_id"] != traceID || entry["msg"] != "hello" {
		t.Fatalf("unexpected log entry: %+v", entry)
	}

	for _, bad := range []struct{ lvl, fmt string }{
		{"", "json"},
		{"warning", "json"},
		{"info", ""},
		{"info", "xml"},
	} {
		if _, err := obs.NewLogger(&buf, bad.lvl, bad.fmt); !errors.Is(err, obs.ErrInvalidInput) {
			t.Fatalf("NewLogger(%q, %q) err = %v, want ErrInvalidInput", bad.lvl, bad.fmt, err)
		}
	}
}

func TestRegistryAndDurationHistogramPrometheus(t *testing.T) {
	var hist obs.DurationHistogram
	hist.Observe(2 * time.Millisecond)
	hist.Observe(50 * time.Millisecond)

	reg := obs.NewRegistry()
	reg.RegisterGoRuntimeMetrics()
	reg.RegisterCollector(func(tw *obs.TextWriter) {
		tw.WriteHeader("test_requests_total", "counter", "Total requests.")
		tw.WriteSample("test_requests_total", []obs.Label{{Name: "route", Value: "/v1/health"}}, 2)
		tw.WriteHeader("test_duration_seconds", "histogram", "Request duration.")
		tw.WriteHistogram("test_duration_seconds", []obs.Label{{Name: "route", Value: "/v1/health"}}, hist.Snapshot())
	})

	rec := httptest.NewRecorder()
	reg.HTTPHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"bowl_go_goroutines",
		`test_requests_total{route="/v1/health"} 2`,
		`test_duration_seconds_bucket{route="/v1/health",le="+Inf"} 2`,
		`test_duration_seconds_count{route="/v1/health"} 2`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in metrics:\n%s", want, body)
		}
	}
}

func TestFlightRecorderLifecycleAndSnapshot(t *testing.T) {
	if _, err := obs.NewFlightRecorder(obs.FlightRecorderOptions{}); !errors.Is(err, obs.ErrInvalidInput) {
		t.Fatalf("NewFlightRecorder(zero) err = %v, want ErrInvalidInput", err)
	}

	fr, err := obs.NewFlightRecorder(obs.FlightRecorderOptions{
		MinAge:   time.Second,
		MaxBytes: 1 << 20,
		Cooldown: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewFlightRecorder: %v", err)
	}
	if err := fr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(fr.Stop)

	handler := fr.HTTPHandler()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/debug/flight-recorder", nil))
	if rec.Code != http.StatusOK || rec.Body.Len() == 0 {
		t.Fatalf("first snapshot: status=%d bytes=%d", rec.Code, rec.Body.Len())
	}

	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/debug/flight-recorder", nil))
	if rec2.Code != http.StatusTooManyRequests || rec2.Header().Get("Content-Disposition") != "" {
		t.Fatalf("cooldown snapshot: status=%d disposition=%q", rec2.Code, rec2.Header().Get("Content-Disposition"))
	}
}
