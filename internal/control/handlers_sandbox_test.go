package control

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"golang.org/x/net/websocket"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func TestStreamCommandEventsAndObsHijack(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /stream", func(w http.ResponseWriter, r *http.Request) {
		streamCommandEvents(w, r, func(onEvent func(agentproto.CommandEvent) error) error {
			code := 0
			if err := onEvent(agentproto.CommandEvent{Type: agentproto.EventStart, PID: 7}); err != nil {
				return err
			}
			if err := onEvent(agentproto.CommandEvent{Type: agentproto.EventStdout, Data: "ok\n"}); err != nil {
				return err
			}
			return onEvent(agentproto.CommandEvent{Type: agentproto.EventExit, PID: 7, ExitCode: &code})
		})
	})
	mux.Handle("GET /ws", websocket.Server{
		Handshake: func(*websocket.Config, *http.Request) error { return nil },
		Handler: func(ws *websocket.Conn) {
			defer ws.Close()
			buf := make([]byte, 16)
			n, _ := ws.Read(buf)
			ws.PayloadType = websocket.BinaryFrame
			_, _ = ws.Write(buf[:n])
		},
	})

	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ow := &obsResponseWriter{ResponseWriter: w, status: http.StatusOK}
		mux.ServeHTTP(ow, r)
	})
	ts := httptest.NewServer(wrapped)
	t.Cleanup(ts.Close)

	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/stream", nil)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST SSE: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" || !strings.Contains(string(body), "event: stdout\ndata: {\"type\":\"stdout\",\"data\":\"ok\\n\"}\n\n") {
		t.Fatalf("unexpected SSE ct=%q body=%q", ct, string(body))
	}

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	ws, err := websocket.Dial(wsURL, "", "http://localhost")
	if err != nil {
		t.Fatalf("websocket.Dial through obsResponseWriter: %v", err)
	}
	defer ws.Close()
	if _, err := io.WriteString(ws, "pty-ok"); err != nil {
		t.Fatalf("ws write: %v", err)
	}
	buf := make([]byte, 16)
	n, err := ws.Read(buf)
	if err != nil || string(buf[:n]) != "pty-ok" {
		t.Fatalf("ws read = %q err=%v", string(buf[:n]), err)
	}
}

func TestWriteErrorTransitioning503RetryAfter(t *testing.T) {
	rec := httptest.NewRecorder()
	writeError(rec, sandbox.ErrTransitioning)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}
	var resp api.ErrorResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if resp.Error.Code != api.CodeTransitioning {
		t.Fatalf("error code = %q, want %q", resp.Error.Code, api.CodeTransitioning)
	}
}
