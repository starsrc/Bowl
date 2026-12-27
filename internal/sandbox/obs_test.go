package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

type wideEventRecord struct {
	Level            string  `json:"level"`
	Msg              string  `json:"msg"`
	SandboxID        string  `json:"sandbox_id"`
	VolumeID         *string `json:"volume_id"`
	ExitCode         int     `json:"exit_code"`
	StoragePrepareMs *int64  `json:"storage_prepare_ms"`
	VMMBootMs        *int64  `json:"vmm_boot_ms"`
	AgentReadyMs     *int64  `json:"agent_ready_ms"`
	BootstrapMs      *int64  `json:"bootstrap_ms"`
	TotalMs          *int64  `json:"total_ms"`
	Error            *string `json:"error"`
}

func newPipeAgentClient(t *testing.T, handler agentproto.Handler) *agentproto.Client {
	t.Helper()
	srv := agentproto.NewServer(handler)
	srvCtx, srvCancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	cli := agentproto.NewClient(func(context.Context) (io.ReadWriteCloser, error) {
		clientConn, serverConn := net.Pipe()
		wg.Go(func() {
			_ = srv.ServeConn(srvCtx, serverConn)
		})
		return clientConn, nil
	})
	t.Cleanup(func() {
		srvCancel()
		_ = cli.Close()
		wg.Wait()
	})
	return cli
}

func TestManagerActiveCount(t *testing.T) {
	mgr := &Manager{
		sandboxes: map[ID]*instance{
			"sb-active": {id: "sb-active", readOnly: true},
		},
		creating: map[ID]struct{}{
			"sb-reserved": {},
		},
	}
	if got, want := mgr.ActiveCount(), 1; got != want {
		t.Errorf("ActiveCount() = %d, want %d", got, want)
	}
}

func TestManagerWideEvents(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	agentCli := newPipeAgentClient(t, agentproto.HandlerFuncs{
		ExecFunc: func(_ context.Context, _ agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			return agentproto.ExecResponse{ExitCode: 3, Stdout: []byte("hi")}, nil
		},
	})

	mgr := &Manager{
		logger: logger,
		sandboxes: map[ID]*instance{
			"sb-active": {
				id:       "sb-active",
				readOnly: true,
				agent:    agentCli,
			},
		},
		creating: map[ID]struct{}{
			"sb-reserved": {},
		},
	}

	ctx := t.Context()
	resp, err := mgr.Exec(ctx, "sb-active", ExecRequest{Command: "echo"})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if got, want := resp.ExitCode, 3; got != want {
		t.Errorf("Exec ExitCode = %d, want %d", got, want)
	}

	if _, err := mgr.Create(ctx, CreateOptions{ID: "sb-bad"}); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("Create(invalid) err = %v, want ErrInvalidInput", err)
	}

	if err := mgr.Destroy(ctx, "sb-active"); err != nil {
		t.Fatalf("Destroy: %v", err)
	}
	if got, want := mgr.ActiveCount(), 0; got != want {
		t.Errorf("ActiveCount() after Destroy = %d, want %d", got, want)
	}

	dec := json.NewDecoder(&logBuf)
	events := make(map[string]wideEventRecord)
	for {
		var rec wideEventRecord
		err := dec.Decode(&rec)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode wide event JSON: %v", err)
		}
		events[rec.Msg] = rec
	}

	if got, want := len(events), 3; got != want {
		t.Fatalf("decoded %d wide events, want %d", got, want)
	}

	t.Run("exec", func(t *testing.T) {
		rec, ok := events["sandbox.exec"]
		if !ok {
			t.Fatalf("missing sandbox.exec event")
		}
		if rec.Level != "INFO" || rec.SandboxID != "sb-active" || rec.ExitCode != 3 {
			t.Errorf("sandbox.exec = %+v, want INFO sb-active exit_code=3", rec)
		}
	})

	t.Run("create", func(t *testing.T) {
		rec, ok := events["sandbox.create"]
		if !ok {
			t.Fatalf("missing sandbox.create event")
		}
		if rec.Level != "ERROR" {
			t.Errorf("sandbox.create level = %q, want ERROR", rec.Level)
		}
		if rec.VolumeID == nil || rec.StoragePrepareMs == nil || rec.VMMBootMs == nil ||
			rec.AgentReadyMs == nil || rec.BootstrapMs == nil || rec.TotalMs == nil || rec.Error == nil {
			t.Errorf("sandbox.create missing required wide event fields: %+v", rec)
		}
	})

	t.Run("destroy", func(t *testing.T) {
		rec, ok := events["sandbox.destroy"]
		if !ok {
			t.Fatalf("missing sandbox.destroy event")
		}
		if rec.Level != "INFO" || rec.SandboxID != "sb-active" {
			t.Errorf("sandbox.destroy = %+v, want INFO sb-active", rec)
		}
	})
}
