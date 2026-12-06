package compute

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/wschan"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestC5Step36_ComputeService_GivenSecretsInRequestsAndErrors_ThenStructuredLogsAndResponsesEmitZeroSecrets(t *testing.T) {
	t.Parallel()

	grantSecret := []byte("0123456789abcdef0123456789abcdef")
	grantToken, err := wschan.IssueToken(grantSecret, wschan.Grant{
		DiskID:             uuid.New(),
		Branch:             "main",
		SandboxInstanceUID: uuid.New(),
		ExpiresAt:          time.Now().UTC().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	const (
		bearerToken = "control-plane-bearer-secret-5555"
		envSecret1  = "env-super-secret-value-9999"
		envSecret2  = "db-password-secret-8888"
		execStdin   = "exec-stdin-secret-payload-7777"
		procStdin   = "proc-stdin-secret-payload-6666"
		ptyEnvVal   = "pty-env-secret-value-4444"
	)

	var logBuf lockedBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	backend := newFakeComputeBackend()
	backend.createErr = fmt.Errorf("mount workspace failed with token=%s and Authorization: Bearer %s", grantToken, bearerToken)
	backend.execError = fmt.Errorf("guest exec failed: env=%s stdin=%s token=%s", envSecret1, execStdin, grantToken)
	backend.stdinErr = fmt.Errorf("write stdin failed for payload %s", procStdin)
	backend.sandboxes = []sandbox.Info{
		{
			SandboxID:          "sb-leaked-lasterr",
			SandboxInstanceUID: uuid.New(),
			State:              computestore.StateFailed,
			LastError:          "failed mounting with grant " + grantToken,
			CreatedAt:          time.Now().UTC(),
			UpdatedAt:          time.Now().UTC(),
		},
	}

	srv, err := New(Params{
		Backend: backend,
		Auth:    config.AuthConfig{TokenVal: bearerToken},
		Logger:  logger,
	})
	require.NoError(t, err)

	pattern, handler := srv.HTTPHandler()
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	ts, httpCli := newH2CTestServer(t, mux)
	client := computev1connect.NewComputeServiceClient(httpCli, ts.URL)

	createReq := connect.NewRequest(&computev1.CreateSandboxRequest{SandboxId: "sb-create-fail"})
	createReq.Header().Set("Authorization", "Bearer "+bearerToken)
	_, createErr := client.CreateSandbox(context.Background(), createReq)
	require.Error(t, createErr)
	require.NotContains(t, createErr.Error(), grantToken)
	require.NotContains(t, createErr.Error(), bearerToken)

	getReq := connect.NewRequest(&computev1.GetSandboxRequest{SandboxId: "sb-leaked-lasterr"})
	getReq.Header().Set("Authorization", "Bearer "+bearerToken)
	getResp, err := client.GetSandbox(context.Background(), getReq)
	require.NoError(t, err)
	require.NotContains(t, getResp.Msg.GetSandbox().GetLastError(), grantToken)
	require.Contains(t, getResp.Msg.GetSandbox().GetLastError(), redactedTokenPlaceholder)

	execReq := connect.NewRequest(&computev1.ExecSandboxRequest{
		SandboxId: "sb-leaked-lasterr",
		Command:   []string{"env"},
		Env:       []string{"API_KEY=" + envSecret1, "DB_PASS=" + envSecret2},
		Stdin:     []byte(execStdin),
	})
	execReq.Header().Set("Authorization", "Bearer "+bearerToken)
	execStream, err := client.ExecSandbox(context.Background(), execReq)
	require.NoError(t, err)
	require.False(t, execStream.Receive())
	require.Error(t, execStream.Err())
	require.NotContains(t, execStream.Err().Error(), envSecret1)
	require.NotContains(t, execStream.Err().Error(), envSecret2)
	require.NotContains(t, execStream.Err().Error(), execStdin)
	require.NotContains(t, execStream.Err().Error(), grantToken)
	require.NoError(t, execStream.Close())

	stdinReq := connect.NewRequest(&computev1.WriteSandboxProcessStdinRequest{
		SandboxId: "sb-leaked-lasterr",
		ProcId:    "proc-1",
		Data:      []byte(procStdin),
		CloseEof:  true,
	})
	stdinReq.Header().Set("Authorization", "Bearer "+bearerToken)
	_, stdinErr := client.WriteSandboxProcessStdin(context.Background(), stdinReq)
	require.Error(t, stdinErr)
	require.NotContains(t, stdinErr.Error(), procStdin)

	ptyStream := client.PTYSandbox(context.Background())
	ptyStream.RequestHeader().Set("Authorization", "Bearer "+bearerToken)
	require.NoError(t, ptyStream.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Spawn{
			Spawn: &computev1.PTYSpawnInit{
				SandboxId: "sb-leaked-lasterr",
				Command:   []string{"/bin/sh"},
				Env:       []string{"PTY_SECRET=" + ptyEnvVal},
			},
		},
	}))
	_, err = ptyStream.Receive()
	require.NoError(t, err)
	require.NoError(t, ptyStream.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Detach{Detach: &computev1.PTYDetach{}},
	}))
	require.NoError(t, ptyStream.CloseRequest())
	_, _ = ptyStream.Receive()

	logs := logBuf.String()
	require.NotEmpty(t, logs)
	for _, secret := range []string{
		grantToken,
		bearerToken,
		envSecret1,
		envSecret2,
		execStdin,
		procStdin,
		ptyEnvVal,
	} {
		require.NotContains(t, logs, secret, "structured logs must never emit secret %q", secret)
	}
	require.Contains(t, logs, "API_KEY")
	require.Contains(t, logs, "PTY_SECRET")
}

func TestC5Step36_ListSandboxes_GivenActiveAndHistoricalRecords_ThenFiltersDefaultAndIncludesAllOnFlag(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	uidActiveOld1 := uuid.New()
	uidActiveOld2 := uuid.New()
	uidActiveCur := uuid.New()
	uidStoppedOld := uuid.New()
	uidStoppedLatest := uuid.New()
	uidOrphan := uuid.New()
	uidSpawning := uuid.New()

	backend := newFakeComputeBackend()
	backend.sandboxes = []sandbox.Info{
		{SandboxID: "sb-a", SandboxInstanceUID: uidActiveOld1, State: computestore.StateStopped, CreatedAt: baseTime, UpdatedAt: baseTime},
		{SandboxID: "sb-a", SandboxInstanceUID: uidActiveOld2, State: computestore.StateFailed, CreatedAt: baseTime.Add(time.Minute), UpdatedAt: baseTime.Add(time.Minute)},
		{SandboxID: "sb-a", SandboxInstanceUID: uidActiveCur, State: computestore.StateRunning, CreatedAt: baseTime.Add(2 * time.Minute), UpdatedAt: baseTime.Add(2 * time.Minute)},
		{SandboxID: "sb-b", SandboxInstanceUID: uidStoppedOld, State: computestore.StateStopped, CreatedAt: baseTime, UpdatedAt: baseTime},
		{SandboxID: "sb-b", SandboxInstanceUID: uidStoppedLatest, State: computestore.StateFailed, CreatedAt: baseTime.Add(3 * time.Minute), UpdatedAt: baseTime.Add(3 * time.Minute)},
		{SandboxID: "sb-c", SandboxInstanceUID: uidOrphan, State: computestore.StateOrphaned, CreatedAt: baseTime.Add(4 * time.Minute), UpdatedAt: baseTime.Add(4 * time.Minute)},
		{SandboxID: "sb-d", SandboxInstanceUID: uidSpawning, State: computestore.StateSpawning, CreatedAt: baseTime.Add(5 * time.Minute), UpdatedAt: baseTime.Add(5 * time.Minute)},
	}

	srv, err := New(Params{
		Backend: backend,
		Auth:    config.AuthConfig{AllowInsecureLoopbackDevVal: true},
	})
	require.NoError(t, err)

	pattern, handler := srv.HTTPHandler()
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	ts, httpCli := newH2CTestServer(t, mux)
	client := computev1connect.NewComputeServiceClient(httpCli, ts.URL)

	defaultResp, err := client.ListSandboxes(context.Background(), connect.NewRequest(&computev1.ListSandboxesRequest{}))
	require.NoError(t, err)
	gotDefaultUIDs := make([]string, 0, len(defaultResp.Msg.GetSandboxes()))
	for _, sb := range defaultResp.Msg.GetSandboxes() {
		gotDefaultUIDs = append(gotDefaultUIDs, sb.GetSandboxInstanceUid())
	}
	require.Equal(t, []string{
		uidActiveCur.String(),
		uidStoppedLatest.String(),
		uidOrphan.String(),
		uidSpawning.String(),
	}, gotDefaultUIDs)

	allResp, err := client.ListSandboxes(context.Background(), connect.NewRequest(&computev1.ListSandboxesRequest{
		IncludeAll: true,
	}))
	require.NoError(t, err)
	require.Len(t, allResp.Msg.GetSandboxes(), 7)
}

func TestC5Step35_ComputeService_GivenOversizedUnaryRequest_ThenBoundedByPerRouteMaxBytes(t *testing.T) {
	t.Parallel()

	backend := newFakeComputeBackend()
	srv, err := New(Params{
		Backend:      backend,
		Auth:         config.AuthConfig{AllowInsecureLoopbackDevVal: true},
		ReadMaxBytes: 1024,
	})
	require.NoError(t, err)

	pattern, handler := srv.HTTPHandler()
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	ts, httpCli := newH2CTestServer(t, mux)
	client := computev1connect.NewComputeServiceClient(httpCli, ts.URL)

	_, err = client.WriteSandboxProcessStdin(context.Background(), connect.NewRequest(&computev1.WriteSandboxProcessStdinRequest{
		SandboxId: "sb-1",
		ProcId:    "proc-1",
		Data:      bytes.Repeat([]byte("Z"), 4096),
	}))
	require.Error(t, err)
	require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err))
}
