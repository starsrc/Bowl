package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
)

func newMCPTestBackend(t *testing.T) (*httptest.Server, *stubComputeService) {
	t.Helper()
	comp := newStubComputeService()
	mux := http.NewServeMux()
	cPath, cHandler := computev1connect.NewComputeServiceHandler(comp)
	mux.Handle(cPath, cHandler)
	sPath, sHandler := storagev1connect.NewStorageServiceHandler(&storagev1connect.UnimplementedStorageServiceHandler{})
	mux.Handle(sPath, sHandler)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts, comp
}

func TestC10Slice2Step76_MCPCLIStdioRoundTrip(t *testing.T) {
	ts, _ := newMCPTestBackend(t)

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"sandbox_list","arguments":{}}}`,
	}, "\n") + "\n"

	rt := defaultCLIRuntime()
	rt.computeHTTPClient = ts.Client()
	rt.diskHTTPClient = ts.Client()
	rt.diskStdin = strings.NewReader(input)

	var stdout, stderr bytes.Buffer
	code := executeWithRuntime(rt, []string{"--endpoint", ts.URL, "mcp"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr: %s", stderr.String())

	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	require.Len(t, lines, 3, "stdout: %s", stdout.String())

	var initResp struct {
		Result struct {
			ServerInfo struct {
				Name string `json:"name"`
			} `json:"serverInfo"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &initResp))
	require.Equal(t, "bowl-mcp", initResp.Result.ServerInfo.Name)

	var listResp struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal([]byte(lines[1]), &listResp))
	require.Len(t, listResp.Result.Tools, 15)

	var callResp struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal([]byte(lines[2]), &callResp))
	require.False(t, callResp.Result.IsError)
	require.NotEmpty(t, callResp.Result.Content)
	require.Contains(t, callResp.Result.Content[0].Text, `"sandboxes"`)
}

func TestC10Slice2Step76_MCPCLIHTTPTransportAndEnvToken(t *testing.T) {
	ts, _ := newMCPTestBackend(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	t.Setenv("BOWL_MCP_HTTP_TOKEN", "env-secret-token")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rt := defaultCLIRuntime()
	rt.computeHTTPClient = ts.Client()
	rt.diskHTTPClient = ts.Client()
	rt.mcpCtx = ctx

	var stdout, stderr bytes.Buffer
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- executeWithRuntime(rt, []string{
			"--endpoint", ts.URL,
			"mcp",
			"--transport", "http",
			"--listen", listenAddr,
			"--allow-origin", "https://ui.bowl.internal",
		}, &stdout, &stderr)
	}()

	client := &http.Client{Timeout: time.Second}
	var resp *http.Response
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		req, reqErr := http.NewRequest(http.MethodPost, "http://"+listenAddr+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		require.NoError(t, reqErr)
		resp, err = client.Do(req)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.NoError(t, err, "stderr: %s", stderr.String())
	_ = resp.Body.Close()
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	authReq, err := http.NewRequest(http.MethodPost, "http://"+listenAddr+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"ping"}`))
	require.NoError(t, err)
	authReq.Header.Set("Authorization", "Bearer env-secret-token")
	authReq.Header.Set("Origin", "https://ui.bowl.internal")
	authResp, err := client.Do(authReq)
	require.NoError(t, err)
	body, err := io.ReadAll(authResp.Body)
	_ = authResp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, authResp.StatusCode)
	require.Contains(t, string(body), `"result":{}`)

	cancel()
	select {
	case code := <-codeCh:
		require.Equal(t, 0, code, "stderr: %s", stderr.String())
	case <-time.After(2 * time.Second):
		t.Fatal("bowl mcp --transport http did not shut down cleanly")
	}
}

func TestC10Slice2Step76_MCPCLIRejectsInvalidTransportFailClosed(t *testing.T) {
	rt := defaultCLIRuntime()
	var stdout, stderr bytes.Buffer
	code := executeWithRuntime(rt, []string{"mcp", "--transport", "websocket"}, &stdout, &stderr)
	require.Equal(t, 2, code)
	require.Contains(t, stderr.String(), "invalid --transport")
	require.Empty(t, stdout.String())
}
