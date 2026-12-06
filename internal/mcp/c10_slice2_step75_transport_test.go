package mcp_test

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

	"github.com/starsrc/bowl/internal/mcp"
)

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcErrorObj    `json:"error,omitempty"`
}

type rpcErrorObj struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func TestC10Slice2Step75_StdioInitializePingNotificationsToolsListAndErrors(t *testing.T) {
	srv := mcp.NewServer(mcp.Config{
		ServerVersion: "0.1.0-test",
	})

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test-client","version":"1.0"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":"list-1","method":"tools/list"}`,
		`{not-valid-json`,
		`{"jsonrpc":"2.0","id":3,"method":"unknown/method"}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"does_not_exist","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"arguments":"bad"}}`,
		``,
	}, "\n") + "\n"

	var out bytes.Buffer
	err := srv.ServeStdio(context.Background(), strings.NewReader(input), &out)
	require.NoError(t, err)

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	require.Len(t, lines, 7, "notifications/initialized must produce no response; got output: %s", out.String())

	var initResp rpcEnvelope
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &initResp))
	require.Equal(t, "2.0", initResp.JSONRPC)
	require.Equal(t, "1", string(initResp.ID))
	require.Nil(t, initResp.Error)
	var initResult struct {
		ProtocolVersion string `json:"protocolVersion"`
		Capabilities    struct {
			Tools map[string]any `json:"tools"`
		} `json:"capabilities"`
		ServerInfo struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"serverInfo"`
	}
	require.NoError(t, json.Unmarshal(initResp.Result, &initResult))
	require.Equal(t, "2025-03-26", initResult.ProtocolVersion)
	require.NotNil(t, initResult.Capabilities.Tools)
	require.Equal(t, "bowl-mcp", initResult.ServerInfo.Name)
	require.Equal(t, "0.1.0-test", initResult.ServerInfo.Version)

	var pingResp rpcEnvelope
	require.NoError(t, json.Unmarshal([]byte(lines[1]), &pingResp))
	require.Equal(t, "2", string(pingResp.ID))
	require.Nil(t, pingResp.Error)
	require.JSONEq(t, `{}`, string(pingResp.Result))

	var listResp rpcEnvelope
	require.NoError(t, json.Unmarshal([]byte(lines[2]), &listResp))
	require.Equal(t, `"list-1"`, string(listResp.ID))
	require.Nil(t, listResp.Error)
	var listResult struct {
		Tools []struct {
			Name        string         `json:"name"`
			Description string         `json:"description"`
			InputSchema map[string]any `json:"inputSchema"`
		} `json:"tools"`
	}
	require.NoError(t, json.Unmarshal(listResp.Result, &listResult))
	require.Len(t, listResult.Tools, 15)
	gotNames := make([]string, 0, len(listResult.Tools))
	for _, tool := range listResult.Tools {
		gotNames = append(gotNames, tool.Name)
		require.NotEmpty(t, tool.Description)
		require.Equal(t, "object", tool.InputSchema["type"])
	}
	require.Equal(t, []string{
		"sandbox_create",
		"sandbox_get",
		"sandbox_list",
		"sandbox_stop",
		"sandbox_delete",
		"exec",
		"fork_many",
		"checkpoint",
		"diff",
		"merge",
		"rewind",
		"hibernate",
		"wake",
		"read_file",
		"write_file",
	}, gotNames)

	var parseErrResp rpcEnvelope
	require.NoError(t, json.Unmarshal([]byte(lines[3]), &parseErrResp))
	require.NotNil(t, parseErrResp.Error)
	require.Equal(t, -32700, parseErrResp.Error.Code)

	var unknownMethodResp rpcEnvelope
	require.NoError(t, json.Unmarshal([]byte(lines[4]), &unknownMethodResp))
	require.Equal(t, "3", string(unknownMethodResp.ID))
	require.NotNil(t, unknownMethodResp.Error)
	require.Equal(t, -32601, unknownMethodResp.Error.Code)

	var unknownToolResp rpcEnvelope
	require.NoError(t, json.Unmarshal([]byte(lines[5]), &unknownToolResp))
	require.Equal(t, "4", string(unknownToolResp.ID))
	require.NotNil(t, unknownToolResp.Error)
	require.Equal(t, -32601, unknownToolResp.Error.Code)

	var badParamsResp rpcEnvelope
	require.NoError(t, json.Unmarshal([]byte(lines[6]), &badParamsResp))
	require.Equal(t, "5", string(badParamsResp.ID))
	require.NotNil(t, badParamsResp.Error)
	require.Equal(t, -32602, badParamsResp.Error.Code)
}

func TestC10Slice2Step75_StdioExitsCleanlyOnContextCancel(t *testing.T) {
	srv := mcp.NewServer(mcp.Config{})
	pr, pw := io.Pipe()
	defer func() { _ = pw.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- srv.ServeStdio(ctx, pr, io.Discard)
	}()

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("ServeStdio did not exit cleanly after context cancellation")
	}
}

func TestC10Slice2Step75_StreamableHTTPOriginRebindingAuthAndMethods(t *testing.T) {
	srv := mcp.NewServer(mcp.Config{
		HTTPAuthToken:  "secret-mcp-token",
		AllowedOrigins: []string{"https://console.bowl.internal"},
	})
	ts := httptest.NewServer(srv.HTTPHandler())
	defer ts.Close()

	client := ts.Client()

	getReq, err := http.NewRequest(http.MethodGet, ts.URL+"/mcp", http.NoBody)
	require.NoError(t, err)
	getReq.Header.Set("Authorization", "Bearer secret-mcp-token")
	getResp, err := client.Do(getReq)
	require.NoError(t, err)
	_ = getResp.Body.Close()
	require.Equal(t, http.StatusMethodNotAllowed, getResp.StatusCode)

	noAuthReq, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	require.NoError(t, err)
	noAuthResp, err := client.Do(noAuthReq)
	require.NoError(t, err)
	_ = noAuthResp.Body.Close()
	require.Equal(t, http.StatusUnauthorized, noAuthResp.StatusCode)

	badAuthReq, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	require.NoError(t, err)
	badAuthReq.Header.Set("Authorization", "Bearer wrong-token")
	badAuthResp, err := client.Do(badAuthReq)
	require.NoError(t, err)
	_ = badAuthResp.Body.Close()
	require.Equal(t, http.StatusUnauthorized, badAuthResp.StatusCode)

	evilOriginReq, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	require.NoError(t, err)
	evilOriginReq.Header.Set("Authorization", "Bearer secret-mcp-token")
	evilOriginReq.Header.Set("Origin", "https://evil-rebind.example")
	evilOriginResp, err := client.Do(evilOriginReq)
	require.NoError(t, err)
	_ = evilOriginResp.Body.Close()
	require.Equal(t, http.StatusForbidden, evilOriginResp.StatusCode)

	loopbackReq, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	require.NoError(t, err)
	loopbackReq.Header.Set("Authorization", "Bearer secret-mcp-token")
	loopbackReq.Header.Set("Origin", "http://127.0.0.1:3000")
	loopbackResp, err := client.Do(loopbackReq)
	require.NoError(t, err)
	body, err := io.ReadAll(loopbackResp.Body)
	_ = loopbackResp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, loopbackResp.StatusCode)
	require.Contains(t, loopbackResp.Header.Get("Content-Type"), "application/json")
	var env rpcEnvelope
	require.NoError(t, json.Unmarshal(body, &env))
	require.Equal(t, "1", string(env.ID))
	require.Nil(t, env.Error)
	require.JSONEq(t, `{}`, string(env.Result))

	allowlistedReq, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}`))
	require.NoError(t, err)
	allowlistedReq.Header.Set("Authorization", "Bearer secret-mcp-token")
	allowlistedReq.Header.Set("Origin", "https://console.bowl.internal")
	allowlistedResp, err := client.Do(allowlistedReq)
	require.NoError(t, err)
	allowBody, err := io.ReadAll(allowlistedResp.Body)
	_ = allowlistedResp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, allowlistedResp.StatusCode)
	var initEnv rpcEnvelope
	require.NoError(t, json.Unmarshal(allowBody, &initEnv))
	var initRes struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	require.NoError(t, json.Unmarshal(initEnv.Result, &initRes))
	require.Equal(t, "2024-11-05", initRes.ProtocolVersion)

	notifReq, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","method":"notifications/initialized"}`))
	require.NoError(t, err)
	notifReq.Header.Set("Authorization", "Bearer secret-mcp-token")
	notifResp, err := client.Do(notifReq)
	require.NoError(t, err)
	_ = notifResp.Body.Close()
	require.Equal(t, http.StatusAccepted, notifResp.StatusCode)

	for _, allowedLoopback := range []string{"http://localhost:5173", "http://[::1]:8080"} {
		req, reqErr := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":11,"method":"ping"}`))
		require.NoError(t, reqErr)
		req.Header.Set("Authorization", "Bearer secret-mcp-token")
		req.Header.Set("Origin", allowedLoopback)
		resp, doErr := client.Do(req)
		require.NoError(t, doErr)
		_ = resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode, "origin=%s", allowedLoopback)
	}

	spoofReq, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":12,"method":"ping"}`))
	require.NoError(t, err)
	spoofReq.Header.Set("Authorization", "Bearer secret-mcp-token")
	spoofReq.Header.Set("Origin", "http://localhost.attacker.example")
	spoofResp, err := client.Do(spoofReq)
	require.NoError(t, err)
	_ = spoofResp.Body.Close()
	require.Equal(t, http.StatusForbidden, spoofResp.StatusCode)

	badVerReq, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"1.0","id":13,"method":"ping"}`))
	require.NoError(t, err)
	badVerReq.Header.Set("Authorization", "Bearer secret-mcp-token")
	badVerResp, err := client.Do(badVerReq)
	require.NoError(t, err)
	badVerBody, err := io.ReadAll(badVerResp.Body)
	_ = badVerResp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, badVerResp.StatusCode)
	var badVerEnv rpcEnvelope
	require.NoError(t, json.Unmarshal(badVerBody, &badVerEnv))
	require.NotNil(t, badVerEnv.Error)
	require.Equal(t, -32600, badVerEnv.Error.Code)

	oversized := strings.Repeat("a", (8<<20)+16)
	bigReq, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(oversized))
	require.NoError(t, err)
	bigReq.Header.Set("Authorization", "Bearer secret-mcp-token")
	bigResp, err := client.Do(bigReq)
	require.NoError(t, err)
	_ = bigResp.Body.Close()
	require.Equal(t, http.StatusRequestEntityTooLarge, bigResp.StatusCode)
}

func TestC10Slice2Step75_ServeHTTPListensAndShutsDownOnCancel(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	srv := mcp.NewServer(mcp.Config{})
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ServeHTTP(ctx, addr)
	}()

	client := &http.Client{Timeout: time.Second}
	var resp *http.Response
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		req, reqErr := http.NewRequest(http.MethodPost, "http://"+addr+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":7,"method":"ping"}`))
		require.NoError(t, reqErr)
		resp, err = client.Do(req)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	cancel()
	select {
	case serveErr := <-errCh:
		require.NoError(t, serveErr)
	case <-time.After(2 * time.Second):
		t.Fatal("ServeHTTP did not shut down cleanly")
	}
}
