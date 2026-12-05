package rpc

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
)

type stubStreamingClientConn struct {
	connect.StreamingClientConn
	reqHeader http.Header
}

func (s *stubStreamingClientConn) RequestHeader() http.Header {
	return s.reqHeader
}

func TestStep14_RPCClient_GivenExplicitTokenOverridesEnv_AttachesTrimmedBearerHeader(t *testing.T) {
	t.Setenv(EnvToken, "env-fallback-token")
	require.Equal(t, "explicit-token", ResolveToken("  explicit-token \t"))

	handler := &scriptedReadHandler{}
	client, err := NewClientFromConfig(ClientConfig{
		Endpoint:   "http://127.0.0.1:9000",
		Token:      "  explicit-token \n",
		HTTPClient: newInMemoryHTTPClient(handler),
	})
	require.NoError(t, err)

	_, err = client.ReadBranchNode(context.Background(), connect.NewRequest(&storagev1.ReadBranchNodeRequest{Ino: 1, Size: 2}))
	require.NoError(t, err)
	require.Equal(t, "Bearer explicit-token", handler.lastAuth)
}

func TestStep14_RPCClient_GivenWhitespaceOrEmptyToken_FallsBackToEnvOrOmitsAuthorizationHeader(t *testing.T) {
	t.Run("whitespace cfg.Token falls back to trimmed BOWL_TOKEN", func(t *testing.T) {
		t.Setenv(EnvToken, "  env-trimmed-secret  ")
		require.Equal(t, "env-trimmed-secret", ResolveToken("   \t "))

		handler := &scriptedReadHandler{}
		client, err := NewClientFromConfig(ClientConfig{
			Endpoint:   "http://127.0.0.1:9000",
			Token:      "   ",
			HTTPClient: newInMemoryHTTPClient(handler),
		})
		require.NoError(t, err)

		_, err = client.ReadBranchNode(context.Background(), connect.NewRequest(&storagev1.ReadBranchNodeRequest{Ino: 1, Size: 2}))
		require.NoError(t, err)
		require.Equal(t, "Bearer env-trimmed-secret", handler.lastAuth)
	})

	t.Run("empty cfg.Token and unset BOWL_TOKEN omit Authorization header", func(t *testing.T) {
		t.Setenv(EnvToken, "")
		require.Empty(t, ResolveToken(""))

		var authHeaderPresent bool
		handler := &scriptedReadHandler{}
		inMemClient := newInMemoryHTTPClient(handler)
		client, err := NewClientFromConfig(ClientConfig{
			Endpoint: "http://127.0.0.1:9000",
			HTTPClient: &http.Client{
				Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
					_, authHeaderPresent = req.Header["Authorization"]
					return inMemClient.Transport.RoundTrip(req)
				}),
			},
		})
		require.NoError(t, err)

		_, err = client.ReadBranchNode(context.Background(), connect.NewRequest(&storagev1.ReadBranchNodeRequest{Ino: 1, Size: 2}))
		require.NoError(t, err)
		require.False(t, authHeaderPresent, "Authorization header must be omitted when no token is configured")
		require.Empty(t, handler.lastAuth)
	})
}

func TestStep14_RPCClient_GivenBearerToken_AttachesHeaderOnStreamingClientAndNeverLogsSecret(t *testing.T) {
	const secretToken = "super-secret-bearer-token-999"

	t.Run("streaming client interceptor sets Authorization header", func(t *testing.T) {
		interceptor := newBearerAuthInterceptor(secretToken)
		stubConn := &stubStreamingClientConn{reqHeader: make(http.Header)}
		wrapped := interceptor.WrapStreamingClient(func(_ context.Context, _ connect.Spec) connect.StreamingClientConn {
			return stubConn
		})

		conn := wrapped(context.Background(), connect.Spec{StreamType: connect.StreamTypeBidi})
		require.Same(t, stubConn, conn)
		require.Equal(t, "Bearer "+secretToken, conn.RequestHeader().Get("Authorization"))
	})

	t.Run("slow RPC error logging does not leak bearer token", func(t *testing.T) {
		t.Setenv(EnvToken, "")
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		clk := newAutoAdvanceClock(time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC))

		handler := &scriptedReadHandler{
			onCall: func() {
				clk.Advance(2 * time.Second)
			},
			steps: []func(context.Context, *connect.Request[storagev1.ReadBranchNodeRequest]) (*connect.Response[storagev1.ReadBranchNodeResponse], error){
				func(_ context.Context, _ *connect.Request[storagev1.ReadBranchNodeRequest]) (*connect.Response[storagev1.ReadBranchNodeResponse], error) {
					return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("invalid bearer token"))
				},
			},
		}

		client, err := newClientWithClock(ClientConfig{
			Endpoint:    "http://127.0.0.1:9000",
			Token:       secretToken,
			HTTPClient:  newInMemoryHTTPClient(handler),
			RetryConfig: &RetryConfig{Disable: true},
			Logger:      logger,
		}, clk)
		require.NoError(t, err)

		_, callErr := client.ReadBranchNode(context.Background(), connect.NewRequest(&storagev1.ReadBranchNodeRequest{Ino: 1, Size: 2}))
		require.Error(t, callErr)
		require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(callErr))
		require.Equal(t, "Bearer "+secretToken, handler.lastAuth)
		require.Contains(t, logBuf.String(), "slow_rpc")
		require.NotContains(t, logBuf.String(), secretToken)
		require.NotContains(t, callErr.Error(), secretToken)
	})
}
