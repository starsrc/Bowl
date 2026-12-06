package storage

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
)

func TestC5Step34_StorageServer_GivenPerRouteMaxBytes_WhenStreamingRouteExemptAndUnaryBounded_ThenEnforcesPerRouteLimits(t *testing.T) {
	t.Parallel()

	node, err := disk.OpenNode(disk.NodeOptions{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	const maxBytes int64 = 1024
	const secret = "step34-maxbytes-token"

	echoBytes := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, readErr := io.Copy(io.Discard, r.Body)
		if readErr != nil {
			http.Error(w, readErr.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		if n == 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	srv, err := New(Params{
		Config: config.ServerConfig{
			ServerReadMaxBytes: maxBytes,
		},
		Auth: config.AuthConfig{TokenVal: secret},
		Node: node,
		ExtraRoutes: []ExtraRoute{
			{
				Pattern:        "/test-bounded/",
				Handler:        echoBytes,
				ExemptMaxBytes: false,
			},
			{
				Pattern:        "/test-stream/",
				Handler:        echoBytes,
				ExemptMaxBytes: true,
			},
		},
	})
	require.NoError(t, err)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	oversized := bytes.Repeat([]byte("a"), 2048)

	boundedReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost, ts.URL+"/test-bounded/op", bytes.NewReader(oversized))
	require.NoError(t, err)
	boundedResp, err := ts.Client().Do(boundedReq)
	require.NoError(t, err)
	require.NoError(t, boundedResp.Body.Close())
	require.Equal(t, http.StatusRequestEntityTooLarge, boundedResp.StatusCode)

	streamReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost, ts.URL+"/test-stream/op", bytes.NewReader(oversized))
	require.NoError(t, err)
	streamResp, err := ts.Client().Do(streamReq)
	require.NoError(t, err)
	require.NoError(t, streamResp.Body.Close())
	require.Equal(t, http.StatusOK, streamResp.StatusCode)
}
