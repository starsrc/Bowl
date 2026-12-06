package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/api/e2b"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
)

func startBowldForE2BTest(t *testing.T, e2bEnabled bool, e2bPrefix, token string) (pubAddr string, stop func()) {
	t.Helper()

	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr = net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal: token,
	})
	cfg.Compute = validBowldComputeConfig(t, "")
	cfg.Compute.E2BEnabledVal = e2bEnabled
	cfg.Compute.E2BPrefixVal = e2bPrefix

	hooks := shutdownObserverHooks{
		orphanCleaner: computestore.OrphanCleanerFunc(func(_ context.Context, _ computestore.SandboxRecord) error {
			return nil
		}),
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfigAndHooks(ctx, cfg, hooks)
	}()

	waitAdminReadyz(t, adminAddr)

	stop = func() {
		cancel()
		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(5 * time.Second):
			t.Fatal("bowld did not stop cleanly")
		}
	}
	return pubAddr, stop
}

func TestC10Step74_BowldServe_GivenE2BEnabled_ThenMountsE2BFacadeWithAuthAndPrefix(t *testing.T) {
	t.Run("DefaultPrefixMountsWithFailClosedAuth", func(t *testing.T) {
		const token = "test-c10-e2b-token"
		pubAddr, stop := startBowldForE2BTest(t, true, "", token)
		defer stop()

		reqNoAuth, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/e2b/v1/sandboxes", http.NoBody)
		require.NoError(t, err)
		respNoAuth, err := http.DefaultClient.Do(reqNoAuth)
		require.NoError(t, err)
		var errResp e2b.ErrorResponse
		require.NoError(t, json.NewDecoder(respNoAuth.Body).Decode(&errResp))
		_ = respNoAuth.Body.Close()
		require.Equal(t, http.StatusUnauthorized, respNoAuth.StatusCode)
		require.Equal(t, http.StatusUnauthorized, errResp.Code)
		require.Equal(t, "unauthorized", errResp.Message)

		reqAPIKey, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/e2b/v1/sandboxes", http.NoBody)
		require.NoError(t, err)
		reqAPIKey.Header.Set("X-API-Key", token)
		respAPIKey, err := http.DefaultClient.Do(reqAPIKey)
		require.NoError(t, err)
		var sandboxes []e2b.SandboxResponse
		require.NoError(t, json.NewDecoder(respAPIKey.Body).Decode(&sandboxes))
		_ = respAPIKey.Body.Close()
		require.Equal(t, http.StatusOK, respAPIKey.StatusCode)
		require.Empty(t, sandboxes)

		reqBearer, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/e2b/v1/sandboxes/missing-sb", http.NoBody)
		require.NoError(t, err)
		reqBearer.Header.Set("Authorization", "Bearer "+token)
		respBearer, err := http.DefaultClient.Do(reqBearer)
		require.NoError(t, err)
		_ = respBearer.Body.Close()
		require.Equal(t, http.StatusNotFound, respBearer.StatusCode)
	})

	t.Run("CustomPrefixNormalizedAndOldPrefixNotMounted", func(t *testing.T) {
		const token = "test-c10-custom-prefix-token"
		pubAddr, stop := startBowldForE2BTest(t, true, "/custom/e2b/", token)
		defer stop()

		reqCustom, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/custom/e2b/sandboxes", http.NoBody)
		require.NoError(t, err)
		reqCustom.Header.Set("X-API-Key", token)
		respCustom, err := http.DefaultClient.Do(reqCustom)
		require.NoError(t, err)
		_ = respCustom.Body.Close()
		require.Equal(t, http.StatusOK, respCustom.StatusCode)

		reqDefault, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/e2b/v1/sandboxes", http.NoBody)
		require.NoError(t, err)
		reqDefault.Header.Set("X-API-Key", token)
		respDefault, err := http.DefaultClient.Do(reqDefault)
		require.NoError(t, err)
		_ = respDefault.Body.Close()
		require.Equal(t, http.StatusNotFound, respDefault.StatusCode)
	})

	t.Run("DisabledDoesNotMountE2BRoute", func(t *testing.T) {
		const token = "test-c10-disabled-token"
		pubAddr, stop := startBowldForE2BTest(t, false, "/e2b/v1", token)
		defer stop()

		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+pubAddr+"/e2b/v1/sandboxes", http.NoBody)
		require.NoError(t, err)
		req.Header.Set("X-API-Key", token)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		require.Equal(t, http.StatusNotFound, resp.StatusCode)
	})
}
