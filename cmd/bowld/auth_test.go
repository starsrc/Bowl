package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/pkg/observability"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/config"
)

type bowldTestPKIFiles struct {
	caFile     string
	serverCert string
	serverKey  string
	caPool     *x509.CertPool
	clientCert tls.Certificate
}

func writeBowldTestPKIFiles(t *testing.T) bowldTestPKIFiles {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "bowld-test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)
	caPool := x509.NewCertPool()
	caPool.AddCert(caCert)

	caFile := filepath.Join(dir, "ca.crt")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600))

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	require.NoError(t, err)
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	require.NoError(t, err)

	serverCertPath := filepath.Join(dir, "server.crt")
	serverKeyPath := filepath.Join(dir, "server.key")
	require.NoError(t, os.WriteFile(serverCertPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}), 0o600))
	require.NoError(t, os.WriteFile(serverKeyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER}), 0o600))

	cliKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cliTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "bowld-test-client"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	cliDER, err := x509.CreateCertificate(rand.Reader, cliTmpl, caCert, &cliKey.PublicKey, caKey)
	require.NoError(t, err)

	return bowldTestPKIFiles{
		caFile:     caFile,
		serverCert: serverCertPath,
		serverKey:  serverKeyPath,
		caPool:     caPool,
		clientCert: tls.Certificate{
			Certificate: [][]byte{cliDER, caDER},
			PrivateKey:  cliKey,
		},
	}
}

func makeBowldTestConfig(t *testing.T, pubPort, adminPort int, auth config.AuthConfig) *config.Config {
	t.Helper()
	obsCfg := observability.DefaultConfig()
	obsCfg.AdminAddr = "off"
	obsCfg.MetricsEnabled = true
	obsCfg.OtelEnabled = false
	obsCfg.PprofEnabled = auth.AdminEnablePprof()

	return &config.Config{
		ServerConfig: config.ServerConfig{
			ServerHost:              "127.0.0.1",
			ServerPort:              pubPort,
			InternalServerHost:      "127.0.0.1",
			InternalServerPort:      adminPort,
			ServerReadHeaderTimeout: time.Second,
			ServerStopTimeout:       2 * time.Second,
			ServerReadMaxBytes:      config.DefaultServerReadMaxBytes,
		},
		EnvConfig: obsCfg,
		Auth:      auth,
		Meta: config.MetaConfig{
			AtimeModeVal:              config.DefaultAtimeMode,
			EntryTimeoutSecondsVal:    config.DefaultEntryTimeoutSeconds,
			AttrTimeoutSecondsVal:     config.DefaultAttrTimeoutSeconds,
			DirEntryTimeoutSecondsVal: config.DefaultDirEntryTimeoutSeconds,
			DiskIdleTTLVal:            config.DefaultDiskIdleTTL,
			GCIdleTTLVal:              0,
			StorageDataDirVal:         t.TempDir(),
		},
	}
}

func waitAdminReadyz(t *testing.T, adminAddr string) {
	t.Helper()
	httpClient := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+adminAddr+"/readyz", http.NoBody)
		if reqErr != nil {
			return false
		}
		resp, doErr := httpClient.Do(req)
		if doErr != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 5*time.Second, 15*time.Millisecond)
}

func TestC2Step13_BowldCLI_GivenAllowInsecureLoopbackDevFlag_ThenParsesAndDocumentsInUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer
	called := false
	code := runMain([]string{"serve", "--allow-insecure-loopback-dev"}, &stdout, &stderr, func(_ context.Context) error {
		called = true
		return nil
	})
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.True(t, called)

	stdout.Reset()
	stderr.Reset()
	helpCode := runMain([]string{"--help"}, &stdout, &stderr, nil)
	require.Equal(t, 0, helpCode)
	require.Contains(t, stdout.String(), "--allow-insecure-loopback-dev")
}

func TestC2Step13_BowldRunWithConfig_GivenNoAuthOrNonLoopbackDev_ThenFailsClosed(t *testing.T) {
	t.Run("no_auth_fails_closed", func(t *testing.T) {
		cfg := makeBowldTestConfig(t, reserveFreePort(t), reserveFreePort(t), config.AuthConfig{})
		err := runWithConfig(context.Background(), cfg)
		require.Error(t, err)
		require.Contains(t, err.Error(), "control-plane auth required")
	})

	t.Run("non_loopback_dev_opt_out_fails_closed", func(t *testing.T) {
		cfg := makeBowldTestConfig(t, reserveFreePort(t), reserveFreePort(t), config.AuthConfig{
			AllowInsecureLoopbackDevVal: true,
		})
		cfg.ServerHost = "0.0.0.0"
		err := runWithConfig(context.Background(), cfg)
		require.Error(t, err)
		require.Contains(t, err.Error(), "loopback")
	})
}

func TestC2Step13_BowldRunWithConfig_GivenBearerTokenAndAdminToken_ThenEnforcesControlPlaneAndTieredAdmin(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal:             "bowld-control-secret-9000",
		AdminMetricsTokenVal: "bowld-metrics-secret-9090",
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfig(ctx, cfg)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(5 * time.Second):
			t.Fatal("bowld did not stop cleanly")
		}
	})

	waitAdminReadyz(t, adminAddr)

	rpcClient := storagev1connect.NewStorageServiceClient(&http.Client{Timeout: 2 * time.Second}, "http://"+pubAddr)
	_, unauthErr := rpcClient.ListDisks(context.Background(), connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 5}))
	require.Error(t, unauthErr)
	require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(unauthErr))

	authReq := connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 5})
	authReq.Header().Set("Authorization", "Bearer bowld-control-secret-9000")
	resp, okErr := rpcClient.ListDisks(context.Background(), authReq)
	require.NoError(t, okErr)
	require.Empty(t, resp.Msg.GetDisks())

	httpClient := &http.Client{Timeout: 2 * time.Second}
	checkAdminStatus := func(path, authHeader string, wantStatus int) {
		t.Helper()
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+adminAddr+path, http.NoBody)
		require.NoError(t, reqErr)
		if authHeader != "" {
			req.Header.Set("Authorization", authHeader)
		}
		httpResp, doErr := httpClient.Do(req)
		require.NoError(t, doErr)
		_, _ = io.Copy(io.Discard, httpResp.Body)
		require.NoError(t, httpResp.Body.Close())
		require.Equal(t, wantStatus, httpResp.StatusCode, "GET %s auth=%q", path, authHeader)
	}

	checkAdminStatus("/healthz", "", http.StatusOK)
	checkAdminStatus("/readyz", "", http.StatusOK)
	checkAdminStatus("/metrics", "", http.StatusUnauthorized)
	checkAdminStatus("/metrics", "Bearer wrong", http.StatusUnauthorized)
	checkAdminStatus("/metrics", "Bearer bowld-metrics-secret-9090", http.StatusOK)
	checkAdminStatus("/debug/pprof/cmdline", "Bearer bowld-metrics-secret-9090", http.StatusNotFound)
}

func TestC2Step13_BowldRunWithConfig_GivenMTLSFiles_ThenServesTLSWithVerifiedClientCert(t *testing.T) {
	pki := writeBowldTestPKIFiles(t)
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	pubAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TLSCertFileVal:     pki.serverCert,
		TLSKeyFileVal:      pki.serverKey,
		TLSClientCAFileVal: pki.caFile,
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfig(ctx, cfg)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(5 * time.Second):
			t.Fatal("bowld did not stop cleanly")
		}
	})

	waitAdminReadyz(t, adminAddr)

	noCertClient := storagev1connect.NewStorageServiceClient(&http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS13,
				RootCAs:    pki.caPool,
			},
		},
	}, "https://"+pubAddr)
	_, noCertErr := noCertClient.ListDisks(context.Background(), connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 5}))
	require.Error(t, noCertErr)

	var h2Protocols http.Protocols
	h2Protocols.SetHTTP2(true)
	validClient := storagev1connect.NewStorageServiceClient(&http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			Protocols: &h2Protocols,
			TLSClientConfig: &tls.Config{
				MinVersion:   tls.VersionTLS13,
				RootCAs:      pki.caPool,
				Certificates: []tls.Certificate{pki.clientCert},
			},
		},
	}, "https://"+pubAddr)
	resp, okErr := validClient.ListDisks(context.Background(), connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 5}))
	require.NoError(t, okErr)
	require.Empty(t, resp.Msg.GetDisks())
}
