package storage

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
)

type stubStreamingHandlerConn struct {
	connect.StreamingHandlerConn
	headers http.Header
}

func (s stubStreamingHandlerConn) RequestHeader() http.Header {
	return s.headers
}

type testPKI struct {
	caPool     *x509.CertPool
	serverCert tls.Certificate
	clientCert tls.Certificate
}

func generateTestPKI(t *testing.T) testPKI {
	t.Helper()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "bowl-test-ca"},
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

	cliKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cliTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "bowl-test-client"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	cliDER, err := x509.CreateCertificate(rand.Reader, cliTmpl, caCert, &cliKey.PublicKey, caKey)
	require.NoError(t, err)

	return testPKI{
		caPool: caPool,
		serverCert: tls.Certificate{
			Certificate: [][]byte{srvDER, caDER},
			PrivateKey:  srvKey,
		},
		clientCert: tls.Certificate{
			Certificate: [][]byte{cliDER, caDER},
			PrivateKey:  cliKey,
		},
	}
}

func TestC2Step13_AdminServer_GivenDefaultConfig_ThenDisablesPprofWith404AndKeepsHealthUnauthenticated(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	reg := prometheus.NewRegistry()
	srv, err := New(Params{
		Config: config.ServerConfig{
			ServerHost:         "127.0.0.1",
			ServerPort:         0,
			InternalServerHost: "127.0.0.1",
			InternalServerPort: 19091,
		},
		Node:     node,
		Gatherer: reg,
	})
	require.NoError(t, err)

	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, http.NoBody)
		srv.AdminHandler().ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, "GET %s must return 200", path)
	}

	for _, path := range []string{"/debug/pprof/", "/debug/pprof/cmdline", "/debug/pprof/heap"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, http.NoBody)
		srv.AdminHandler().ServeHTTP(rec, req)
		require.Equal(t, http.StatusNotFound, rec.Code, "GET %s must return 404 by default", path)
	}
}

func TestC2Step13_ControlPlaneAuth_GivenBearerToken_ThenRejectsInvalidAndAcceptsValid(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	const secretToken = "top-secret-control-plane-token-9000"
	srv, err := New(Params{
		Config: config.ServerConfig{},
		Auth:   config.AuthConfig{TokenVal: secretToken},
		Node:   node,
	})
	require.NoError(t, err)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	client := storagev1connect.NewStorageServiceClient(ts.Client(), ts.URL)

	rejectedHeaders := []struct {
		name   string
		values []string
	}{
		{name: "missing_header", values: nil},
		{name: "wrong_token", values: []string{"Bearer wrong-token-value"}},
		{name: "basic_scheme", values: []string{"Basic dXNlcjpwYXNz"}},
		{name: "empty_bearer_token", values: []string{"Bearer "}},
		{name: "extra_whitespace", values: []string{"Bearer  " + secretToken}},
		{name: "duplicate_headers", values: []string{"Bearer " + secretToken, "Bearer other"}},
	}

	for _, tc := range rejectedHeaders {
		t.Run("unary_"+tc.name, func(t *testing.T) {
			req := connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 10})
			for _, v := range tc.values {
				req.Header().Add("Authorization", v)
			}
			_, rpcErr := client.ListDisks(context.Background(), req)
			require.Error(t, rpcErr)
			require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(rpcErr))
			require.NotContains(t, rpcErr.Error(), secretToken)
		})
	}

	t.Run("unary_valid_bearer", func(t *testing.T) {
		req := connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 10})
		req.Header().Set("Authorization", "Bearer "+secretToken)
		resp, rpcErr := client.ListDisks(context.Background(), req)
		require.NoError(t, rpcErr)
		require.Empty(t, resp.Msg.GetDisks())
	})

	t.Run("unary_case_insensitive_scheme", func(t *testing.T) {
		req := connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 10})
		req.Header().Set("Authorization", "bearer "+secretToken)
		_, rpcErr := client.ListDisks(context.Background(), req)
		require.NoError(t, rpcErr)
	})

	t.Run("streaming_handler_enforces_bearer", func(t *testing.T) {
		ic := NewAuthInterceptor(config.AuthConfig{TokenVal: secretToken})
		called := false
		handler := ic.WrapStreamingHandler(func(_ context.Context, _ connect.StreamingHandlerConn) error {
			called = true
			return nil
		})

		errMissing := handler(context.Background(), stubStreamingHandlerConn{headers: http.Header{}})
		require.Error(t, errMissing)
		require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(errMissing))
		require.False(t, called)

		validHeaders := http.Header{}
		validHeaders.Set("Authorization", "Bearer "+secretToken)
		require.NoError(t, handler(context.Background(), stubStreamingHandlerConn{headers: validHeaders}))
		require.True(t, called)
	})
}

func TestC2Step13_ControlPlaneAuth_GivenMTLSRequired_ThenEnforcesVerifiedClientCert(t *testing.T) {
	pki := generateTestPKI(t)

	node, err := disk.OpenNode(disk.NodeOptions{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	mtlsAuth := config.AuthConfig{
		TLSCertFileVal:     "/unused/in-memory/server.crt",
		TLSKeyFileVal:      "/unused/in-memory/server.key",
		TLSClientCAFileVal: "/unused/in-memory/ca.crt",
	}
	srv, err := New(Params{
		Config: config.ServerConfig{},
		Auth:   mtlsAuth,
		Node:   node,
	})
	require.NoError(t, err)

	t.Run("plaintext_request_rejected_as_unauthenticated", func(t *testing.T) {
		plainTS := httptest.NewServer(srv.Handler())
		t.Cleanup(plainTS.Close)
		client := storagev1connect.NewStorageServiceClient(plainTS.Client(), plainTS.URL)
		_, rpcErr := client.ListDisks(context.Background(), connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 10}))
		require.Error(t, rpcErr)
		require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(rpcErr))
	})

	t.Run("tls_listener_requires_verified_client_cert", func(t *testing.T) {
		tlsTS := httptest.NewUnstartedServer(srv.Handler())
		tlsTS.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pki.serverCert},
			ClientCAs:    pki.caPool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		}
		tlsTS.StartTLS()
		t.Cleanup(tlsTS.Close)

		noCertHTTP := &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					MinVersion: tls.VersionTLS13,
					RootCAs:    pki.caPool,
				},
			},
		}
		noCertClient := storagev1connect.NewStorageServiceClient(noCertHTTP, tlsTS.URL)
		_, noCertErr := noCertClient.ListDisks(context.Background(), connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 10}))
		require.Error(t, noCertErr)

		validCertHTTP := &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					MinVersion:   tls.VersionTLS13,
					RootCAs:      pki.caPool,
					Certificates: []tls.Certificate{pki.clientCert},
				},
			},
		}
		validClient := storagev1connect.NewStorageServiceClient(validCertHTTP, tlsTS.URL)
		resp, okErr := validClient.ListDisks(context.Background(), connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 10}))
		require.NoError(t, okErr)
		require.Empty(t, resp.Msg.GetDisks())
	})

	t.Run("mtls_and_bearer_both_enforced_when_both_configured", func(t *testing.T) {
		bothAuth := mtlsAuth
		bothAuth.TokenVal = "mtls-plus-bearer-token"
		bothSrv, newErr := New(Params{
			Config: config.ServerConfig{},
			Auth:   bothAuth,
			Node:   node,
		})
		require.NoError(t, newErr)

		tlsTS := httptest.NewUnstartedServer(bothSrv.Handler())
		tlsTS.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pki.serverCert},
			ClientCAs:    pki.caPool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		}
		tlsTS.StartTLS()
		t.Cleanup(tlsTS.Close)

		validCertHTTP := &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					MinVersion:   tls.VersionTLS13,
					RootCAs:      pki.caPool,
					Certificates: []tls.Certificate{pki.clientCert},
				},
			},
		}
		client := storagev1connect.NewStorageServiceClient(validCertHTTP, tlsTS.URL)

		_, missingTokenErr := client.ListDisks(context.Background(), connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 10}))
		require.Error(t, missingTokenErr)
		require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(missingTokenErr))

		req := connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 10})
		req.Header().Set("Authorization", "Bearer mtls-plus-bearer-token")
		_, okErr := client.ListDisks(context.Background(), req)
		require.NoError(t, okErr)
	})
}

func TestC2Step13_AdminServer_GivenTieredAuthAndPprofGating_ThenEnforcesAccessControl(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})
	reg := prometheus.NewRegistry()

	t.Run("metrics_token_protects_metrics_while_health_stays_open_and_pprof_404", func(t *testing.T) {
		srv, newErr := New(Params{
			Config: config.ServerConfig{
				ServerHost:         "127.0.0.1",
				ServerPort:         0,
				InternalServerHost: "0.0.0.0",
				InternalServerPort: 19092,
			},
			Auth: config.AuthConfig{
				AdminMetricsTokenVal: "metrics-scrape-secret",
			},
			Node:     node,
			Gatherer: reg,
		})
		require.NoError(t, newErr)

		for _, path := range []string{"/healthz", "/readyz"} {
			rec := httptest.NewRecorder()
			srv.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, http.NoBody))
			require.Equal(t, http.StatusOK, rec.Code)
		}

		unauthMetrics := httptest.NewRecorder()
		srv.AdminHandler().ServeHTTP(unauthMetrics, httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody))
		require.Equal(t, http.StatusUnauthorized, unauthMetrics.Code)
		require.Contains(t, unauthMetrics.Header().Get("WWW-Authenticate"), "Bearer")

		wrongMetricsReq := httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody)
		wrongMetricsReq.Header.Set("Authorization", "Bearer wrong-metrics-token")
		wrongMetrics := httptest.NewRecorder()
		srv.AdminHandler().ServeHTTP(wrongMetrics, wrongMetricsReq)
		require.Equal(t, http.StatusUnauthorized, wrongMetrics.Code)

		okMetricsReq := httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody)
		okMetricsReq.Header.Set("Authorization", "Bearer metrics-scrape-secret")
		okMetrics := httptest.NewRecorder()
		srv.AdminHandler().ServeHTTP(okMetrics, okMetricsReq)
		require.Equal(t, http.StatusOK, okMetrics.Code)

		pprofReq := httptest.NewRequest(http.MethodGet, "/debug/pprof/cmdline", http.NoBody)
		pprofReq.Header.Set("Authorization", "Bearer metrics-scrape-secret")
		pprofRec := httptest.NewRecorder()
		srv.AdminHandler().ServeHTTP(pprofRec, pprofReq)
		require.Equal(t, http.StatusNotFound, pprofRec.Code)
	})

	t.Run("pprof_enabled_on_non_loopback_without_token_fails_closed", func(t *testing.T) {
		_, newErr := New(Params{
			Config: config.ServerConfig{
				ServerHost:         "127.0.0.1",
				ServerPort:         0,
				InternalServerHost: "0.0.0.0",
				InternalServerPort: 19093,
			},
			Auth: config.AuthConfig{
				AdminEnablePprofVal: true,
			},
			Node:     node,
			Gatherer: reg,
		})
		require.Error(t, newErr)
		require.Contains(t, newErr.Error(), "ADMIN_ENABLE_PPROF")
	})

	t.Run("pprof_enabled_on_non_loopback_with_token_requires_bearer", func(t *testing.T) {
		srv, newErr := New(Params{
			Config: config.ServerConfig{
				ServerHost:         "127.0.0.1",
				ServerPort:         0,
				InternalServerHost: "0.0.0.0",
				InternalServerPort: 19094,
			},
			Auth: config.AuthConfig{
				AdminEnablePprofVal:  true,
				AdminMetricsTokenVal: "pprof-admin-secret",
			},
			Node:     node,
			Gatherer: reg,
		})
		require.NoError(t, newErr)

		unauthRec := httptest.NewRecorder()
		srv.AdminHandler().ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, "/debug/pprof/cmdline", http.NoBody))
		require.Equal(t, http.StatusUnauthorized, unauthRec.Code)

		authReq := httptest.NewRequest(http.MethodGet, "/debug/pprof/cmdline", http.NoBody)
		authReq.Header.Set("Authorization", "Bearer pprof-admin-secret")
		authRec := httptest.NewRecorder()
		srv.AdminHandler().ServeHTTP(authRec, authReq)
		require.Equal(t, http.StatusOK, authRec.Code)
	})

	t.Run("pprof_enabled_on_loopback_without_token_serves_200", func(t *testing.T) {
		srv, newErr := New(Params{
			Config: config.ServerConfig{
				ServerHost:         "127.0.0.1",
				ServerPort:         0,
				InternalServerHost: "127.0.0.1",
				InternalServerPort: 19095,
			},
			Auth: config.AuthConfig{
				AdminEnablePprofVal: true,
			},
			Node:     node,
			Gatherer: reg,
		})
		require.NoError(t, newErr)

		rec := httptest.NewRecorder()
		srv.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/cmdline", http.NoBody))
		require.Equal(t, http.StatusOK, rec.Code)
	})
}

func TestC2Step13_StorageNew_GivenBoundPortWithoutAuthOrNonLoopbackDev_ThenFailsClosed(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	_, err = New(Params{
		Config: config.ServerConfig{
			ServerHost:         "0.0.0.0",
			ServerPort:         19000,
			InternalServerHost: "127.0.0.1",
			InternalServerPort: 19096,
		},
		Node: node,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "control-plane auth required")

	_, err = New(Params{
		Config: config.ServerConfig{
			ServerHost:         "0.0.0.0",
			ServerPort:         19000,
			InternalServerHost: "127.0.0.1",
			InternalServerPort: 19096,
		},
		Auth: config.AuthConfig{AllowInsecureLoopbackDevVal: true},
		Node: node,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "loopback")

	srv, err := New(Params{
		Config: config.ServerConfig{
			ServerHost:         "127.0.0.1",
			ServerPort:         19000,
			InternalServerHost: "127.0.0.1",
			InternalServerPort: 19096,
		},
		Auth: config.AuthConfig{AllowInsecureLoopbackDevVal: true},
		Node: node,
	})
	require.NoError(t, err)
	require.NotNil(t, srv)
}
