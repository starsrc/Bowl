package httpauth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
)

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
		Subject:               pkix.Name{CommonName: "httpauth-test-ca"},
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
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	require.NoError(t, err)

	cliKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cliTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "httpauth-test-client"},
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

func TestC5Step34_HTTPAuth_GivenBearerToken_WhenRequestingHTTPHandler_ThenRejectsInvalidWith401AndAcceptsValid(t *testing.T) {
	t.Parallel()
	const token = "shared-bearer-secret-9000"

	called := false
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	})

	h := WrapHTTP(config.AuthConfig{TokenVal: token}, next)

	for _, tc := range []struct {
		name   string
		header []string
	}{
		{name: "missing", header: nil},
		{name: "wrong_token", header: []string{"Bearer nope"}},
		{name: "basic_scheme", header: []string{"Basic Zm9vOmJhcg=="}},
		{name: "extra_space", header: []string{"Bearer  " + token}},
		{name: "duplicate", header: []string{"Bearer " + token, "Bearer other"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called = false
			req := httptest.NewRequest(http.MethodGet, "/volumecontent/disks/x", http.NoBody)
			for _, v := range tc.header {
				req.Header.Add("Authorization", v)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			require.Equal(t, http.StatusUnauthorized, rec.Code)
			require.False(t, called)
			require.NotContains(t, rec.Body.String(), token)
			require.Contains(t, rec.Header().Get("WWW-Authenticate"), "Bearer")
		})
	}

	called = false
	okReq := httptest.NewRequest(http.MethodGet, "/volumecontent/disks/x", http.NoBody)
	okReq.Header.Set("Authorization", "bearer "+token)
	okRec := httptest.NewRecorder()
	h.ServeHTTP(okRec, okReq)
	require.Equal(t, http.StatusOK, okRec.Code)
	require.True(t, called)
}

func TestC5Step34_HTTPAuth_GivenMTLSAndBearer_WhenRequestingHTTPHandler_ThenEnforcesBothFailClosed(t *testing.T) {
	t.Parallel()
	pki := generateTestPKI(t)
	const token = "mtls-http-token-9000"

	authCfg := config.AuthConfig{
		TokenVal:           token,
		TLSCertFileVal:     "/unused/server.crt",
		TLSKeyFileVal:      "/unused/server.key",
		TLSClientCAFileVal: "/unused/ca.crt",
	}

	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	handler := WrapMTLSContext(WrapHTTP(authCfg, next))

	plainReq := httptest.NewRequest(http.MethodGet, "/volumecontent/disks/x", http.NoBody)
	plainReq.Header.Set("Authorization", "Bearer "+token)
	plainRec := httptest.NewRecorder()
	handler.ServeHTTP(plainRec, plainReq)
	require.Equal(t, http.StatusUnauthorized, plainRec.Code)

	ts := httptest.NewUnstartedServer(handler)
	ts.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pki.serverCert},
		ClientCAs:    pki.caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	ts.StartTLS()
	t.Cleanup(ts.Close)

	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion:   tls.VersionTLS13,
				RootCAs:      pki.caPool,
				Certificates: []tls.Certificate{pki.clientCert},
			},
		},
	}

	reqNoToken, err := http.NewRequestWithContext(context.Background(), http.MethodGet, ts.URL+"/volumecontent/disks/x", http.NoBody)
	require.NoError(t, err)
	respNoToken, err := client.Do(reqNoToken)
	require.NoError(t, err)
	require.NoError(t, respNoToken.Body.Close())
	require.Equal(t, http.StatusUnauthorized, respNoToken.StatusCode)

	reqBoth, err := http.NewRequestWithContext(context.Background(), http.MethodGet, ts.URL+"/volumecontent/disks/x", http.NoBody)
	require.NoError(t, err)
	reqBoth.Header.Set("Authorization", "Bearer "+token)
	respBoth, err := client.Do(reqBoth)
	require.NoError(t, err)
	require.NoError(t, respBoth.Body.Close())
	require.Equal(t, http.StatusOK, respBoth.StatusCode)
}

func TestC5Step34_HTTPAuth_GivenConnectInterceptor_WhenUnauthenticated_ThenReturnsCodeUnauthenticated(t *testing.T) {
	t.Parallel()
	ic := NewConnectInterceptor(config.AuthConfig{TokenVal: "connect-secret"})
	wrapped := ic.WrapUnary(func(_ context.Context, _ connect.AnyRequest) (connect.AnyResponse, error) {
		return nil, nil
	})
	_, err := wrapped(context.Background(), connect.NewRequest(&struct{}{}))
	require.Error(t, err)
	require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(err))
}
