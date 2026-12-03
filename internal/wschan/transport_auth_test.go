package wschan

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
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/vfs"
)

func newTestSelfSignedTLS(t *testing.T) (serverTLS, clientTLS *tls.Config) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	pool := x509.NewCertPool()
	pool.AddCert(cert)

	serverTLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{der},
			PrivateKey:  priv,
		}},
	}
	clientTLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		ServerName: "127.0.0.1",
	}
	return serverTLS, clientTLS
}

func TestStep31_ParseAddrAndWritebackPolicy(t *testing.T) {
	ep, err := ParseAddr("unix:///tmp/ch.sock_1024")
	require.NoError(t, err)
	require.Equal(t, TransportUnix, ep.Kind)
	require.Equal(t, "/tmp/ch.sock_1024", ep.Path)

	ep, err = ParseAddr("vsock://any:5000")
	require.NoError(t, err)
	require.Equal(t, TransportVsock, ep.Kind)
	require.Equal(t, uint32(5000), ep.Port)

	ep, err = ParseAddr("tcp://127.0.0.1:9100")
	require.NoError(t, err)
	require.Equal(t, TransportTCP, ep.Kind)
	require.Equal(t, "127.0.0.1", ep.Host)
	require.Equal(t, uint32(9100), ep.Port)

	ep, err = ParseAddr("tls://0.0.0.0:9443")
	require.NoError(t, err)
	require.Equal(t, TransportTLS, ep.Kind)
	require.Equal(t, "0.0.0.0", ep.Host)
	require.Equal(t, uint32(9443), ep.Port)

	_, err = ParseAddr("unix://relative/path.sock")
	require.ErrorIs(t, err, ErrInvalidAddr)
	_, err = ParseAddr("http://127.0.0.1:8080")
	require.ErrorIs(t, err, ErrInvalidAddr)

	require.False(t, DefaultDisableWriteback(TransportUnix))
	require.False(t, DefaultDisableWriteback(TransportVsock))
	require.True(t, DefaultDisableWriteback(TransportTCP))
	require.True(t, DefaultDisableWriteback(TransportTLS))

	base := vfs.FSConfig{DiskID: uuid.New(), Branch: "main"}
	require.False(t, ResolveFSConfig(base, TransportUnix, nil).DisableWriteback)
	require.False(t, ResolveFSConfig(base, TransportVsock, nil).DisableWriteback)
	require.True(t, ResolveFSConfig(base, TransportTCP, nil).DisableWriteback)
	require.True(t, ResolveFSConfig(base, TransportTLS, nil).DisableWriteback)

	overrideFalse := false
	overrideTrue := true
	require.False(t, ResolveFSConfig(base, TransportTLS, &overrideFalse).DisableWriteback)
	require.True(t, ResolveFSConfig(base, TransportUnix, &overrideTrue).DisableWriteback)
}

func TestStep31_Listen_NonLoopbackPlaintextTCPFailClosedAndTransports(t *testing.T) {
	_, _, err := Listen(ListenConfig{Addr: "tcp://0.0.0.0:0"})
	require.ErrorIs(t, err, ErrInsecureTCPDenied)

	_, _, err = Listen(ListenConfig{Addr: "tcp://[::]:0"})
	require.ErrorIs(t, err, ErrInsecureTCPDenied)

	ln, ep, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	require.Equal(t, TransportTCP, ep.Kind)
	require.NoError(t, ln.Close())

	ln, _, err = Listen(ListenConfig{Addr: "tcp://0.0.0.0:0", AllowInsecureTCP: true})
	require.NoError(t, err)
	require.NoError(t, ln.Close())

	_, _, err = Listen(ListenConfig{Addr: "tls://127.0.0.1:0"})
	require.ErrorIs(t, err, ErrTLSRequired)

	srvTLS, _ := newTestSelfSignedTLS(t)
	ln, ep, err = Listen(ListenConfig{Addr: "tls://127.0.0.1:0", TLSConfig: srvTLS})
	require.NoError(t, err)
	require.Equal(t, TransportTLS, ep.Kind)
	require.NoError(t, ln.Close())

	sockDir, err := os.MkdirTemp("/tmp", "bowl-wschan-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "vm.sock_1024")

	ln, ep, err = Listen(ListenConfig{Addr: "unix://" + sockPath})
	require.NoError(t, err)
	require.Equal(t, TransportUnix, ep.Kind)
	fi, err := os.Lstat(sockPath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
	require.NoError(t, ln.Close())

	if runtime.GOOS != "linux" {
		_, _, vsockErr := Listen(ListenConfig{Addr: "vsock://any:5000"})
		require.ErrorIs(t, vsockErr, ErrVsockUnsupported)
	}
}

func TestStep31_ScopedTokensAndGrantAuthorization(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	secret := []byte("super-secret-host-signing-key-32b")
	diskID := uuid.New()
	otherDiskID := uuid.New()

	grant := Grant{
		DiskID:     diskID,
		Branch:     "feature-a",
		ReadOnly:   false,
		AllowForce: false,
		ExpiresAt:  now.Add(10 * time.Minute),
	}

	tok, err := IssueToken(secret, grant)
	require.NoError(t, err)
	require.NotEmpty(t, tok)

	verified, err := VerifyToken(secret, tok, now)
	require.NoError(t, err)
	require.Equal(t, diskID, verified.DiskID)
	require.Equal(t, "feature-a", verified.Branch)
	require.False(t, verified.ReadOnly)
	require.False(t, verified.AllowForce)

	_, err = VerifyToken([]byte("wrong-secret"), tok, now)
	require.ErrorIs(t, err, ErrAuthFailed)

	parts := strings.Split(tok, ".")
	require.Len(t, parts, 2)
	tampered := parts[0] + "A." + parts[1]
	_, err = VerifyToken(secret, tampered, now)
	require.ErrorIs(t, err, ErrAuthFailed)

	_, err = VerifyToken(secret, tok, now.Add(11*time.Minute))
	require.ErrorIs(t, err, ErrAuthExpired)

	hmacAuth := NewHMACAuthenticator(secret, func() time.Time { return now })
	gotGrant, err := hmacAuth.Authenticate(context.Background(), tok)
	require.NoError(t, err)
	require.Equal(t, diskID, gotGrant.DiskID)

	opaqueStore := NewOpaqueTokenStore(func() time.Time { return now })
	opaqueTok, err := opaqueStore.Issue(grant)
	require.NoError(t, err)
	gotOpaque, err := opaqueStore.Authenticate(context.Background(), opaqueTok)
	require.NoError(t, err)
	require.Equal(t, diskID, gotOpaque.DiskID)
	opaqueStore.Revoke(opaqueTok)
	_, err = opaqueStore.Authenticate(context.Background(), opaqueTok)
	require.ErrorIs(t, err, ErrAuthFailed)

	eff, err := AuthorizeMount(grant, MountRequest{DiskID: diskID, Branch: "feature-a", ReadOnly: false, Force: false}, now)
	require.NoError(t, err)
	require.Equal(t, diskID, eff.DiskID)
	require.Equal(t, "feature-a", eff.Branch)
	require.False(t, eff.ReadOnly)
	require.False(t, eff.Force)

	effRO, err := AuthorizeMount(grant, MountRequest{ReadOnly: true}, now)
	require.NoError(t, err)
	require.Equal(t, diskID, effRO.DiskID)
	require.Equal(t, "feature-a", effRO.Branch)
	require.True(t, effRO.ReadOnly)

	_, err = AuthorizeMount(grant, MountRequest{DiskID: otherDiskID, Branch: "feature-a"}, now)
	require.ErrorIs(t, err, ErrAuthDenied)

	_, err = AuthorizeMount(grant, MountRequest{DiskID: diskID, Branch: "main"}, now)
	require.ErrorIs(t, err, ErrAuthDenied)

	_, err = AuthorizeMount(grant, MountRequest{DiskID: diskID, Branch: "feature-a", Force: true}, now)
	require.ErrorIs(t, err, ErrForceDenied)

	roGrant := grant
	roGrant.ReadOnly = true
	_, err = AuthorizeMount(roGrant, MountRequest{DiskID: diskID, Branch: "feature-a", ReadOnly: false}, now)
	require.ErrorIs(t, err, ErrAuthDenied)

	forceGrant := grant
	forceGrant.AllowForce = true
	effForce, err := AuthorizeMount(forceGrant, MountRequest{DiskID: diskID, Branch: "feature-a", Force: true}, now)
	require.NoError(t, err)
	require.True(t, effForce.Force)
}
