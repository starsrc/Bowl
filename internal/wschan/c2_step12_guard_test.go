package wschan

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

func buildSignedV1Token(secret []byte, diskID uuid.UUID, branch string, expiresAt time.Time) string {
	branchBytes := []byte(branch)
	buf := make([]byte, 1+16+1+8+8+2+len(branchBytes))
	buf[0] = 1
	copy(buf[1:17], diskID[:])
	buf[17] = 0
	binary.BigEndian.PutUint64(buf[18:26], uint64(expiresAt.UTC().UnixNano()))
	copy(buf[26:34], []byte{1, 2, 3, 4, 5, 6, 7, 8})
	binary.BigEndian.PutUint16(buf[34:36], uint16(len(branchBytes)))
	copy(buf[36:], branchBytes)
	sig := signPayload(secret, buf)
	return base64.RawURLEncoding.EncodeToString(buf) + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestC2Step12_GrantV2_SignedFieldsMandatoryBoundedTTLV1RejectionAndReplayCache(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	secret := []byte("c2-step12-hmac-secret-32-bytes!!")
	diskID := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	sandboxUID := uuid.MustParse("22222222-2222-4222-8222-222222222222")

	_, err := IssueToken(secret, Grant{
		DiskID: diskID,
		Branch: "main",
	})
	require.ErrorIs(t, err, ErrAuthFailed, "zero ExpiresAt must be rejected")

	v1Tok := buildSignedV1Token(secret, diskID, "main", now.Add(10*time.Minute))
	_, err = VerifyToken(secret, v1Tok, now)
	require.ErrorIs(t, err, ErrAuthFailed, "v1 tokens must be rejected even with valid HMAC")

	fullGrant := Grant{
		DiskID:             diskID,
		Branch:             "feature-sec",
		ReadOnly:           false,
		AllowForce:         true,
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        42,
		PeerUID:            new(uint32(0)),
		PeerPID:            new(int32(1234)),
		PeerCID:            new(uint32(7)),
		ExpiresAt:          now.Add(30 * time.Minute),
	}
	tok1, err := IssueToken(secret, fullGrant)
	require.NoError(t, err)
	tok2, err := IssueToken(secret, fullGrant)
	require.NoError(t, err)
	require.NotEqual(t, tok1, tok2)

	v1, err := VerifyToken(secret, tok1, now)
	require.NoError(t, err)
	v2, err := VerifyToken(secret, tok2, now)
	require.NoError(t, err)
	require.Equal(t, diskID, v1.DiskID)
	require.Equal(t, "feature-sec", v1.Branch)
	require.True(t, v1.AllowForce)
	require.Equal(t, sandboxUID, v1.SandboxInstanceUID)
	require.Equal(t, uint64(42), v1.WriterEpoch)
	require.NotNil(t, v1.PeerUID)
	require.Equal(t, uint32(0), *v1.PeerUID)
	require.NotNil(t, v1.PeerPID)
	require.Equal(t, int32(1234), *v1.PeerPID)
	require.NotNil(t, v1.PeerCID)
	require.Equal(t, uint32(7), *v1.PeerCID)
	require.False(t, isZeroNonce(v1.Nonce))
	require.NotEqual(t, v1.Nonce, v2.Nonce)

	tooLongTok, err := IssueToken(secret, Grant{
		DiskID:    diskID,
		Branch:    "main",
		ExpiresAt: now.Add(DefaultMaxTokenTTL + time.Second),
	})
	require.NoError(t, err)
	_, err = VerifyToken(secret, tooLongTok, now)
	require.ErrorIs(t, err, ErrAuthFailed, "TTL exceeding DefaultMaxTokenTTL must be rejected")

	_, err = VerifyTokenWithMaxTTL(secret, tok1, now, 10*time.Minute)
	require.ErrorIs(t, err, ErrAuthFailed, "TTL exceeding configured MaxTTL must be rejected")

	_, err = VerifyToken(secret, tok1, now.Add(31*time.Minute))
	require.ErrorIs(t, err, ErrAuthExpired)

	require.ErrorIs(t, decodeErrorPayload(encodeErrorPayload(ErrTokenReplayed)), ErrTokenReplayed)
	require.ErrorIs(t, decodeErrorPayload(encodeErrorPayload(ErrPeerMismatch)), ErrPeerMismatch)

	auth := NewHMACAuthenticatorWithOptions(secret, HMACAuthenticatorOptions{
		Now:            func() time.Time { return now },
		MaxTTL:         time.Hour,
		ReplayCapacity: 16,
	})
	_, err = auth.Authenticate(context.Background(), tok1)
	require.NoError(t, err)
	_, err = auth.Authenticate(context.Background(), tok1)
	require.ErrorIs(t, err, ErrTokenReplayed)

	const contenders = 16
	var (
		wg        sync.WaitGroup
		succeeded atomic.Int32
		replayed  atomic.Int32
	)
	start := make(chan struct{})
	for range contenders {
		wg.Go(func() {
			<-start
			_, aErr := auth.Authenticate(context.Background(), tok2)
			switch {
			case aErr == nil:
				succeeded.Add(1)
			case errors.Is(aErr, ErrTokenReplayed):
				replayed.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()
	require.Equal(t, int32(1), succeeded.Load(), "exactly one concurrent caller may consume a single-use token")
	require.Equal(t, int32(contenders-1), replayed.Load())
}

func TestC2Step12_ReplayCache_CapacityCapFailClosedAndTTLEviction(t *testing.T) {
	cur := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	secret := []byte("c2-step12-replay-cap-secret-32b!")
	diskID := uuid.MustParse("33333333-3333-4333-8333-333333333333")

	auth := NewHMACAuthenticatorWithOptions(secret, HMACAuthenticatorOptions{
		Now:            func() time.Time { return cur },
		MaxTTL:         time.Hour,
		ReplayCapacity: 2,
	})

	tokA, err := IssueToken(secret, Grant{DiskID: diskID, Branch: "main", ExpiresAt: cur.Add(5 * time.Minute)})
	require.NoError(t, err)
	tokB, err := IssueToken(secret, Grant{DiskID: diskID, Branch: "main", ExpiresAt: cur.Add(5 * time.Minute)})
	require.NoError(t, err)
	tokC, err := IssueToken(secret, Grant{DiskID: diskID, Branch: "main", ExpiresAt: cur.Add(20 * time.Minute)})
	require.NoError(t, err)

	_, err = auth.Authenticate(context.Background(), tokA)
	require.NoError(t, err)
	_, err = auth.Authenticate(context.Background(), tokB)
	require.NoError(t, err)

	_, err = auth.Authenticate(context.Background(), tokC)
	require.ErrorIs(t, err, ErrAuthFailed, "full replay cache with unexpired entries must fail closed")

	cur = cur.Add(6 * time.Minute)
	_, err = auth.Authenticate(context.Background(), tokC)
	require.NoError(t, err, "expired replay cache entries must be evicted to admit new tokens")
	_, err = auth.Authenticate(context.Background(), tokC)
	require.ErrorIs(t, err, ErrTokenReplayed)
}

func TestC2Step12_Server_IdlePreAuthTimesOutAndWrongPeerUIDRejected(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	secret := []byte("c2-step12-server-peer-secret-32b")

	sockDir, err := os.MkdirTemp("/tmp", "bowl-ws-s12-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	unixAddr := "unix://" + filepath.Join(sockDir, "s12.sock")

	ln, _, err := Listen(ListenConfig{Addr: unixAddr})
	require.NoError(t, err)

	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
		ReadTimeout:    150 * time.Millisecond,
	})

	rawConn, _, err := DialConn(context.Background(), unixAddr, DialConfig{})
	require.NoError(t, err)
	defer func() { _ = rawConn.Close() }()

	require.NoError(t, rawConn.SetReadDeadline(time.Now().Add(600*time.Millisecond)))
	var b [1]byte
	_, readErr := rawConn.Read(b[:])
	require.Error(t, readErr, "idle unauthenticated connection must be closed after auth timeout")
	require.False(t, os.IsTimeout(readErr), "expected server to close idle unauthenticated conn before client deadline, got %v", readErr)

	wrongUID := uint32(os.Getuid()) + 1
	badPeerTok, err := IssueToken(secret, Grant{
		DiskID:    diskID,
		Branch:    "main",
		PeerUID:   &wrongUID,
		ExpiresAt: time.Now().Add(5 * time.Minute),
	})
	require.NoError(t, err)

	cli, _, err := Dial(context.Background(), unixAddr, ClientOptions{})
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	_, mountErr := cli.Mount(context.Background(), MountRequest{
		DiskID: diskID,
		Branch: "main",
		Token:  badPeerTok,
	})
	require.ErrorIs(t, mountErr, ErrPeerMismatch, "wrong PeerUID on unix socket must fail closed")
}

type fakeVsockPeerConn struct {
	net.Conn
	peer PeerIdentity
}

func (c *fakeVsockPeerConn) PeerIdentity() (PeerIdentity, error) {
	return c.peer, nil
}

func TestC2Step12_Server_NilAuthenticatorFailsClosedOnOpMount(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)

	ln, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr := "tcp://" + ln.Addr().String()

	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
	})

	cli, _, err := Dial(context.Background(), addr, ClientOptions{})
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	_, err = cli.Mount(context.Background(), MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  "any-token",
	})
	require.ErrorIs(t, err, ErrAuthFailed)

	mounts, err := node.ListMounts(context.Background(), diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}

func TestC2Step12_PeerIdentity_UnixUIDPIDAndListenerPolicyEnforcement(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	secret := []byte("c2-step12-unix-peer-cred-secret!")
	curUID := uint32(os.Getuid())
	curPID := int32(os.Getpid())

	sockDir, err := os.MkdirTemp("/tmp", "bowl-ws-peer-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	unixAddr := "unix://" + filepath.Join(sockDir, "peer.sock")

	ln, _, err := Listen(ListenConfig{
		Addr:       unixAddr,
		PeerPolicy: &PeerPolicy{ExpectedUID: &curUID},
	})
	require.NoError(t, err)

	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})

	ctx := context.Background()

	goodTok, err := IssueToken(secret, Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		PeerUID:   &curUID,
		PeerPID:   &curPID,
		ExpiresAt: time.Now().Add(5 * time.Minute),
	})
	require.NoError(t, err)
	cliGood, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	_, err = cliGood.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName, Token: goodTok})
	require.NoError(t, err)
	require.NoError(t, cliGood.Unmount(ctx))
	require.NoError(t, cliGood.Close())

	wrongPID := curPID + 1
	badPIDTok, err := IssueToken(secret, Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		PeerUID:   &curUID,
		PeerPID:   &wrongPID,
		ExpiresAt: time.Now().Add(5 * time.Minute),
	})
	require.NoError(t, err)
	cliBadPID, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	_, err = cliBadPID.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName, Token: badPIDTok})
	require.ErrorIs(t, err, ErrPeerMismatch)
	require.NoError(t, cliBadPID.Close())

	tcpLn, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	tcpAddr := "tcp://" + tcpLn.Addr().String()
	startTestServer(t, tcpLn, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})
	uidBoundTok, err := IssueToken(secret, Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		PeerUID:   &curUID,
		ExpiresAt: time.Now().Add(5 * time.Minute),
	})
	require.NoError(t, err)
	cliTCP, _, err := Dial(ctx, tcpAddr, ClientOptions{})
	require.NoError(t, err)
	_, err = cliTCP.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName, Token: uidBoundTok})
	require.ErrorIs(t, err, ErrPeerMismatch, "UID-bound grant over TCP must fail closed")
	require.NoError(t, cliTCP.Close())

	wrongUID := curUID + 1
	denyAddr := "unix://" + filepath.Join(sockDir, "deny-peer.sock")
	denyLn, _, err := Listen(ListenConfig{
		Addr:       denyAddr,
		PeerPolicy: &PeerPolicy{ExpectedUID: &wrongUID},
	})
	require.NoError(t, err)
	startTestServer(t, denyLn, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})
	rawConn, _, err := DialConn(ctx, denyAddr, DialConfig{})
	require.NoError(t, err)
	defer func() { _ = rawConn.Close() }()
	require.NoError(t, rawConn.SetReadDeadline(time.Now().Add(time.Second)))
	var one [1]byte
	_, readErr := rawConn.Read(one[:])
	require.Error(t, readErr, "listener peer policy must close mismatched UID connection immediately")
	require.False(t, os.IsTimeout(readErr))
}

func TestC2Step12_PeerIdentity_VsockCIDEnforcement(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	secret := []byte("c2-step12-vsock-cid-secret-32by!")
	ctx := context.Background()

	srv := NewServer(ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	servePair := func(peer PeerIdentity) (*Client, chan error) {
		cConn, sConn := net.Pipe()
		wrapped := &fakeVsockPeerConn{Conn: sConn, peer: peer}
		done := make(chan error, 1)
		go func() {
			done <- srv.ServeConn(context.Background(), wrapped)
		}()
		cli := NewClient(cConn, ClientOptions{})
		return cli, done
	}

	okTok, err := IssueToken(secret, Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		PeerCID:   new(uint32(42)),
		ExpiresAt: time.Now().Add(5 * time.Minute),
	})
	require.NoError(t, err)
	cliOK, doneOK := servePair(PeerIdentity{HasCID: true, CID: 42})
	_, err = cliOK.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName, Token: okTok})
	require.NoError(t, err)
	require.NoError(t, cliOK.Unmount(ctx))
	require.NoError(t, cliOK.Close())
	require.NoError(t, <-doneOK)

	badCIDTok, err := IssueToken(secret, Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		PeerCID:   new(uint32(42)),
		ExpiresAt: time.Now().Add(5 * time.Minute),
	})
	require.NoError(t, err)
	cliBad, doneBad := servePair(PeerIdentity{HasCID: true, CID: 99})
	_, err = cliBad.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName, Token: badCIDTok})
	require.ErrorIs(t, err, ErrPeerMismatch)
	require.NoError(t, cliBad.Close())
	require.NoError(t, <-doneBad)

	noCIDTok, err := IssueToken(secret, Grant{
		DiskID:    diskID,
		Branch:    disk.DefaultBranchName,
		PeerCID:   new(uint32(42)),
		ExpiresAt: time.Now().Add(5 * time.Minute),
	})
	require.NoError(t, err)
	cliNoCID, doneNoCID := servePair(PeerIdentity{})
	_, err = cliNoCID.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName, Token: noCIDTok})
	require.ErrorIs(t, err, ErrPeerMismatch)
	require.NoError(t, cliNoCID.Close())
	require.NoError(t, <-doneNoCID)

	strictSrv := NewServer(ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
		PeerPolicy:     &PeerPolicy{ExpectedCID: new(uint32(42))},
	})
	cConn, sConn := net.Pipe()
	defer func() { _ = cConn.Close() }()
	err = strictSrv.ServeConn(ctx, &fakeVsockPeerConn{Conn: sConn, peer: PeerIdentity{HasCID: true, CID: 99}})
	require.ErrorIs(t, err, ErrPeerMismatch)
}

func TestC2Step12_Server_PreAuthControlFloodBoundedAndClosed(t *testing.T) {
	node, _ := newTestNodeAndDisk(t)
	secret := []byte("c2-step12-preauth-flood-secret32")

	ln, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr := "tcp://" + ln.Addr().String()

	srv := startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
		AuthTimeout:    2 * time.Second,
	})

	cli, _, err := Dial(context.Background(), addr, ClientOptions{})
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	var hitClosed bool
	for range defaultMaxPreAuthFrames + 4 {
		_, hErr := cli.Hello(context.Background())
		if hErr != nil {
			hitClosed = true
			break
		}
	}
	require.True(t, hitClosed, "unauthenticated control flood must terminate session after pre-auth frame bound")
	require.Eventually(t, func() bool {
		return srv.ActiveSessions() == 0
	}, 2*time.Second, 15*time.Millisecond)
}
