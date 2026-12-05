package wschan

import (
	"context"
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
	"github.com/starsrc/bowl/internal/fsmodel"
	"github.com/starsrc/bowl/internal/vfs"
)

type blockingWriteBackend struct {
	vfs.Backend
	writeStarted chan struct{}
	releaseWrite chan struct{}
	writeCount   atomic.Int32
	once         sync.Once
}

func (b *blockingWriteBackend) WriteWithOptions(ctx context.Context, ino uint64, offset int64, data []byte, opts fsmodel.WriteOptions) (int, fsmodel.Inode, error) {
	b.writeCount.Add(1)
	b.once.Do(func() {
		close(b.writeStarted)
	})
	select {
	case <-b.releaseWrite:
	case <-ctx.Done():
		return 0, fsmodel.Inode{}, ctx.Err()
	}
	return b.Backend.WriteWithOptions(ctx, ino, offset, data, opts)
}

func TestC3Step20_OpQuiesce_DrainsInFlightRecordsPinnedInosAndPreservesUnidirectionalProtocol(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	ctx := context.Background()
	secret := []byte("c3-step20-quiesce-secret-32bytes")

	writeStarted := make(chan struct{})
	releaseWrite := make(chan struct{})
	var decoratorMu sync.Mutex
	var wrapped *blockingWriteBackend

	ln, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr := "tcp://" + ln.Addr().String()

	srv := startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
		BackendDecorator: func(base vfs.Backend) vfs.Backend {
			b := &blockingWriteBackend{
				Backend:      base,
				writeStarted: writeStarted,
				releaseWrite: releaseWrite,
			}
			decoratorMu.Lock()
			wrapped = b
			decoratorMu.Unlock()
			return b
		},
	})

	tok, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: uuid.New(),
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	cli, _, err := Dial(ctx, addr, ClientOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })

	mntRes, err := cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: fsmodel.DefaultBranchName,
		Token:  tok,
	})
	require.NoError(t, err)

	created, err := cli.Create(ctx, fsmodel.RootIno, "inflight.txt", fsmodel.ModeRegular|0o644, 0, 0)
	require.NoError(t, err)

	writeDone := make(chan error, 1)
	go func() {
		_, _, wErr := cli.WriteWithOptions(ctx, created.Ino, 0, []byte("hello"), fsmodel.WriteOptions{})
		writeDone <- wErr
	}()
	<-writeStarted

	quiesceDone := make(chan struct {
		resp QuiesceResponse
		err  error
	}, 1)
	go func() {
		resp, qErr := cli.Quiesce(ctx, QuiesceRequest{
			Quiesce:        true,
			PinnedOpenInos: []uint64{created.Ino, 99, created.Ino},
		})
		quiesceDone <- struct {
			resp QuiesceResponse
			err  error
		}{resp: resp, err: qErr}
	}()

	time.Sleep(30 * time.Millisecond)
	select {
	case r := <-quiesceDone:
		t.Fatalf("OpQuiesce returned before in-flight write drained: %+v %v", r.resp, r.err)
	default:
	}

	close(releaseWrite)
	require.NoError(t, <-writeDone)

	qRes := <-quiesceDone
	require.NoError(t, qRes.err)
	require.True(t, qRes.resp.Quiesced)
	require.Equal(t, fsmodel.DefaultBranchName, qRes.resp.Branch)
	require.Equal(t, mntRes.Mount.WriterEpoch, qRes.resp.WriterEpoch)
	require.Equal(t, []uint64{99, created.Ino}, qRes.resp.PinnedOpenInos)
	require.Equal(t, []uint64{99, created.Ino}, srv.SessionPinnedOpenInos(diskID, fsmodel.DefaultBranchName))

	parkedRead := make(chan error, 1)
	go func() {
		_, rErr := cli.GetAttr(ctx, created.Ino)
		parkedRead <- rErr
	}()
	select {
	case rErr := <-parkedRead:
		t.Fatalf("data op completed while session was quiesced: %v", rErr)
	case <-time.After(40 * time.Millisecond):
	}

	resumeResp, err := cli.Quiesce(ctx, QuiesceRequest{Quiesce: false})
	require.NoError(t, err)
	require.False(t, resumeResp.Quiesced)
	require.NoError(t, <-parkedRead)
	require.Empty(t, srv.SessionPinnedOpenInos(diskID, fsmodel.DefaultBranchName))

	decoratorMu.Lock()
	require.NotNil(t, wrapped)
	require.Equal(t, int32(1), wrapped.writeCount.Load())
	decoratorMu.Unlock()

	rawConn, _, err := DialConn(ctx, addr, DialConfig{})
	require.NoError(t, err)
	defer func() { _ = rawConn.Close() }()
	var badHdr [FrameHeaderSize]byte
	EncodeFrameHeader(badHdr[:], FrameHeader{
		Magic:      FrameMagic,
		Version:    ProtocolVersion,
		Op:         OpQuiesce,
		Flags:      FlagResponse,
		PayloadLen: 0,
		ReqID:      1,
	})
	_, err = rawConn.Write(badHdr[:])
	require.NoError(t, err)
	require.NoError(t, rawConn.SetReadDeadline(time.Now().Add(time.Second)))
	var one [1]byte
	_, rErr := rawConn.Read(one[:])
	require.Error(t, rErr, "server must continue rejecting FlagResponse frames from client")
}

func TestC3Step20_OpRebindBranch_FailClosedAuthAndPeerWithoutDisturbingActiveHolder(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	ctx := context.Background()
	secret := []byte("c3-step20-rebind-auth-secret-32b")
	sandboxA := uuid.MustParse("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
	sandboxB := uuid.MustParse("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")

	srv := NewServer(ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	servePair := func(peer PeerIdentity) (*Client, chan error) {
		cConn, sConn := net.Pipe()
		done := make(chan error, 1)
		go func() {
			done <- srv.ServeConn(context.Background(), &fakeVsockPeerConn{Conn: sConn, peer: peer})
		}()
		return NewClient(cConn, ClientOptions{}), done
	}

	cidOK := uint32(42)
	mountTok, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxA,
		PeerCID:            &cidOK,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	holder, holderDone := servePair(PeerIdentity{HasCID: true, CID: 42})
	defer func() {
		_ = holder.Close()
		require.NoError(t, <-holderDone)
	}()
	mntRes, err := holder.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: fsmodel.DefaultBranchName,
		Token:  mountTok,
	})
	require.NoError(t, err)
	epoch := mntRes.Mount.WriterEpoch

	_, err = holder.RebindBranch(ctx, RebindBranchRequest{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxA,
		WriterEpoch:        epoch,
	})
	require.ErrorIs(t, err, ErrAuthFailed)

	_, err = holder.RebindBranch(ctx, RebindBranchRequest{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxA,
		WriterEpoch:        epoch,
		Token:              mountTok,
	})
	require.ErrorIs(t, err, ErrTokenReplayed)

	wrongBranchTok, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             "other-branch",
		SandboxInstanceUID: sandboxA,
		WriterEpoch:        epoch,
		PeerCID:            &cidOK,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)
	_, err = holder.RebindBranch(ctx, RebindBranchRequest{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxA,
		WriterEpoch:        epoch,
		Token:              wrongBranchTok,
	})
	require.ErrorIs(t, err, ErrAuthDenied)

	wrongSandboxTok, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxB,
		WriterEpoch:        epoch,
		PeerCID:            &cidOK,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)
	attacker, attackerDone := servePair(PeerIdentity{HasCID: true, CID: 42})
	_, err = attacker.RebindBranch(ctx, RebindBranchRequest{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxB,
		WriterEpoch:        epoch,
		Token:              wrongSandboxTok,
	})
	require.ErrorIs(t, err, ErrAuthDenied)
	require.NoError(t, attacker.Close())
	require.NoError(t, <-attackerDone)

	wrongPeerTok, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxA,
		WriterEpoch:        epoch,
		PeerCID:            &cidOK,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)
	wrongPeer, wrongPeerDone := servePair(PeerIdentity{HasCID: true, CID: 99})
	_, err = wrongPeer.RebindBranch(ctx, RebindBranchRequest{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxA,
		WriterEpoch:        epoch,
		Token:              wrongPeerTok,
	})
	require.ErrorIs(t, err, ErrPeerMismatch)
	require.NoError(t, wrongPeer.Close())
	require.NoError(t, <-wrongPeerDone)

	require.False(t, holder.IsFenced(), "failed rebind attempts must not fence legitimate active holder")
	_, err = holder.Create(ctx, fsmodel.RootIno, "still-healthy.txt", fsmodel.ModeRegular|0o644, 0, 0)
	require.NoError(t, err)
}

func TestC3Step20_OpRebindBranch_HotReattachFencesPriorPreservesEpochOrphansAndSupportsForkRebind(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	ctx := context.Background()
	secret := []byte("c3-step20-handoff-secret-32bytes")
	sandboxUID := uuid.MustParse("cccccccc-cccc-4ccc-8ccc-cccccccccccc")
	curUID := uint32(os.Getuid())

	sockDir, err := os.MkdirTemp("/tmp", "bowl-ws-s20-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	unixAddr := "unix://" + filepath.Join(sockDir, "s20.sock")

	ln, _, err := Listen(ListenConfig{Addr: unixAddr})
	require.NoError(t, err)
	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})

	tok1, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		PeerUID:            &curUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	cli1, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli1.Close() })

	mnt1, err := cli1.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: fsmodel.DefaultBranchName,
		Token:  tok1,
	})
	require.NoError(t, err)
	epoch1 := mnt1.Mount.WriterEpoch

	orphan, err := cli1.Create(ctx, fsmodel.RootIno, "orphan.txt", fsmodel.ModeRegular|0o644, 0, 0)
	require.NoError(t, err)
	_, _, err = cli1.WriteWithOptions(ctx, orphan.Ino, 0, []byte("unlinked-payload"), fsmodel.WriteOptions{})
	require.NoError(t, err)
	require.NoError(t, cli1.Unlink(ctx, fsmodel.RootIno, "orphan.txt", true))

	tok2, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        epoch1,
		PeerUID:            &curUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	cli2, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli2.Close() })

	mnt2, err := cli2.RebindBranch(ctx, RebindBranchRequest{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        epoch1,
		Token:              tok2,
		PinnedOpenInos:     []uint64{orphan.Ino},
	})
	require.NoError(t, err)
	require.Equal(t, epoch1, mnt2.Mount.WriterEpoch)
	require.NotEqual(t, mnt1.Mount.ID, mnt2.Mount.ID)

	require.Eventually(t, func() bool {
		return cli1.IsFenced()
	}, 2*time.Second, 15*time.Millisecond, "prior active session must be fenced on valid hot-reattach")

	got, err := cli2.ReadInto(ctx, orphan.Ino, 0, 64, make([]byte, 64))
	require.NoError(t, err, "live open unlinked orphan must survive hot-reattach without ENOENT")
	require.Equal(t, []byte("unlinked-payload"), got)

	_, err = cli2.Renew(ctx)
	require.NoError(t, err)

	_, err = node.SealOnlineCommit(fsmodel.WithWriterEpoch(ctx, epoch1), diskID, fsmodel.DefaultBranchName, disk.SealOnlineCommitOptions{
		Message:        "online-seal",
		PinnedOpenInos: []uint64{orphan.Ino},
	})
	require.NoError(t, err)
	forkMeta, err := node.ForkBranch(ctx, diskID, fsmodel.DefaultBranchName, "fork-x", uuid.Nil)
	require.NoError(t, err)

	tokFork, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             "fork-x",
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        forkMeta.WriterEpoch,
		PeerUID:            &curUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	mntFork, err := cli2.RebindBranch(ctx, RebindBranchRequest{
		DiskID:             diskID,
		Branch:             "fork-x",
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        forkMeta.WriterEpoch,
		Token:              tokFork,
	})
	require.NoError(t, err)
	require.Equal(t, "fork-x", mntFork.Mount.BranchName)
	require.Equal(t, forkMeta.WriterEpoch, mntFork.Mount.WriterEpoch)

	_, err = cli2.Create(ctx, fsmodel.RootIno, "on-fork.txt", fsmodel.ModeRegular|0o644, 0, 0)
	require.NoError(t, err)

	_, _, err = disk.NewBranchBackend(node, diskID, fsmodel.DefaultBranchName).Lookup(ctx, fsmodel.RootIno, "on-fork.txt")
	require.ErrorIs(t, err, fsmodel.ErrNotFound)
	_, _, err = disk.NewBranchBackend(node, diskID, "fork-x").Lookup(ctx, fsmodel.RootIno, "on-fork.txt")
	require.NoError(t, err)
}

func TestC3Step20_ClientHotReconnect_FailsInFlightWriteOnceAndParksOnlyUnsentRequests(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	ctx := context.Background()
	secret := []byte("c3-step20-reconnect-secret-32by!")
	sandboxUID := uuid.MustParse("dddddddd-dddd-4ddd-8ddd-dddddddddddd")
	auth := NewHMACAuthenticator(secret, nil)

	writeStarted := make(chan struct{})
	releaseWrite := make(chan struct{})
	var serverWrites atomic.Int32

	ln1, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr1 := "tcp://" + ln1.Addr().String()
	srv1 := NewServer(ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  auth,
		BackendDecorator: func(base vfs.Backend) vfs.Backend {
			return &blockingWriteBackend{
				Backend:      base,
				writeStarted: writeStarted,
				releaseWrite: releaseWrite,
			}
		},
	})
	go func() { _ = srv1.Serve(ln1) }()
	t.Cleanup(func() { _ = srv1.Shutdown(context.Background()) })

	ln2, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr2 := "tcp://" + ln2.Addr().String()
	srv2 := startTestServer(t, ln2, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  auth,
		BackendDecorator: func(base vfs.Backend) vfs.Backend {
			return &countingWriteBackend{Backend: base, writes: &serverWrites}
		},
	})
	_ = srv2

	disconnected := make(chan error, 1)
	sessionOwner := vfs.NewSessionStateOwner(fsmodel.DefaultBranchName, 0, uuid.Nil)
	cli, _, err := Dial(ctx, addr1, ClientOptions{
		ReconnectTimeout: 2 * time.Second,
		SessionState:     sessionOwner,
		OnDisconnect: func(err error) {
			select {
			case disconnected <- err:
			default:
			}
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })

	tok1, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)
	mnt1, err := cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: fsmodel.DefaultBranchName,
		Token:  tok1,
	})
	require.NoError(t, err)
	epoch1 := mnt1.Mount.WriterEpoch

	fileIno, err := cli.Create(ctx, fsmodel.RootIno, "append.log", fsmodel.ModeRegular|0o644, 0, 0)
	require.NoError(t, err)

	inFlightErrCh := make(chan error, 1)
	go func() {
		_, _, wErr := cli.WriteWithOptions(ctx, fileIno.Ino, 0, []byte("ambiguous-write"), fsmodel.WriteOptions{})
		inFlightErrCh <- wErr
	}()
	<-writeStarted

	require.NoError(t, srv1.Shutdown(ctx))
	close(releaseWrite)

	select {
	case wErr := <-inFlightErrCh:
		require.ErrorIs(t, wErr, ErrSessionClosed, "already-sent in-flight write must fail closed on disconnect without silent replay")
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight write did not fail promptly on disconnect")
	}

	select {
	case dErr := <-disconnected:
		require.Error(t, dErr)
	case <-time.After(2 * time.Second):
		t.Fatal("OnDisconnect was not called")
	}
	require.True(t, cli.IsReconnecting())
	require.False(t, cli.IsFenced())

	unsentDone := make(chan error, 1)
	go func() {
		_, uErr := cli.Create(ctx, fsmodel.RootIno, "after-reconnect.txt", fsmodel.ModeRegular|0o644, 0, 0)
		unsentDone <- uErr
	}()
	select {
	case uErr := <-unsentDone:
		t.Fatalf("unsent request returned before Reconnect completed: %v", uErr)
	case <-time.After(40 * time.Millisecond):
	}

	_, replayErr := cli.Reconnect(ctx, ReconnectParams{
		Endpoint:           addr2,
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        epoch1,
		Token:              tok1,
	})
	require.ErrorIs(t, replayErr, ErrTokenReplayed, "Reconnect must reject replayed single-use Grant v2 token")

	tok2, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        epoch1,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)

	mnt2, err := cli.Reconnect(ctx, ReconnectParams{
		Endpoint:           addr2,
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        epoch1,
		Token:              tok2,
	})
	require.NoError(t, err)
	require.Equal(t, epoch1, mnt2.Mount.WriterEpoch)
	require.False(t, cli.IsReconnecting())
	require.False(t, cli.IsFenced())
	require.Equal(t, uuid.MustParse(mnt2.Mount.ID), sessionOwner.Load().MountID)

	require.NoError(t, <-unsentDone)
	require.Equal(t, int32(0), serverWrites.Load(), "failed in-flight write must never be replayed to new server")
}

func TestC3Step20_ClientHotReconnect_GraceTimeoutFencesAndUnblocksParkedUnsent(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	ctx := context.Background()
	secret := []byte("c3-step20-timeout-secret-32byte!")
	sandboxUID := uuid.MustParse("eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee")

	ln, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr := "tcp://" + ln.Addr().String()
	srv := NewServer(ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	fencedCh := make(chan error, 1)
	cli, _, err := Dial(ctx, addr, ClientOptions{
		ReconnectTimeout: 120 * time.Millisecond,
		OnFence: func(err error) {
			select {
			case fencedCh <- err:
			default:
			}
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })

	tok, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)
	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: fsmodel.DefaultBranchName,
		Token:  tok,
	})
	require.NoError(t, err)

	require.NoError(t, srv.Shutdown(ctx))
	require.Eventually(t, cli.IsReconnecting, time.Second, 5*time.Millisecond)

	parkedErr := make(chan error, 1)
	go func() {
		_, gErr := cli.GetAttr(ctx, fsmodel.RootIno)
		parkedErr <- gErr
	}()

	select {
	case err := <-parkedErr:
		require.ErrorIs(t, err, ErrSessionClosed)
	case <-time.After(2 * time.Second):
		t.Fatal("parked unsent request did not unblock when ReconnectTimeout expired")
	}

	select {
	case err := <-fencedCh:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("OnFence was not fired after ReconnectTimeout expired")
	}
	require.True(t, cli.IsFenced())
	require.False(t, cli.IsReconnecting())
}

func TestC3Step20_ClientHotReconnect_FatalFenceConcurrentWithCallsNeverEntersGrace(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	ctx := context.Background()
	secret := []byte("c3-step20-fatal-fence-secret-32b")
	sandboxUID := uuid.MustParse("ffffffff-ffff-4fff-8fff-ffffffffffff")

	ln, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr := "tcp://" + ln.Addr().String()
	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})

	var disconnectCalled atomic.Bool
	fencedCh := make(chan error, 1)
	cli, _, err := Dial(ctx, addr, ClientOptions{
		ReconnectTimeout: 3 * time.Second,
		OnDisconnect: func(error) {
			disconnectCalled.Store(true)
		},
		OnFence: func(err error) {
			select {
			case fencedCh <- err:
			default:
			}
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })

	tok, err := IssueToken(secret, Grant{
		DiskID:             diskID,
		Branch:             fsmodel.DefaultBranchName,
		SandboxInstanceUID: sandboxUID,
		ExpiresAt:          time.Now().Add(time.Hour),
	})
	require.NoError(t, err)
	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: fsmodel.DefaultBranchName,
		Token:  tok,
	})
	require.NoError(t, err)

	_, err = node.MountBranch(ctx, diskID, fsmodel.DefaultBranchName, false, true)
	require.NoError(t, err)

	const workers = 16
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range workers {
		wg.Go(func() {
			<-start
			for range 8 {
				_, _ = cli.GetAttr(ctx, fsmodel.RootIno)
			}
		})
	}
	close(start)

	_, renewErr := cli.Renew(ctx)
	require.ErrorIs(t, renewErr, fsmodel.ErrStaleEpoch)
	wg.Wait()

	select {
	case fErr := <-fencedCh:
		require.ErrorIs(t, fErr, fsmodel.ErrStaleEpoch)
	case <-time.After(time.Second):
		t.Fatal("OnFence was not invoked on fatal OpFence(ErrStaleEpoch)")
	}
	require.True(t, cli.IsFenced())
	require.False(t, cli.IsReconnecting(), "fatal fence must never leave client in reconnect grace")
	require.False(t, disconnectCalled.Load(), "fatal fence must never trigger transient OnDisconnect grace")
}

type countingWriteBackend struct {
	vfs.Backend
	writes *atomic.Int32
}

func (b *countingWriteBackend) WriteWithOptions(ctx context.Context, ino uint64, offset int64, data []byte, opts fsmodel.WriteOptions) (int, fsmodel.Inode, error) {
	b.writes.Add(1)
	return b.Backend.WriteWithOptions(ctx, ino, offset, data, opts)
}
