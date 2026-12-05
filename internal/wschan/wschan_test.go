package wschan

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/vfs"
)

func newTestNodeAndDisk(t *testing.T) (*disk.NodeStore, uuid.UUID) {
	t.Helper()
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	info, err := node.CreateDisk(context.Background(), "wschan-test", 1<<30)
	require.NoError(t, err)
	diskID, err := uuid.Parse(info.DiskID)
	require.NoError(t, err)
	return node, diskID
}

func nodeBackendFactory(node *disk.NodeStore) vfs.BackendFactory {
	return func(diskID uuid.UUID, branch string) vfs.Backend {
		return disk.NewBranchBackend(node, diskID, branch)
	}
}

func startTestServer(t *testing.T, ln net.Listener, opts ServerOptions) *Server {
	t.Helper()
	srv := NewServer(opts)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-done
	})
	return srv
}

func issueTestToken(t *testing.T, secret []byte, grant Grant) string {
	t.Helper()
	if grant.ExpiresAt.IsZero() {
		grant.ExpiresAt = time.Now().Add(time.Hour)
	}
	tok, err := IssueToken(secret, grant)
	require.NoError(t, err)
	return tok
}

func TestStep31_AuthIsolation_UnixTokenAndTLSToken(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	otherInfo, err := node.CreateDisk(context.Background(), "other-disk", 1<<30)
	require.NoError(t, err)
	otherDiskID, err := uuid.Parse(otherInfo.DiskID)
	require.NoError(t, err)

	sockDir, err := os.MkdirTemp("/tmp", "bowl-ws-auth-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "vm1.sock_1024")
	unixAddr := "unix://" + sockPath

	ln, _, err := Listen(ListenConfig{Addr: unixAddr})
	require.NoError(t, err)

	unixSecret := []byte("unix-wschan-hmac-secret-key-0123")
	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(unixSecret, nil),
	})

	ctx := context.Background()
	cNoTokUnix, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	_, err = cNoTokUnix.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName})
	require.ErrorIs(t, err, ErrAuthFailed)
	require.NoError(t, cNoTokUnix.Close())

	cBadDisk, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	_, err = cBadDisk.Mount(ctx, MountRequest{
		DiskID: otherDiskID,
		Branch: disk.DefaultBranchName,
		Token:  issueTestToken(t, unixSecret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName}),
	})
	require.ErrorIs(t, err, ErrAuthDenied)
	require.NoError(t, cBadDisk.Close())

	cGood, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	mntRes, err := cGood.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  issueTestToken(t, unixSecret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName}),
	})
	require.NoError(t, err)
	require.NotEmpty(t, mntRes.Mount.ID)

	cForceDenied, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	_, err = cForceDenied.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Force:  true,
		Token:  issueTestToken(t, unixSecret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName}),
	})
	require.ErrorIs(t, err, ErrForceDenied)
	require.NoError(t, cForceDenied.Close())

	_, err = cGood.Renew(ctx)
	require.NoError(t, err)
	require.NoError(t, cGood.Unmount(ctx))
	require.NoError(t, cGood.Close())

	srvTLS, cliTLS := newTestSelfSignedTLS(t)
	tlsLn, _, err := Listen(ListenConfig{Addr: "tls://127.0.0.1:0", TLSConfig: srvTLS})
	require.NoError(t, err)
	tlsAddr := "tls://" + tlsLn.Addr().String()

	secret := []byte("host-wschan-hmac-secret-key-0123")
	startTestServer(t, tlsLn, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})

	cNoTok, _, err := Dial(ctx, tlsAddr, ClientOptions{DialConfig: DialConfig{TLSConfig: cliTLS}})
	require.NoError(t, err)
	_, err = cNoTok.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName})
	require.ErrorIs(t, err, ErrAuthFailed)
	require.NoError(t, cNoTok.Close())

	tokRW := issueTestToken(t, secret, Grant{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		ReadOnly:   false,
		AllowForce: false,
	})

	cTLS1, _, err := Dial(ctx, tlsAddr, ClientOptions{DialConfig: DialConfig{TLSConfig: cliTLS}})
	require.NoError(t, err)
	_, err = cTLS1.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName, Token: tokRW})
	require.NoError(t, err)

	cTLSReplay, _, err := Dial(ctx, tlsAddr, ClientOptions{DialConfig: DialConfig{TLSConfig: cliTLS}})
	require.NoError(t, err)
	_, err = cTLSReplay.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName, Token: tokRW})
	require.ErrorIs(t, err, ErrTokenReplayed)
	require.NoError(t, cTLSReplay.Close())

	tokNoForce := issueTestToken(t, secret, Grant{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		ReadOnly:   false,
		AllowForce: false,
	})
	cTLSForceBad, _, err := Dial(ctx, tlsAddr, ClientOptions{DialConfig: DialConfig{TLSConfig: cliTLS}})
	require.NoError(t, err)
	_, err = cTLSForceBad.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName, Force: true, Token: tokNoForce})
	require.ErrorIs(t, err, ErrForceDenied)
	require.NoError(t, cTLSForceBad.Close())

	tokForce := issueTestToken(t, secret, Grant{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		ReadOnly:   false,
		AllowForce: true,
	})

	cTLS2, _, err := Dial(ctx, tlsAddr, ClientOptions{DialConfig: DialConfig{TLSConfig: cliTLS}})
	require.NoError(t, err)
	_, err = cTLS2.Mount(ctx, MountRequest{DiskID: diskID, Branch: disk.DefaultBranchName, Force: true, Token: tokForce})
	require.NoError(t, err)

	_, err = cTLS1.Renew(ctx)
	require.ErrorIs(t, err, disk.ErrStaleEpoch)
	require.True(t, cTLS1.IsFenced())

	require.NoError(t, cTLS1.Close())
	require.NoError(t, cTLS2.Unmount(ctx))
	require.NoError(t, cTLS2.Close())
}

func TestStep31_OneToOneStreamLeaseBinding_EOFCleanupAndDoubleMountRejected(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	secret := []byte("step31-lease-binding-secret-32b!")

	ln, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr := "tcp://" + ln.Addr().String()

	srv := startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})

	ctx := context.Background()
	cli, _, err := Dial(ctx, addr, ClientOptions{})
	require.NoError(t, err)

	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  issueTestToken(t, secret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName}),
	})
	require.NoError(t, err)

	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  issueTestToken(t, secret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName}),
	})
	require.ErrorIs(t, err, ErrAlreadyMounted)

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Len(t, mounts, 1)
	require.Equal(t, 1, srv.ActiveSessions())

	require.NoError(t, cli.Close())

	require.Eventually(t, func() bool {
		m, lErr := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
		return lErr == nil && len(m) == 0 && srv.ActiveSessions() == 0
	}, 3*time.Second, 15*time.Millisecond)

	_, err = cli.Create(ctx, disk.RootIno, "after-eof.txt", disk.ModeRegular|0o644, 0, 0)
	require.ErrorIs(t, err, ErrSessionClosed)
}

func TestStep32_OversizedAndMalformedFrameRejectedWithoutOOM(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	secret := []byte("step32-oversized-frame-secret32!")

	ln, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr := "tcp://" + ln.Addr().String()

	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})

	rawConn, _, err := DialConn(context.Background(), addr, DialConfig{})
	require.NoError(t, err)
	var hdr [FrameHeaderSize]byte
	EncodeFrameHeader(hdr[:], FrameHeader{
		Magic:      FrameMagic,
		Version:    ProtocolVersion,
		Op:         OpWrite,
		PayloadLen: MaxFramePayloadBytes + 1,
		ReqID:      1,
	})
	_, err = rawConn.Write(hdr[:])
	require.NoError(t, err)

	require.NoError(t, rawConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	buf := make([]byte, 64)
	_, readErr := rawConn.Read(buf)
	require.Error(t, readErr)
	require.NoError(t, rawConn.Close())

	badConn, _, err := DialConn(context.Background(), addr, DialConfig{})
	require.NoError(t, err)
	EncodeFrameHeader(hdr[:], FrameHeader{
		Magic:      0xDEAD,
		Version:    ProtocolVersion,
		Op:         OpHello,
		PayloadLen: 0,
		ReqID:      2,
	})
	_, err = badConn.Write(hdr[:])
	require.NoError(t, err)
	require.NoError(t, badConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, readErr = badConn.Read(buf)
	require.Error(t, readErr)
	require.NoError(t, badConn.Close())

	ctx := context.Background()
	cli, _, err := Dial(ctx, addr, ClientOptions{})
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()
	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  issueTestToken(t, secret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName}),
	})
	require.NoError(t, err)
	fIno, err := cli.Create(ctx, disk.RootIno, "big.bin", disk.ModeRegular|0o644, 0, 0)
	require.NoError(t, err)

	oversized := make([]byte, MaxDataPayloadBytes+1)
	_, _, err = cli.WriteWithOptions(ctx, fIno.Ino, 0, oversized, disk.WriteOptions{})
	require.ErrorIs(t, err, ErrFrameTooLarge)
}

type writeBarrierBackend struct {
	vfs.Backend
	release     chan struct{}
	entered     atomic.Int64
	curWrites   atomic.Int64
	maxWrites   atomic.Int64
	curBytes    atomic.Int64
	maxBytes    atomic.Int64
	firstTarget int64
	targetHit   chan struct{}
	hitOnce     sync.Once
}

func (b *writeBarrierBackend) WriteWithOptions(ctx context.Context, ino uint64, offset int64, data []byte, opts disk.WriteOptions) (written int, inode disk.Inode, err error) {
	cw := b.curWrites.Add(1)
	for {
		prev := b.maxWrites.Load()
		if cw <= prev || b.maxWrites.CompareAndSwap(prev, cw) {
			break
		}
	}
	cb := b.curBytes.Add(int64(len(data)))
	for {
		prev := b.maxBytes.Load()
		if cb <= prev || b.maxBytes.CompareAndSwap(prev, cb) {
			break
		}
	}
	if b.entered.Add(1) >= b.firstTarget {
		b.hitOnce.Do(func() { close(b.targetHit) })
	}

	select {
	case <-b.release:
	case <-ctx.Done():
		b.curWrites.Add(-1)
		b.curBytes.Add(-int64(len(data)))
		return 0, disk.Inode{}, ctx.Err()
	}

	n, inode, err := b.Backend.WriteWithOptions(ctx, ino, offset, data, opts)
	b.curWrites.Add(-1)
	b.curBytes.Add(-int64(len(data)))
	return n, inode, err
}

func TestStep32_FlowControlAndAntiHoL_64xLargeWritesDoNotStarveRenewMount(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	secret := []byte("step32-flow-control-secret-32by!")

	barrier := &writeBarrierBackend{
		release:     make(chan struct{}),
		firstTarget: 12,
		targetHit:   make(chan struct{}),
	}

	ln, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr := "tcp://" + ln.Addr().String()

	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
		BackendDecorator: func(base vfs.Backend) vfs.Backend {
			barrier.Backend = base
			return barrier
		},
	})

	ctx := context.Background()
	cli, _, err := Dial(ctx, addr, ClientOptions{})
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  issueTestToken(t, secret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName}),
	})
	require.NoError(t, err)

	fIno, err := cli.Create(ctx, disk.RootIno, "burst.bin", disk.ModeRegular|0o644, 0, 0)
	require.NoError(t, err)

	const numWrites = 64
	const chunkSize = 1 << 20
	payload := bytes.Repeat([]byte{0x5A}, chunkSize)

	var wg sync.WaitGroup
	errCh := make(chan error, numWrites)
	for i := range numWrites {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			n, _, wErr := cli.WriteWithOptions(ctx, fIno.Ino, int64(idx)*chunkSize, payload, disk.WriteOptions{})
			if wErr != nil {
				errCh <- wErr
				return
			}
			if n != chunkSize {
				errCh <- io.ErrShortWrite
			}
		}(i)
	}

	select {
	case <-barrier.targetHit:
	case <-time.After(5 * time.Second):
		t.Fatal("write burst did not saturate backend barrier")
	}

	renewCtx, renewCancel := context.WithTimeout(ctx, 2*time.Second)
	defer renewCancel()
	renewed, err := cli.Renew(renewCtx)
	require.NoError(t, err, "RenewMount must complete immediately despite 64x 1 MiB blocked write burst")
	require.NotEmpty(t, renewed.ID)

	require.LessOrEqual(t, barrier.maxBytes.Load(), int64(DefaultMaxInFlightBytes))
	require.LessOrEqual(t, barrier.maxWrites.Load(), int64(DefaultMaxInFlightRequests))

	close(barrier.release)
	wg.Wait()
	close(errCh)
	for wErr := range errCh {
		require.NoError(t, wErr)
	}

	require.LessOrEqual(t, barrier.maxBytes.Load(), int64(DefaultMaxInFlightBytes))
	require.LessOrEqual(t, barrier.maxWrites.Load(), int64(DefaultMaxInFlightRequests))

	attr, err := cli.GetAttr(ctx, fIno.Ino)
	require.NoError(t, err)
	require.Equal(t, uint64(numWrites*chunkSize), attr.Size)
}

func TestStep32_GuestPrivilegeHardening_DevicesSUIDAndPrivilegedXattrs(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	secret := []byte("step32-priv-hardening-secret-32!")

	ln, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr := "tcp://" + ln.Addr().String()

	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})

	ctx := context.Background()
	cli, _, err := Dial(ctx, addr, ClientOptions{})
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  issueTestToken(t, secret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName}),
	})
	require.NoError(t, err)

	_, err = cli.Mknod(ctx, disk.RootIno, "blk0", disk.ModeBlock|0o660, 0, 0, 1)
	require.ErrorIs(t, err, disk.ErrPerm)

	_, err = cli.Mknod(ctx, disk.RootIno, "chr0", disk.ModeChar|0o660, 0, 0, 1)
	require.ErrorIs(t, err, disk.ErrPerm)

	fifoIno, err := cli.Mknod(ctx, disk.RootIno, "pipe0", disk.ModeFIFO|disk.ModeSetUID|disk.ModeSetGID|0o640, 0, 0, 0)
	require.NoError(t, err)
	require.Zero(t, fifoIno.Mode&(disk.ModeSetUID|disk.ModeSetGID))
	require.Equal(t, uint32(0o640), fifoIno.Mode&disk.ModePermMask)

	sockIno, err := cli.Mknod(ctx, disk.RootIno, "sock0", disk.ModeSocket|0o600, 0, 0, 0)
	require.NoError(t, err)
	require.Equal(t, disk.ModeSocket, sockIno.Mode&disk.ModeTypeMask)

	created, err := cli.Create(ctx, disk.RootIno, "suid.bin", disk.ModeRegular|disk.ModeSetUID|disk.ModeSetGID|0o755, 0, 0)
	require.NoError(t, err)
	require.Zero(t, created.Mode&(disk.ModeSetUID|disk.ModeSetGID))
	require.Equal(t, uint32(0o755), created.Mode&disk.ModePermMask)

	newMode := disk.ModeRegular | disk.ModeSetUID | disk.ModeSetGID | 0o750
	updated, err := cli.SetAttr(ctx, created.Ino, disk.SetAttrReq{Mode: &newMode})
	require.NoError(t, err)
	require.Zero(t, updated.Mode&(disk.ModeSetUID|disk.ModeSetGID))
	require.Equal(t, uint32(0o750), updated.Mode&disk.ModePermMask)

	for _, name := range []string{"security.capability", "trusted.bowl", "system.posix_acl_access"} {
		require.ErrorIs(t, cli.SetXattr(ctx, created.Ino, name, []byte("evil"), 0), disk.ErrPerm)
		require.ErrorIs(t, cli.RemoveXattr(ctx, created.Ino, name), disk.ErrPerm)
	}

	require.NoError(t, cli.SetXattr(ctx, created.Ino, "user.ok", []byte("allowed"), 0))
	val, err := cli.GetXattr(ctx, created.Ino, "user.ok")
	require.NoError(t, err)
	require.Equal(t, "allowed", string(val))

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		return ds.SetXattr(ctx, disk.DefaultBranchName, created.Ino, "security.capability", []byte{9, 9}, 0)
	}))
	_, err = cli.GetXattr(ctx, created.Ino, "security.capability")
	require.ErrorIs(t, err, disk.ErrNoData)
	xList, err := cli.ListXattr(ctx, created.Ino)
	require.NoError(t, err)
	require.Equal(t, []string{"user.ok"}, xList)
}

func TestStep32_VFSRawFS_OverWSChanClientBackend_EndToEnd(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	secret := []byte("step32-vfs-rawfs-wschan-secret32")

	sockDir, err := os.MkdirTemp("/tmp", "bowl-ws-vfs-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	unixAddr := "unix://" + filepath.Join(sockDir, "guest.sock_1024")

	ln, _, err := Listen(ListenConfig{Addr: unixAddr})
	require.NoError(t, err)

	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})

	ctx := context.Background()
	cli, ep, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	hello, err := cli.Hello(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(MaxFramePayloadBytes), hello.MaxFramePayload)
	require.Equal(t, uint32(DefaultMaxInFlightRequests), hello.MaxInFlightReqs)
	require.Equal(t, uint32(DefaultMaxInFlightBytes), hello.MaxInFlightBytes)

	mntRes, err := cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  issueTestToken(t, secret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName}),
	})
	require.NoError(t, err)
	mountID, err := uuid.Parse(mntRes.Mount.ID)
	require.NoError(t, err)

	fsCfg := ResolveFSConfig(vfs.FSConfig{
		DiskID:      diskID,
		Branch:      disk.DefaultBranchName,
		MountID:     mountID,
		Epoch:       mntRes.Mount.WriterEpoch,
		NoSUIDNoDev: true,
	}, ep.Kind, nil)
	rawFS := vfs.NewRawFSWithBackend(cli, fsCfg)

	var dirOut fuse.EntryOut
	st := rawFS.Mkdir(nil, &fuse.MkdirIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0o755,
	}, "work", &dirOut)
	require.Equal(t, fuse.OK, st)

	var fileOut fuse.CreateOut
	st = rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: dirOut.NodeId},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "data.txt", &fileOut)
	require.Equal(t, fuse.OK, st)

	n, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileOut.NodeId},
		Fh:       fileOut.Fh,
		Offset:   0,
	}, []byte("hello-microvm-world"))
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(19), n)

	buf := make([]byte, 32)
	res, st := rawFS.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: fileOut.NodeId},
		Fh:       fileOut.Fh,
		Offset:   0,
		Size:     32,
	}, buf)
	require.Equal(t, fuse.OK, st)
	got, st := res.Bytes(buf)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, "hello-microvm-world", string(got))

	st = rawFS.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fileOut.NodeId}}, "user.tag", []byte("v1"))
	require.Equal(t, fuse.OK, st)
	xBuf := make([]byte, 16)
	xSz, st := rawFS.GetXAttr(nil, &fuse.InHeader{NodeId: fileOut.NodeId}, "user.tag", xBuf)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, "v1", string(xBuf[:xSz]))

	st = rawFS.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fileOut.NodeId}}, "security.capability", []byte{1})
	require.Equal(t, fuse.EPERM, st)

	var symOut fuse.EntryOut
	st = rawFS.Symlink(nil, &fuse.InHeader{NodeId: dirOut.NodeId}, "data.txt", "link.txt", &symOut)
	require.Equal(t, fuse.OK, st)
	target, st := rawFS.Readlink(nil, &fuse.InHeader{NodeId: symOut.NodeId})
	require.Equal(t, fuse.OK, st)
	require.Equal(t, "data.txt", string(target))

	var sfOut fuse.StatfsOut
	st = rawFS.StatFs(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, &sfOut)
	require.Equal(t, fuse.OK, st)
	require.Positive(t, sfOut.Blocks)

	st = rawFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fileOut.NodeId}, Fh: fileOut.Fh})
	require.Equal(t, fuse.OK, st)

	st = rawFS.Fallocate(nil, &fuse.FallocateIn{
		InHeader: fuse.InHeader{NodeId: fileOut.NodeId},
		Fh:       fileOut.Fh,
		Offset:   0,
		Length:   64,
		Mode:     0,
	})
	require.Equal(t, fuse.OK, st)

	var linkOut fuse.EntryOut
	st = rawFS.Link(nil, &fuse.LinkIn{
		InHeader:  fuse.InHeader{NodeId: dirOut.NodeId},
		Oldnodeid: fileOut.NodeId,
	}, "hard.txt", &linkOut)
	require.Equal(t, fuse.OK, st)
	st = rawFS.Rename(nil, &fuse.RenameIn{
		InHeader: fuse.InHeader{NodeId: dirOut.NodeId},
		Newdir:   dirOut.NodeId,
	}, "hard.txt", "hard2.txt")
	require.Equal(t, fuse.OK, st)
	st = rawFS.Unlink(nil, &fuse.InHeader{NodeId: dirOut.NodeId}, "hard2.txt")
	require.Equal(t, fuse.OK, st)

	var tmpOut fuse.CreateOut
	st = rawFS.Tmpfile(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: dirOut.NodeId},
		Flags:    uint32(syscall.O_RDWR),
		Mode:     syscall.S_IFREG | 0o600,
	}, &tmpOut)
	require.Equal(t, fuse.OK, st)
	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: tmpOut.NodeId}, Fh: tmpOut.Fh})

	entries, err := cli.ReadDirPlusAfter(ctx, dirOut.NodeId, "", 16)
	require.NoError(t, err)
	require.Len(t, entries, 2)

	var flagBuf [4]byte
	binary.LittleEndian.PutUint32(flagBuf[:], 0x20)
	st = rawFS.Ioctl(nil, &fuse.IoctlIn{
		InHeader: fuse.InHeader{NodeId: fileOut.NodeId},
		Cmd:      0x40046602,
	}, flagBuf[:], &fuse.IoctlOut{}, nil)
	require.Equal(t, fuse.EBUSY, st)

	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: fileOut.NodeId}, Fh: fileOut.Fh})

	require.NoError(t, cli.Unmount(ctx))
	require.NoError(t, cli.Close())

	roCli, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	_, err = roCli.Mount(ctx, MountRequest{
		DiskID:   diskID,
		Branch:   disk.DefaultBranchName,
		ReadOnly: true,
		Token:    issueTestToken(t, secret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName, ReadOnly: true}),
	})
	require.NoError(t, err)
	_, err = roCli.Create(ctx, disk.RootIno, "ro-denied.txt", disk.ModeRegular|0o644, 0, 0)
	require.ErrorIs(t, err, disk.ErrPerm)
	require.NoError(t, roCli.Unmount(ctx))
	require.NoError(t, roCli.Close())

	cmt, err := node.Commit(ctx, diskID, disk.DefaultBranchName, "guest-e2e")
	require.NoError(t, err)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		_, dIno, err := ds.LookupAtCommit(ctx, cmt.ID, disk.RootIno, "work")
		require.NoError(t, err)
		_, fIno, err := ds.LookupAtCommit(ctx, cmt.ID, dIno.Ino, "data.txt")
		require.NoError(t, err)
		data, err := ds.ReadAtCommit(ctx, cmt.ID, fIno.Ino, 0, 64)
		require.NoError(t, err)
		require.Len(t, data, 64)
		require.Equal(t, "hello-microvm-world", string(data[:19]))
		return nil
	}))
}

func TestStep32_ClientOnFenceCallbackCallingCloseDoesNotDeadlock(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t)
	secret := []byte("step32-onfence-deadlock-secret32")

	ln, _, err := Listen(ListenConfig{Addr: "tcp://127.0.0.1:0"})
	require.NoError(t, err)
	addr := "tcp://" + ln.Addr().String()

	srv := NewServer(ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(ln)
	}()

	ctx := context.Background()
	closeDone := make(chan error, 1)
	var cli *Client
	cli, _, err = Dial(ctx, addr, ClientOptions{
		OnFence: func(error) {
			closeDone <- cli.Close()
		},
	})
	require.NoError(t, err)

	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Token:  issueTestToken(t, secret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName}),
	})
	require.NoError(t, err)

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	require.NoError(t, srv.Shutdown(shutdownCtx))
	<-serveDone

	select {
	case closeErr := <-closeDone:
		require.NoError(t, closeErr)
	case <-time.After(2 * time.Second):
		t.Fatal("OnFence callback calling cli.Close() deadlocked")
	}
}

func TestWSChanServer_GivenRootFSDisk_RejectsMountWithoutAcquiringLease(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	info, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "rootfs-wschan-reject",
		MaxBytes:         16 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 64 << 20,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	sockDir, err := os.MkdirTemp("/tmp", "bowl-ws-rootfs-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	unixAddr := "unix://" + filepath.Join(sockDir, "vm1.sock_1024")

	ln, _, err := Listen(ListenConfig{Addr: unixAddr})
	require.NoError(t, err)

	secret := []byte("step32-rootfs-reject-secret-32b!")
	startTestServer(t, ln, ServerOptions{
		LeaseClient:    node,
		BackendFactory: nodeBackendFactory(node),
		Authenticator:  NewHMACAuthenticator(secret, nil),
	})

	cli, _, err := Dial(ctx, unixAddr, ClientOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })

	_, err = cli.Mount(ctx, MountRequest{
		DiskID: diskID,
		Branch: disk.DefaultBranchName,
		Force:  true,
		Token:  issueTestToken(t, secret, Grant{DiskID: diskID, Branch: disk.DefaultBranchName, AllowForce: true}),
	})
	require.ErrorIs(t, err, disk.ErrNotSupported)
	require.Contains(t, err.Error(), "rootfs")

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}
