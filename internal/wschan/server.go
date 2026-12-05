package wschan

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/fsmodel"
	"github.com/starsrc/bowl/internal/vfs"
)

type ServerOptions struct {
	LeaseClient         vfs.LeaseClient
	BackendFactory      vfs.BackendFactory
	DiskInfoGetter      vfs.DiskInfoGetter
	Authenticator       Authenticator
	PeerPolicy          *PeerPolicy
	Hardening           *HardeningPolicy
	MaxInFlightRequests int
	MaxInFlightBytes    int
	MaxInFlightControl  int
	ReadTimeout         time.Duration
	WriteTimeout        time.Duration
	AuthTimeout         time.Duration
	Logger              *slog.Logger
	Now                 func() time.Time
	BackendDecorator    func(vfs.Backend) vfs.Backend
}

type Server struct {
	lease              vfs.LeaseClient
	backendFactory     vfs.BackendFactory
	diskInfo           vfs.DiskInfoGetter
	authenticator      Authenticator
	peerPolicy         *PeerPolicy
	hardening          HardeningPolicy
	maxInFlightReqs    int
	maxInFlightBytes   int
	maxInFlightControl int
	readTimeout        time.Duration
	writeTimeout       time.Duration
	authTimeout        time.Duration
	logger             *slog.Logger
	now                func() time.Time
	backendDecorator   func(vfs.Backend) vfs.Backend

	mu            sync.Mutex
	acceptStopped bool
	closed        bool
	listeners     map[net.Listener]struct{}
	sessions      map[*serverSession]struct{}
	sessionWg     sync.WaitGroup
}

func NewServer(opts ServerOptions) *Server {
	lease := opts.LeaseClient
	backendFactory := opts.BackendFactory
	diskInfo := opts.DiskInfoGetter
	if diskInfo == nil {
		if getter, ok := lease.(vfs.DiskInfoGetter); ok {
			diskInfo = getter
		}
	}
	hardening := DefaultGuestHardening()
	if opts.Hardening != nil {
		hardening = *opts.Hardening
	}
	maxReqs := opts.MaxInFlightRequests
	if maxReqs <= 0 {
		maxReqs = DefaultMaxInFlightRequests
	}
	maxBytes := opts.MaxInFlightBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxInFlightBytes
	}
	maxControl := opts.MaxInFlightControl
	if maxControl <= 0 {
		maxControl = DefaultMaxInFlightControl
	}
	readTimeout := opts.ReadTimeout
	if readTimeout <= 0 {
		readTimeout = DefaultReadTimeout
	}
	writeTimeout := opts.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = DefaultWriteTimeout
	}
	authTimeout := opts.AuthTimeout
	if authTimeout <= 0 {
		authTimeout = DefaultAuthTimeout
		if opts.ReadTimeout > 0 && opts.ReadTimeout < authTimeout {
			authTimeout = opts.ReadTimeout
		}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Server{
		lease:              lease,
		backendFactory:     backendFactory,
		diskInfo:           diskInfo,
		authenticator:      opts.Authenticator,
		peerPolicy:         clonePeerPolicy(opts.PeerPolicy),
		hardening:          hardening,
		maxInFlightReqs:    maxReqs,
		maxInFlightBytes:   maxBytes,
		maxInFlightControl: maxControl,
		readTimeout:        readTimeout,
		writeTimeout:       writeTimeout,
		authTimeout:        authTimeout,
		logger:             logger,
		now:                nowFn,
		backendDecorator:   opts.BackendDecorator,
		listeners:          make(map[net.Listener]struct{}),
		sessions:           make(map[*serverSession]struct{}),
	}
}

func (s *Server) Serve(ln net.Listener) error {
	if ln == nil {
		return ErrInvalidAddr
	}
	s.mu.Lock()
	if s.closed || s.acceptStopped {
		s.mu.Unlock()
		_ = ln.Close()
		return ErrServerClosed
	}
	s.listeners[ln] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.listeners, ln)
		s.mu.Unlock()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			stopping := s.closed || s.acceptStopped
			s.mu.Unlock()
			if stopping || errors.Is(err, net.ErrClosed) {
				return ErrServerClosed
			}
			return err
		}
		go func(c net.Conn) {
			_ = s.ServeConn(context.Background(), c)
		}(conn)
	}
}

func (s *Server) ServeConn(ctx context.Context, conn net.Conn) error {
	if conn == nil {
		return ErrSessionClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}

	peer, peerErr := ExtractPeerIdentity(conn)
	if peerErr != nil {
		_ = conn.Close()
		return peerErr
	}
	if s.peerPolicy != nil {
		if err := VerifyPeerPolicy(*s.peerPolicy, peer); err != nil {
			_ = conn.Close()
			return err
		}
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.Close()
		return ErrServerClosed
	}
	sessCtx, sessCancel := context.WithCancel(ctx)
	sess := &serverSession{
		server:         s,
		conn:           conn,
		peer:           peer,
		ctx:            sessCtx,
		cancel:         sessCancel,
		dataLimiter:    newFlowLimiter(s.maxInFlightReqs, s.maxInFlightBytes),
		controlLimiter: newFlowLimiter(s.maxInFlightControl, s.maxInFlightControl*maxControlPayloadBytes),
	}
	sess.writer = newPriorityWriter(conn, s.writeTimeout, func(error) {
		sess.abort()
	})
	s.sessions[sess] = struct{}{}
	s.sessionWg.Add(1)
	s.mu.Unlock()

	defer func() {
		sess.closeAndRelease()
		s.mu.Lock()
		delete(s.sessions, sess)
		s.mu.Unlock()
		s.sessionWg.Done()
	}()

	return sess.readLoop()
}

func (s *Server) ActiveSessions() int {
	s.mu.Lock()
	n := len(s.sessions)
	s.mu.Unlock()
	return n
}

func (s *Server) StopAccepting() error {
	s.mu.Lock()
	s.acceptStopped = true
	lns := make([]net.Listener, 0, len(s.listeners))
	for ln := range s.listeners {
		lns = append(lns, ln)
	}
	s.mu.Unlock()

	var errs error
	for _, ln := range lns {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = errors.Join(errs, err)
		}
	}
	return errs
}

func (s *Server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	stopErr := s.StopAccepting()

	s.mu.Lock()
	s.closed = true
	active := make([]*serverSession, 0, len(s.sessions))
	for sess := range s.sessions {
		active = append(active, sess)
	}
	s.mu.Unlock()

	for _, sess := range active {
		sess.sendFenceBestEffort(ErrServerClosed)
		sess.abort()
	}

	done := make(chan struct{})
	go func() {
		s.sessionWg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return stopErr
	case <-ctx.Done():
		return errors.Join(stopErr, ctx.Err())
	}
}

type serverSession struct {
	server         *Server
	conn           net.Conn
	peer           PeerIdentity
	ctx            context.Context
	cancel         context.CancelFunc
	writer         *priorityWriter
	dataLimiter    *flowLimiter
	controlLimiter *flowLimiter

	opsWg     sync.WaitGroup
	abortOnce sync.Once
	fenced    atomic.Bool

	stateMu            sync.RWMutex
	mounted            bool
	unmounted          bool
	diskID             uuid.UUID
	branch             string
	mountID            uuid.UUID
	sandboxInstanceUID uuid.UUID
	writerEpoch        uint64
	readOnly           bool
	backend            vfs.Backend
}

func (sess *serverSession) isMounted() bool {
	sess.stateMu.RLock()
	m := sess.mounted
	sess.stateMu.RUnlock()
	return m
}

func (sess *serverSession) abort() {
	sess.abortOnce.Do(func() {
		sess.cancel()
		sess.dataLimiter.close()
		sess.controlLimiter.close()
		_ = sess.conn.Close()
	})
}

func (sess *serverSession) sendFenceBestEffort(cause error) {
	sess.fenced.Store(true)
	_ = sess.writer.enqueue(FrameHeader{
		Op:    OpFence,
		Flags: FlagError,
		ReqID: 0,
	}, [][]byte{encodeErrorPayload(cause)}, true, nil)
}

func (sess *serverSession) closeAndRelease() {
	sess.abort()
	sess.opsWg.Wait()
	sess.writer.close()

	sess.stateMu.Lock()
	shouldRelease := sess.mounted && !sess.unmounted
	diskID := sess.diskID
	mountID := sess.mountID
	if shouldRelease {
		sess.unmounted = true
	}
	sess.stateMu.Unlock()

	if shouldRelease && sess.server.lease != nil {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := sess.server.lease.UnmountBranch(releaseCtx, diskID, mountID)
		if err != nil && !errors.Is(err, fsmodel.ErrNotFound) && !errors.Is(err, fsmodel.ErrClosed) {
			sess.server.logger.Warn("wschan lease release failed",
				"disk_id", diskID.String(),
				"mount_id", mountID.String(),
				"error", err,
			)
		}
	}
}

func (sess *serverSession) readLoop() error {
	authDeadline := time.Now().Add(sess.server.authTimeout)
	preAuthFrames := 0

	for {
		mounted := sess.isMounted()
		if !mounted {
			if preAuthFrames >= defaultMaxPreAuthFrames {
				return ErrAuthFailed
			}
			hdr, err := readFrameHeaderWithDeadline(sess.conn, authDeadline)
			if err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
					return nil
				}
				return err
			}
			if hdr.Flags&FlagResponse != 0 {
				return ErrProtocol
			}
			if hdr.PayloadLen > maxControlPayloadBytes {
				return ErrFrameTooLarge
			}
			pb, pErr := readFramePayloadWithDeadline(sess.conn, hdr.PayloadLen, authDeadline)
			if pErr != nil {
				return pErr
			}
			preAuthFrames++
			if isControlOp(hdr.Op) {
				sess.handleControl(hdr, pb.data)
			} else {
				sess.replyErr(hdr.ReqID, hdr.Op, ErrNotMounted, false)
			}
			pb.release()
			continue
		}

		hdr, err := readFrameHeader(sess.conn)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if hdr.Flags&FlagResponse != 0 {
			return ErrProtocol
		}

		control := isControlOp(hdr.Op)
		if control {
			if hdr.PayloadLen > maxControlPayloadBytes {
				return ErrFrameTooLarge
			}
			cost := int(hdr.PayloadLen)
			if err := sess.controlLimiter.acquire(sess.ctx, cost); err != nil {
				return err
			}
			pb, pErr := readFramePayload(sess.conn, hdr.PayloadLen, sess.server.readTimeout)
			if pErr != nil {
				sess.controlLimiter.release(cost)
				return pErr
			}
			sess.opsWg.Add(1)
			go func(h FrameHeader, buf pooledBuf, credit int) {
				defer sess.opsWg.Done()
				defer sess.controlLimiter.release(credit)
				defer buf.release()
				sess.handleControl(h, buf.data)
			}(hdr, pb, cost)
			continue
		}

		cost := int(hdr.PayloadLen)
		if err := sess.dataLimiter.acquire(sess.ctx, cost); err != nil {
			return err
		}
		pb, pErr := readFramePayload(sess.conn, hdr.PayloadLen, sess.server.readTimeout)
		if pErr != nil {
			sess.dataLimiter.release(cost)
			return pErr
		}
		sess.opsWg.Add(1)
		go func(h FrameHeader, buf pooledBuf, credit int) {
			defer sess.opsWg.Done()
			defer sess.dataLimiter.release(credit)
			defer buf.release()
			sess.handleData(h, buf.data)
		}(hdr, pb, cost)
	}
}

func (sess *serverSession) replyOK(reqID uint64, op uint8, payload []byte, highPri bool) {
	sess.replyOKWithRelease(reqID, op, payload, highPri, nil)
}

func (sess *serverSession) replyOKWithRelease(reqID uint64, op uint8, payload []byte, highPri bool, release func()) {
	_ = sess.writer.enqueue(FrameHeader{
		Op:    op,
		Flags: FlagResponse,
		ReqID: reqID,
	}, [][]byte{payload}, highPri, release)
}

func (sess *serverSession) replyErr(reqID uint64, op uint8, err error, highPri bool) {
	_ = sess.writer.enqueue(FrameHeader{
		Op:    op,
		Flags: FlagResponse | FlagError,
		ReqID: reqID,
	}, [][]byte{encodeErrorPayload(err)}, highPri, nil)
}

func (sess *serverSession) handleControl(hdr FrameHeader, payload []byte) {
	switch hdr.Op {
	case OpHello:
		var ttlNs int64
		if sess.server.lease != nil {
			ttlNs = int64(sess.server.lease.MountLeaseTTL())
		}
		resp := encodeHelloResp(HelloResponse{
			MaxFramePayload:  MaxFramePayloadBytes,
			MaxInFlightReqs:  uint32(sess.server.maxInFlightReqs),
			MaxInFlightBytes: uint32(sess.server.maxInFlightBytes),
			LeaseTTLNs:       ttlNs,
		})
		sess.replyOK(hdr.ReqID, OpHello, resp, true)

	case OpMount:
		sess.handleMount(hdr.ReqID, payload)

	case OpRenew:
		sess.handleRenew(hdr.ReqID)

	case OpUnmount:
		sess.handleUnmount(hdr.ReqID)

	default:
		sess.replyErr(hdr.ReqID, hdr.Op, ErrProtocol, true)
	}
}

func (sess *serverSession) handleMount(reqID uint64, payload []byte) {
	req, err := decodeMountReq(payload)
	if err != nil {
		sess.replyErr(reqID, OpMount, err, true)
		return
	}
	if sess.server.lease == nil || sess.server.backendFactory == nil {
		sess.replyErr(reqID, OpMount, fsmodel.ErrInvalid, true)
		return
	}

	sess.stateMu.Lock()
	already := sess.mounted
	sess.stateMu.Unlock()
	if already {
		sess.replyErr(reqID, OpMount, ErrAlreadyMounted, true)
		return
	}

	if sess.server.authenticator == nil || req.Token == "" {
		sess.replyErr(reqID, OpMount, ErrAuthFailed, true)
		return
	}
	grant, authErr := sess.server.authenticator.Authenticate(sess.ctx, req.Token)
	if authErr != nil {
		sess.replyErr(reqID, OpMount, authErr, true)
		return
	}
	if peerErr := AuthorizePeer(grant, sess.peer); peerErr != nil {
		sess.replyErr(reqID, OpMount, peerErr, true)
		return
	}

	eff, err := AuthorizeMount(grant, req, sess.server.now())
	if err != nil {
		sess.replyErr(reqID, OpMount, err, true)
		return
	}

	if sess.server.diskInfo != nil {
		info, getErr := sess.server.diskInfo.GetDisk(sess.ctx, eff.DiskID)
		if getErr != nil {
			sess.replyErr(reqID, OpMount, getErr, true)
			return
		}
		if info.Kind == fsmodel.KindRootFS {
			sess.replyErr(reqID, OpMount, fmt.Errorf(
				"%w: %w: rootfs disk %s cannot be mounted over wschan POSIX channel",
				fsmodel.ErrDiskKindMismatch,
				fsmodel.ErrNotSupported,
				eff.DiskID,
			), true)
			return
		}
	}

	mntRes, err := sess.server.lease.MountBranch(sess.ctx, eff.DiskID, eff.Branch, eff.ReadOnly, eff.Force)
	if err != nil {
		sess.replyErr(reqID, OpMount, err, true)
		return
	}
	mountID, err := uuid.Parse(mntRes.Mount.ID)
	if err != nil {
		sess.replyErr(reqID, OpMount, err, true)
		return
	}
	if mntRes.RootInode.Ino == 0 {
		_ = sess.server.lease.UnmountBranch(context.Background(), eff.DiskID, mountID)
		sess.replyErr(reqID, OpMount, fmt.Errorf(
			"%w: %w: rootfs disk %s cannot be mounted over wschan POSIX channel",
			fsmodel.ErrDiskKindMismatch,
			fsmodel.ErrNotSupported,
			eff.DiskID,
		), true)
		return
	}

	backend := sess.server.backendFactory(eff.DiskID, eff.Branch)
	backend = newGuardedBackend(backend, sess.server.hardening)
	if sess.server.backendDecorator != nil {
		backend = sess.server.backendDecorator(backend)
	}

	sess.stateMu.Lock()
	if sess.mounted {
		sess.stateMu.Unlock()
		_ = sess.server.lease.UnmountBranch(context.Background(), eff.DiskID, mountID)
		sess.replyErr(reqID, OpMount, ErrAlreadyMounted, true)
		return
	}
	sess.mounted = true
	sess.diskID = eff.DiskID
	sess.branch = eff.Branch
	sess.mountID = mountID
	sess.sandboxInstanceUID = eff.SandboxInstanceUID
	sess.writerEpoch = mntRes.Mount.WriterEpoch
	sess.readOnly = eff.ReadOnly
	sess.backend = backend
	sess.stateMu.Unlock()

	respBytes, err := encodeMountResp(mountResp{
		Result:     mntRes,
		LeaseTTLNs: int64(sess.server.lease.MountLeaseTTL()),
	})
	if err != nil {
		sess.replyErr(reqID, OpMount, err, true)
		return
	}
	sess.replyOK(reqID, OpMount, respBytes, true)
}

func (sess *serverSession) handleRenew(reqID uint64) {
	sess.stateMu.RLock()
	mounted := sess.mounted
	unmounted := sess.unmounted
	diskID := sess.diskID
	branch := sess.branch
	mountID := sess.mountID
	readOnly := sess.readOnly
	epoch := sess.writerEpoch
	sess.stateMu.RUnlock()

	if !mounted || unmounted {
		sess.replyErr(reqID, OpRenew, ErrNotMounted, true)
		return
	}
	if sess.fenced.Load() {
		sess.replyErr(reqID, OpRenew, fsmodel.ErrStaleEpoch, true)
		return
	}

	mm, err := sess.server.lease.RenewMount(sess.ctx, diskID, branch, mountID, readOnly, epoch)
	if err != nil {
		if errors.Is(err, fsmodel.ErrStaleEpoch) || errors.Is(err, fsmodel.ErrNotFound) || errors.Is(err, fsmodel.ErrClosed) {
			sess.sendFenceBestEffort(err)
		}
		sess.replyErr(reqID, OpRenew, err, true)
		return
	}
	sess.replyOK(reqID, OpRenew, fsmodel.EncodeMountMeta(mm), true)
}

func (sess *serverSession) handleUnmount(reqID uint64) {
	sess.stateMu.Lock()
	if !sess.mounted {
		sess.stateMu.Unlock()
		sess.replyErr(reqID, OpUnmount, ErrNotMounted, true)
		return
	}
	if sess.unmounted {
		sess.stateMu.Unlock()
		sess.replyOK(reqID, OpUnmount, nil, true)
		return
	}
	diskID := sess.diskID
	mountID := sess.mountID
	readOnly := sess.readOnly
	backend := sess.backend
	epoch := sess.writerEpoch
	sess.unmounted = true
	sess.stateMu.Unlock()

	var syncErr error
	if !readOnly && !sess.fenced.Load() && backend != nil {
		syncCtx := sess.ctx
		if epoch != 0 {
			syncCtx = fsmodel.WithWriterEpoch(syncCtx, epoch)
		}
		syncErr = backend.Sync(syncCtx)
		if errors.Is(syncErr, fsmodel.ErrClosed) || errors.Is(syncErr, fsmodel.ErrStaleEpoch) {
			syncErr = nil
		}
	}

	releaseErr := sess.server.lease.UnmountBranch(sess.ctx, diskID, mountID)
	if errors.Is(releaseErr, fsmodel.ErrNotFound) || errors.Is(releaseErr, fsmodel.ErrClosed) {
		releaseErr = nil
	}
	if err := errors.Join(syncErr, releaseErr); err != nil {
		sess.replyErr(reqID, OpUnmount, err, true)
		return
	}
	sess.replyOK(reqID, OpUnmount, nil, true)
}

func (sess *serverSession) sessionBackend() (backend vfs.Backend, readOnly bool, epoch uint64, err error) {
	sess.stateMu.RLock()
	mounted := sess.mounted
	unmounted := sess.unmounted
	readOnly = sess.readOnly
	epoch = sess.writerEpoch
	backend = sess.backend
	sess.stateMu.RUnlock()

	if !mounted || unmounted || backend == nil {
		return nil, false, 0, ErrNotMounted
	}
	if sess.fenced.Load() {
		return nil, readOnly, epoch, fsmodel.ErrStaleEpoch
	}
	return backend, readOnly, epoch, nil
}

func (sess *serverSession) handleData(hdr FrameHeader, payload []byte) {
	backend, readOnly, epoch, err := sess.sessionBackend()
	if err != nil {
		sess.replyErr(hdr.ReqID, hdr.Op, err, false)
		return
	}
	ctx := sess.ctx
	if !readOnly && epoch != 0 {
		ctx = fsmodel.WithWriterEpoch(ctx, epoch)
	}

	resp, release, opErr := sess.dispatchPOSIX(ctx, backend, readOnly, hdr.Op, payload)
	if opErr != nil {
		if release != nil {
			release()
		}
		if errors.Is(opErr, fsmodel.ErrStaleEpoch) {
			sess.sendFenceBestEffort(opErr)
		}
		sess.replyErr(hdr.ReqID, hdr.Op, opErr, false)
		return
	}
	sess.replyOKWithRelease(hdr.ReqID, hdr.Op, resp, false, release)
}

func isMutatingPOSIXOp(op uint8) bool {
	switch op {
	case OpSetAttr, OpCreate, OpCreateTmpfile, OpMkdir, OpMknod,
		OpSymlink, OpLink, OpUnlink, OpRmdir, OpRename,
		OpWrite, OpFsync, OpFsyncDir, OpFallocate,
		OpSetXattr, OpRemoveXattr, OpPurgeOrphanInode, OpSync:
		return true
	default:
		return false
	}
}

func (sess *serverSession) dispatchPOSIX(ctx context.Context, backend vfs.Backend, readOnly bool, op uint8, payload []byte) (resp []byte, release func(), err error) {
	if readOnly && isMutatingPOSIXOp(op) {
		return nil, nil, fsmodel.ErrPerm
	}

	if op == OpRead {
		ino, offset, size, decErr := decodeReadReq(payload)
		if decErr != nil {
			return nil, nil, decErr
		}
		if size == 0 {
			return nil, nil, nil
		}
		pb := getPooledBuf(size)
		data, readErr := backend.ReadInto(ctx, ino, offset, size, pb.data)
		if readErr != nil {
			pb.release()
			return nil, nil, readErr
		}
		return data, pb.release, nil
	}

	resp, err = sess.dispatchPOSIXSimple(ctx, backend, op, payload)
	return resp, nil, err
}

func (sess *serverSession) dispatchPOSIXSimple(ctx context.Context, backend vfs.Backend, op uint8, payload []byte) ([]byte, error) {
	switch op {
	case OpLookup:
		parentIno, name, err := decodeLookupReq(payload)
		if err != nil {
			return nil, err
		}
		ent, inode, err := backend.Lookup(ctx, parentIno, name)
		if err != nil {
			return nil, err
		}
		return encodeLookupResp(ent, inode)

	case OpGetAttr:
		ino, err := decodeInoReq(payload)
		if err != nil {
			return nil, err
		}
		inode, err := backend.GetAttr(ctx, ino)
		if err != nil {
			return nil, err
		}
		return fsmodel.EncodeInode(inode)

	case OpSetAttr:
		ino, req, err := decodeSetAttrReq(payload)
		if err != nil {
			return nil, err
		}
		inode, err := backend.SetAttr(ctx, ino, req)
		if err != nil {
			return nil, err
		}
		return fsmodel.EncodeInode(inode)

	case OpCreate:
		req, err := decodeCreateReq(payload)
		if err != nil {
			return nil, err
		}
		inode, err := backend.Create(ctx, req.parentIno, req.name, req.mode, req.uid, req.gid)
		if err != nil {
			return nil, err
		}
		return fsmodel.EncodeInode(inode)

	case OpCreateTmpfile:
		req, err := decodeCreateTmpfileReq(payload)
		if err != nil {
			return nil, err
		}
		inode, err := backend.CreateTmpfile(ctx, req.parentIno, req.mode, req.uid, req.gid, req.exclusive)
		if err != nil {
			return nil, err
		}
		return fsmodel.EncodeInode(inode)

	case OpMkdir:
		req, err := decodeCreateReq(payload)
		if err != nil {
			return nil, err
		}
		inode, err := backend.Mkdir(ctx, req.parentIno, req.name, req.mode, req.uid, req.gid)
		if err != nil {
			return nil, err
		}
		return fsmodel.EncodeInode(inode)

	case OpMknod:
		req, err := decodeMknodReq(payload)
		if err != nil {
			return nil, err
		}
		inode, err := backend.Mknod(ctx, req.parentIno, req.name, req.mode, req.uid, req.gid, req.rdev)
		if err != nil {
			return nil, err
		}
		return fsmodel.EncodeInode(inode)

	case OpSymlink:
		req, err := decodeSymlinkReq(payload)
		if err != nil {
			return nil, err
		}
		inode, err := backend.Symlink(ctx, req.parentIno, req.name, req.target, req.uid, req.gid)
		if err != nil {
			return nil, err
		}
		return fsmodel.EncodeInode(inode)

	case OpReadlink:
		ino, err := decodeInoReq(payload)
		if err != nil {
			return nil, err
		}
		return backend.Readlink(ctx, ino)

	case OpLink:
		ino, newParentIno, newName, err := decodeLinkReq(payload)
		if err != nil {
			return nil, err
		}
		inode, err := backend.Link(ctx, ino, newParentIno, newName)
		if err != nil {
			return nil, err
		}
		return fsmodel.EncodeInode(inode)

	case OpUnlink:
		parentIno, name, openInClient, err := decodeUnlinkReq(payload)
		if err != nil {
			return nil, err
		}
		return nil, backend.Unlink(ctx, parentIno, name, openInClient)

	case OpRmdir:
		parentIno, name, err := decodeLookupReq(payload)
		if err != nil {
			return nil, err
		}
		return nil, backend.Rmdir(ctx, parentIno, name)

	case OpRename:
		req, err := decodeRenameReq(payload)
		if err != nil {
			return nil, err
		}
		return nil, backend.Rename(ctx, req)

	case OpWrite:
		ino, offset, opts, data, err := decodeWriteReq(payload)
		if err != nil {
			return nil, err
		}
		n, inode, err := backend.WriteWithOptions(ctx, ino, offset, data, opts)
		if err != nil {
			return nil, err
		}
		return encodeWriteResp(n, inode)

	case OpFsync:
		ino, err := decodeInoReq(payload)
		if err != nil {
			return nil, err
		}
		return nil, backend.Fsync(ctx, ino)

	case OpFsyncDir:
		ino, err := decodeInoReq(payload)
		if err != nil {
			return nil, err
		}
		return nil, backend.FsyncDir(ctx, ino)

	case OpFallocate:
		ino, offset, length, mode, err := decodeFallocateReq(payload)
		if err != nil {
			return nil, err
		}
		return nil, backend.Fallocate(ctx, ino, offset, length, mode)

	case OpReadDirPlusAfter:
		parentIno, startAfter, limit, err := decodeReadDirPlusAfterReq(payload)
		if err != nil {
			return nil, err
		}
		entries, err := backend.ReadDirPlusAfter(ctx, parentIno, startAfter, limit)
		if err != nil {
			return nil, err
		}
		return encodeDirEntryPlusList(entries)

	case OpStatFS:
		if len(payload) != 0 {
			return nil, ErrProtocol
		}
		res, err := backend.StatFS(ctx)
		if err != nil {
			return nil, err
		}
		return encodeStatFSResp(res), nil

	case OpGetXattr:
		ino, name, err := decodeLookupReq(payload)
		if err != nil {
			return nil, err
		}
		return backend.GetXattr(ctx, ino, name)

	case OpListXattr:
		ino, err := decodeInoReq(payload)
		if err != nil {
			return nil, err
		}
		names, err := backend.ListXattr(ctx, ino)
		if err != nil {
			return nil, err
		}
		return encodeStringList(names), nil

	case OpSetXattr:
		ino, name, value, flags, err := decodeSetXattrReq(payload)
		if err != nil {
			return nil, err
		}
		return nil, backend.SetXattr(ctx, ino, name, value, flags)

	case OpRemoveXattr:
		ino, name, err := decodeLookupReq(payload)
		if err != nil {
			return nil, err
		}
		return nil, backend.RemoveXattr(ctx, ino, name)

	case OpPurgeOrphanInode:
		ino, err := decodeInoReq(payload)
		if err != nil {
			return nil, err
		}
		return nil, backend.PurgeOrphanInode(ctx, ino)

	case OpSync:
		if len(payload) != 0 {
			return nil, ErrProtocol
		}
		return nil, backend.Sync(ctx)

	case OpBranchInfo:
		if len(payload) != 0 {
			return nil, ErrProtocol
		}
		bm, err := backend.BranchInfo(ctx)
		if err != nil {
			return nil, err
		}
		return fsmodel.EncodeBranchMeta(bm), nil

	default:
		return nil, ErrProtocol
	}
}
