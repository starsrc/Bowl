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
		quiesceResume:  make(chan struct{}),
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

func (s *Server) SessionPinnedOpenInos(diskID uuid.UUID, branch string) []uint64 {
	if branch == "" {
		branch = fsmodel.DefaultBranchName
	}
	s.mu.Lock()
	active := make([]*serverSession, 0, len(s.sessions))
	for sess := range s.sessions {
		active = append(active, sess)
	}
	s.mu.Unlock()

	var merged []uint64
	for _, sess := range active {
		sess.stateMu.RLock()
		match := sess.mounted && !sess.unmounted && sess.diskID == diskID && sess.branch == branch
		sess.stateMu.RUnlock()
		if !match {
			continue
		}
		merged = append(merged, sess.getPinnedOpenInos()...)
	}
	return normalizeInodes(merged)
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

	quiesceOpMu    sync.Mutex
	quiesceMu      sync.Mutex
	quiescing      bool
	quiesced       bool
	activeDataOps  int
	quiesceResume  chan struct{}
	quiesceDrain   chan struct{}
	pinnedOpenInos []uint64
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

func (sess *serverSession) sendFenceAndAbort(cause error) {
	sess.fenced.Store(true)
	flushed := make(chan struct{})
	err := sess.writer.enqueue(FrameHeader{
		Op:    OpFence,
		Flags: FlagError,
		ReqID: 0,
	}, [][]byte{encodeErrorPayload(cause)}, true, func() {
		close(flushed)
	})
	if err == nil {
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-flushed:
			timer.Stop()
		case <-timer.C:
		}
	}
	sess.abort()
}

func (sess *serverSession) enterDataOp() bool {
	for {
		sess.quiesceMu.Lock()
		if !sess.quiescing && !sess.quiesced {
			sess.activeDataOps++
			sess.quiesceMu.Unlock()
			return true
		}
		waitCh := sess.quiesceResume
		sess.quiesceMu.Unlock()

		select {
		case <-waitCh:
		case <-sess.ctx.Done():
			return false
		}
	}
}

func (sess *serverSession) leaveDataOp() {
	sess.quiesceMu.Lock()
	if sess.activeDataOps > 0 {
		sess.activeDataOps--
	}
	if sess.activeDataOps == 0 && sess.quiesceDrain != nil {
		close(sess.quiesceDrain)
		sess.quiesceDrain = nil
	}
	sess.quiesceMu.Unlock()
}

func (sess *serverSession) enterQuiesce(ctx context.Context, pinned []uint64) error {
	sess.quiesceOpMu.Lock()
	defer sess.quiesceOpMu.Unlock()

	sess.quiesceMu.Lock()
	if sess.quiesced {
		sess.pinnedOpenInos = normalizeInodes(pinned)
		sess.quiesceMu.Unlock()
		return nil
	}
	sess.quiescing = true
	if sess.activeDataOps == 0 {
		sess.quiesced = true
		sess.quiescing = false
		sess.pinnedOpenInos = normalizeInodes(pinned)
		sess.quiesceMu.Unlock()
		return nil
	}
	if sess.quiesceDrain == nil {
		sess.quiesceDrain = make(chan struct{})
	}
	waitCh := sess.quiesceDrain
	sess.quiesceMu.Unlock()

	select {
	case <-waitCh:
		sess.quiesceMu.Lock()
		sess.quiesced = true
		sess.quiescing = false
		sess.pinnedOpenInos = normalizeInodes(pinned)
		sess.quiesceMu.Unlock()
		return nil
	case <-ctx.Done():
		sess.quiesceMu.Lock()
		if !sess.quiesced {
			sess.quiescing = false
			sess.quiesceDrain = nil
			close(sess.quiesceResume)
			sess.quiesceResume = make(chan struct{})
		}
		sess.quiesceMu.Unlock()
		return ctx.Err()
	}
}

func (sess *serverSession) leaveQuiesce() {
	sess.quiesceOpMu.Lock()
	defer sess.quiesceOpMu.Unlock()

	sess.quiesceMu.Lock()
	sess.pinnedOpenInos = nil
	if !sess.quiesced && !sess.quiescing {
		sess.quiesceMu.Unlock()
		return
	}
	sess.quiesced = false
	sess.quiescing = false
	sess.quiesceDrain = nil
	close(sess.quiesceResume)
	sess.quiesceResume = make(chan struct{})
	sess.quiesceMu.Unlock()
}

func (sess *serverSession) drainDataOpsForSwap(ctx context.Context) (wasQuiesced bool, err error) {
	sess.quiesceOpMu.Lock()
	sess.quiesceMu.Lock()
	if sess.quiesced {
		sess.quiesceMu.Unlock()
		return true, nil
	}
	sess.quiescing = true
	if sess.activeDataOps == 0 {
		sess.quiesceMu.Unlock()
		return false, nil
	}
	if sess.quiesceDrain == nil {
		sess.quiesceDrain = make(chan struct{})
	}
	waitCh := sess.quiesceDrain
	sess.quiesceMu.Unlock()

	select {
	case <-waitCh:
		return false, nil
	case <-ctx.Done():
		sess.quiesceMu.Lock()
		sess.quiescing = false
		sess.quiesceDrain = nil
		close(sess.quiesceResume)
		sess.quiesceResume = make(chan struct{})
		sess.quiesceMu.Unlock()
		sess.quiesceOpMu.Unlock()
		return false, ctx.Err()
	}
}

func (sess *serverSession) finishSwapDrain(wasQuiesced bool) {
	if !wasQuiesced {
		sess.quiesceMu.Lock()
		sess.quiescing = false
		sess.quiesceDrain = nil
		close(sess.quiesceResume)
		sess.quiesceResume = make(chan struct{})
		sess.quiesceMu.Unlock()
	}
	sess.quiesceOpMu.Unlock()
}

func (sess *serverSession) getPinnedOpenInos() []uint64 {
	sess.quiesceMu.Lock()
	out := append([]uint64(nil), sess.pinnedOpenInos...)
	sess.quiesceMu.Unlock()
	return out
}

func (sess *serverSession) setPinnedOpenInos(inos []uint64) {
	sess.quiesceMu.Lock()
	sess.pinnedOpenInos = normalizeInodes(inos)
	sess.quiesceMu.Unlock()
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

	case OpQuiesce:
		sess.handleQuiesce(hdr.ReqID, payload)

	case OpRebindBranch:
		sess.handleRebindBranch(hdr.ReqID, payload)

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

func (sess *serverSession) handleQuiesce(reqID uint64, payload []byte) {
	req, err := decodeQuiesceReq(payload)
	if err != nil {
		sess.replyErr(reqID, OpQuiesce, err, true)
		return
	}

	sess.stateMu.RLock()
	mounted := sess.mounted
	unmounted := sess.unmounted
	branch := sess.branch
	epoch := sess.writerEpoch
	sess.stateMu.RUnlock()

	if !mounted || unmounted {
		sess.replyErr(reqID, OpQuiesce, ErrNotMounted, true)
		return
	}
	if sess.fenced.Load() {
		sess.replyErr(reqID, OpQuiesce, fsmodel.ErrStaleEpoch, true)
		return
	}

	if req.Quiesce {
		if qErr := sess.enterQuiesce(sess.ctx, req.PinnedOpenInos); qErr != nil {
			sess.replyErr(reqID, OpQuiesce, qErr, true)
			return
		}
		resp := QuiesceResponse{
			Quiesced:       true,
			Branch:         branch,
			WriterEpoch:    epoch,
			PinnedOpenInos: sess.getPinnedOpenInos(),
		}
		sess.replyOK(reqID, OpQuiesce, encodeQuiesceResp(resp), true)
		return
	}

	sess.leaveQuiesce()
	resp := QuiesceResponse{
		Quiesced:    false,
		Branch:      branch,
		WriterEpoch: epoch,
	}
	sess.replyOK(reqID, OpQuiesce, encodeQuiesceResp(resp), true)
}

func (sess *serverSession) handleRebindBranch(reqID uint64, payload []byte) {
	req, err := decodeRebindBranchReq(payload)
	if err != nil {
		sess.replyErr(reqID, OpRebindBranch, err, true)
		return
	}
	if sess.server.lease == nil || sess.server.backendFactory == nil {
		sess.replyErr(reqID, OpRebindBranch, fsmodel.ErrInvalid, true)
		return
	}
	if sess.server.authenticator == nil || req.Token == "" {
		sess.replyErr(reqID, OpRebindBranch, ErrAuthFailed, true)
		return
	}

	grant, authErr := sess.server.authenticator.Authenticate(sess.ctx, req.Token)
	if authErr != nil {
		sess.replyErr(reqID, OpRebindBranch, authErr, true)
		return
	}
	if peerErr := AuthorizePeer(grant, sess.peer); peerErr != nil {
		sess.replyErr(reqID, OpRebindBranch, peerErr, true)
		return
	}

	eff, err := AuthorizeRebind(grant, req, sess.server.now())
	if err != nil {
		sess.replyErr(reqID, OpRebindBranch, err, true)
		return
	}

	sess.stateMu.RLock()
	wasMounted := sess.mounted
	wasUnmounted := sess.unmounted
	curDiskID := sess.diskID
	curSandbox := sess.sandboxInstanceUID
	sess.stateMu.RUnlock()

	if wasMounted {
		if wasUnmounted {
			sess.replyErr(reqID, OpRebindBranch, ErrNotMounted, true)
			return
		}
		if sess.fenced.Load() {
			sess.replyErr(reqID, OpRebindBranch, fsmodel.ErrStaleEpoch, true)
			return
		}
		if curDiskID != eff.DiskID {
			sess.replyErr(reqID, OpRebindBranch, ErrAuthDenied, true)
			return
		}
		if curSandbox != uuid.Nil && curSandbox != eff.SandboxInstanceUID {
			sess.replyErr(reqID, OpRebindBranch, ErrAuthDenied, true)
			return
		}
	}

	if sess.server.diskInfo != nil {
		info, getErr := sess.server.diskInfo.GetDisk(sess.ctx, eff.DiskID)
		if getErr != nil {
			sess.replyErr(reqID, OpRebindBranch, getErr, true)
			return
		}
		if info.Kind == fsmodel.KindRootFS {
			sess.replyErr(reqID, OpRebindBranch, fmt.Errorf(
				"%w: %w: rootfs disk %s cannot be mounted over wschan POSIX channel",
				fsmodel.ErrDiskKindMismatch,
				fsmodel.ErrNotSupported,
				eff.DiskID,
			), true)
			return
		}
	}

	if !eff.ReadOnly {
		if conflictErr := sess.server.checkRebindConflicts(sess, eff.DiskID, eff.Branch, eff.SandboxInstanceUID); conflictErr != nil {
			sess.replyErr(reqID, OpRebindBranch, conflictErr, true)
			return
		}
	}

	var mntRes fsmodel.MountBranchResult
	if reattacher, ok := sess.server.lease.(vfs.LeaseReattacher); ok {
		mntRes, err = reattacher.ReattachBranch(sess.ctx, eff.DiskID, eff.Branch, eff.ReadOnly, eff.WriterEpoch)
	} else {
		mntRes, err = sess.server.lease.MountBranch(sess.ctx, eff.DiskID, eff.Branch, eff.ReadOnly, true)
	}
	if err != nil {
		sess.replyErr(reqID, OpRebindBranch, err, true)
		return
	}
	mountID, err := uuid.Parse(mntRes.Mount.ID)
	if err != nil {
		sess.replyErr(reqID, OpRebindBranch, err, true)
		return
	}
	if mntRes.RootInode.Ino == 0 {
		_ = sess.server.lease.UnmountBranch(context.Background(), eff.DiskID, mountID)
		sess.replyErr(reqID, OpRebindBranch, fmt.Errorf(
			"%w: %w: rootfs disk %s cannot be mounted over wschan POSIX channel",
			fsmodel.ErrDiskKindMismatch,
			fsmodel.ErrNotSupported,
			eff.DiskID,
		), true)
		return
	}

	if !eff.ReadOnly {
		sess.server.fencePriorBranchSessions(sess, eff.DiskID, eff.Branch)
	}

	backend := sess.server.backendFactory(eff.DiskID, eff.Branch)
	backend = newGuardedBackend(backend, sess.server.hardening)
	if sess.server.backendDecorator != nil {
		backend = sess.server.backendDecorator(backend)
	}

	wasQuiesced, drainErr := sess.drainDataOpsForSwap(sess.ctx)
	if drainErr != nil {
		_ = sess.server.lease.UnmountBranch(context.Background(), eff.DiskID, mountID)
		sess.replyErr(reqID, OpRebindBranch, drainErr, true)
		return
	}

	sess.stateMu.Lock()
	oldMounted := sess.mounted && !sess.unmounted
	oldDiskID := sess.diskID
	oldBranch := sess.branch
	oldMountID := sess.mountID

	sess.mounted = true
	sess.unmounted = false
	sess.diskID = eff.DiskID
	sess.branch = eff.Branch
	sess.mountID = mountID
	sess.sandboxInstanceUID = eff.SandboxInstanceUID
	sess.writerEpoch = mntRes.Mount.WriterEpoch
	sess.readOnly = eff.ReadOnly
	sess.backend = backend
	sess.stateMu.Unlock()

	if len(req.PinnedOpenInos) > 0 {
		sess.setPinnedOpenInos(req.PinnedOpenInos)
	}
	sess.finishSwapDrain(wasQuiesced)

	if oldMounted && oldBranch != eff.Branch && oldMountID != uuid.Nil {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = sess.server.lease.UnmountBranch(releaseCtx, oldDiskID, oldMountID)
		cancel()
	}

	respBytes, err := encodeMountResp(mountResp{
		Result:     mntRes,
		LeaseTTLNs: int64(sess.server.lease.MountLeaseTTL()),
	})
	if err != nil {
		sess.replyErr(reqID, OpRebindBranch, err, true)
		return
	}
	sess.replyOK(reqID, OpRebindBranch, respBytes, true)
}

func (s *Server) checkRebindConflicts(self *serverSession, diskID uuid.UUID, branch string, sandboxUID uuid.UUID) error {
	s.mu.Lock()
	active := make([]*serverSession, 0, len(s.sessions))
	for other := range s.sessions {
		if other != self {
			active = append(active, other)
		}
	}
	s.mu.Unlock()

	for _, other := range active {
		other.stateMu.RLock()
		match := other.mounted && !other.unmounted && !other.readOnly && other.diskID == diskID && other.branch == branch
		otherSandbox := other.sandboxInstanceUID
		other.stateMu.RUnlock()
		if !match {
			continue
		}
		if otherSandbox != uuid.Nil && otherSandbox != sandboxUID {
			return ErrAuthDenied
		}
	}
	return nil
}

func (s *Server) fencePriorBranchSessions(self *serverSession, diskID uuid.UUID, branch string) {
	s.mu.Lock()
	active := make([]*serverSession, 0, len(s.sessions))
	for other := range s.sessions {
		if other != self {
			active = append(active, other)
		}
	}
	s.mu.Unlock()

	for _, other := range active {
		other.stateMu.Lock()
		match := other.mounted && !other.unmounted && !other.readOnly && other.diskID == diskID && other.branch == branch
		if match {
			other.unmounted = true
		}
		other.stateMu.Unlock()
		if match {
			other.sendFenceAndAbort(fsmodel.ErrStaleEpoch)
		}
	}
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
	if !sess.enterDataOp() {
		sess.replyErr(hdr.ReqID, hdr.Op, ErrSessionClosed, false)
		return
	}
	defer sess.leaveDataOp()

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
