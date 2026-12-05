package wschan

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/fsmodel"
	"github.com/starsrc/bowl/internal/vfs"
)

type ClientOptions struct {
	MaxInFlightRequests int
	MaxInFlightBytes    int
	ReadTimeout         time.Duration
	WriteTimeout        time.Duration
	ReconnectTimeout    time.Duration
	OnFence             func(error)
	OnDisconnect        func(error)
	OnReconnect         func(fsmodel.MountBranchResult)
	SessionState        *vfs.SessionStateOwner
	Token               string
	DialConfig          DialConfig
}

type ReconnectParams struct {
	Endpoint           string
	Conn               net.Conn
	DialConfig         *DialConfig
	DiskID             uuid.UUID
	Branch             string
	ReadOnly           bool
	Token              string
	SandboxInstanceUID uuid.UUID
	WriterEpoch        uint64
	PinnedOpenInos     []uint64
}

type callResult struct {
	hdr FrameHeader
	buf pooledBuf
	err error
}

type clientTransport struct {
	conn         net.Conn
	writer       *priorityWriter
	readTimeout  time.Duration
	onDrop       func(*clientTransport, error)
	onFatalFence func(*clientTransport, error)

	pendingMu sync.Mutex
	pending   map[uint64]chan callResult
	closed    bool
	closeErr  error

	notifyOnce sync.Once
	closeOnce  sync.Once
	readDone   chan struct{}
}

func newClientTransport(
	conn net.Conn,
	readTimeout time.Duration,
	writeTimeout time.Duration,
	onDrop func(*clientTransport, error),
	onFatalFence func(*clientTransport, error),
) *clientTransport {
	tr := &clientTransport{
		conn:         conn,
		readTimeout:  readTimeout,
		onDrop:       onDrop,
		onFatalFence: onFatalFence,
		pending:      make(map[uint64]chan callResult),
		readDone:     make(chan struct{}),
	}
	tr.writer = newPriorityWriter(conn, writeTimeout, func(error) {
		tr.failAndNotifyDrop(ErrSessionClosed)
	})
	go tr.readLoop()
	return tr
}

func (tr *clientTransport) isClosed() bool {
	tr.pendingMu.Lock()
	closed := tr.closed
	tr.pendingMu.Unlock()
	return closed
}

func (tr *clientTransport) failPending(err error) {
	if err == nil {
		err = ErrSessionClosed
	}
	tr.pendingMu.Lock()
	if !tr.closed {
		tr.closed = true
		tr.closeErr = err
	}
	for id, ch := range tr.pending {
		ch <- callResult{err: tr.closeErr}
		delete(tr.pending, id)
	}
	tr.pendingMu.Unlock()
}

func (tr *clientTransport) failAndNotifyDrop(cause error) {
	tr.failPending(ErrSessionClosed)
	tr.notifyOnce.Do(func() {
		if tr.onDrop != nil {
			tr.onDrop(tr, cause)
		}
	})
}

func (tr *clientTransport) failAndNotifyFatal(cause error) {
	if cause == nil {
		cause = ErrSessionClosed
	}
	tr.notifyOnce.Do(func() {
		if tr.onFatalFence != nil {
			tr.onFatalFence(tr, cause)
		}
	})
	tr.failPending(cause)
}

func (tr *clientTransport) close(cause error) error {
	var closeErr error
	tr.closeOnce.Do(func() {
		tr.failPending(cause)
		closeErr = tr.conn.Close()
		tr.writer.close()
		<-tr.readDone
	})
	return closeErr
}

func (tr *clientTransport) readLoop() {
	defer close(tr.readDone)
	for {
		hdr, err := readFrameHeader(tr.conn)
		if err != nil {
			tr.failAndNotifyDrop(ErrSessionClosed)
			return
		}
		pb, err := readFramePayload(tr.conn, hdr.PayloadLen, tr.readTimeout)
		if err != nil {
			tr.failAndNotifyDrop(ErrSessionClosed)
			return
		}
		if hdr.Op == OpFence {
			fenceCause := decodeErrorPayload(pb.data)
			pb.release()
			if errors.Is(fenceCause, ErrServerClosed) || errors.Is(fenceCause, ErrSessionClosed) {
				tr.failAndNotifyDrop(fenceCause)
				return
			}
			tr.failAndNotifyFatal(fenceCause)
			return
		}
		tr.pendingMu.Lock()
		ch, ok := tr.pending[hdr.ReqID]
		if ok {
			delete(tr.pending, hdr.ReqID)
		}
		tr.pendingMu.Unlock()
		if !ok {
			pb.release()
			continue
		}
		ch <- callResult{hdr: hdr, buf: pb}
	}
}

func (tr *clientTransport) send(
	ctx context.Context,
	reqID uint64,
	op uint8,
	segs [][]byte,
	highPri bool,
	fenceCh <-chan struct{},
) (pooledBuf, bool, error) {
	resCh := make(chan callResult, 1)

	tr.pendingMu.Lock()
	if tr.closed {
		err := tr.closeErr
		tr.pendingMu.Unlock()
		if err == nil {
			err = ErrSessionClosed
		}
		return pooledBuf{}, false, err
	}
	tr.pending[reqID] = resCh
	tr.pendingMu.Unlock()

	writeDone := make(chan struct{})
	enqErr := tr.writer.enqueue(FrameHeader{
		Op:    op,
		ReqID: reqID,
	}, segs, highPri, func() {
		close(writeDone)
	})
	if enqErr != nil {
		tr.pendingMu.Lock()
		delete(tr.pending, reqID)
		tr.pendingMu.Unlock()
		return pooledBuf{}, false, enqErr
	}

	select {
	case res := <-resCh:
		<-writeDone
		if res.err != nil {
			res.buf.release()
			return pooledBuf{}, true, res.err
		}
		if res.hdr.Flags&FlagError != 0 {
			remoteErr := decodeErrorPayload(res.buf.data)
			res.buf.release()
			return pooledBuf{}, true, remoteErr
		}
		return res.buf, true, nil
	case <-fenceCh:
		<-writeDone
		tr.pendingMu.Lock()
		delete(tr.pending, reqID)
		tr.pendingMu.Unlock()
		select {
		case res := <-resCh:
			res.buf.release()
		default:
		}
		return pooledBuf{}, true, ErrSessionClosed
	case <-ctx.Done():
		<-writeDone
		tr.pendingMu.Lock()
		delete(tr.pending, reqID)
		tr.pendingMu.Unlock()
		select {
		case res := <-resCh:
			res.buf.release()
		default:
		}
		return pooledBuf{}, true, ctx.Err()
	}
}

type Client struct {
	dataLimiter      *flowLimiter
	readTimeout      time.Duration
	writeTimeout     time.Duration
	reconnectTimeout time.Duration
	dialConfig       DialConfig
	onFence          func(error)
	onDisconnect     func(error)
	onReconnect      func(fsmodel.MountBranchResult)
	session          *vfs.SessionStateOwner

	nextReqID atomic.Uint64

	reconnectOpMu sync.Mutex

	connMu       sync.Mutex
	transport    *clientTransport
	reconnecting bool
	reconnectGen uint64
	reconnectCh  chan struct{}
	graceTimer   *time.Timer
	closed       bool
	token        string

	fenced    atomic.Bool
	fenceCh   chan struct{}
	fenceOnce sync.Once
	fenceMu   sync.Mutex
	fenceErr  error

	mountMu  sync.RWMutex
	mounted  bool
	mountRes fsmodel.MountBranchResult
	leaseTTL time.Duration

	closeOnce sync.Once
}

var (
	_ vfs.Backend     = (*Client)(nil)
	_ vfs.LeaseClient = (*Client)(nil)
)

func Dial(ctx context.Context, addr string, opts ClientOptions) (*Client, Endpoint, error) {
	conn, ep, err := DialConn(ctx, addr, opts.DialConfig)
	if err != nil {
		return nil, Endpoint{}, err
	}
	return NewClient(conn, opts), ep, nil
}

func NewClient(conn net.Conn, opts ClientOptions) *Client {
	readTimeout := opts.ReadTimeout
	if readTimeout <= 0 {
		readTimeout = DefaultReadTimeout
	}
	session := opts.SessionState
	if session == nil {
		session = vfs.NewSessionStateOwner(fsmodel.DefaultBranchName, 0, uuid.Nil)
	}
	c := &Client{
		dataLimiter:      newFlowLimiter(opts.MaxInFlightRequests, opts.MaxInFlightBytes),
		readTimeout:      readTimeout,
		writeTimeout:     opts.WriteTimeout,
		reconnectTimeout: opts.ReconnectTimeout,
		dialConfig:       opts.DialConfig,
		onFence:          opts.OnFence,
		onDisconnect:     opts.OnDisconnect,
		onReconnect:      opts.OnReconnect,
		session:          session,
		reconnectCh:      make(chan struct{}),
		token:            opts.Token,
		fenceCh:          make(chan struct{}),
	}
	c.transport = newClientTransport(conn, readTimeout, opts.WriteTimeout, c.handleTransportDrop, c.handleTransportFatal)
	return c
}

func (c *Client) handleTransportDrop(tr *clientTransport, cause error) {
	c.connMu.Lock()
	if c.transport != tr || c.closed || c.IsFenced() {
		c.connMu.Unlock()
		return
	}
	if c.reconnectTimeout <= 0 {
		c.connMu.Unlock()
		c.fence(cause)
		return
	}
	c.transport = nil
	c.reconnecting = true
	c.reconnectGen++
	gen := c.reconnectGen
	if c.graceTimer != nil {
		c.graceTimer.Stop()
	}
	c.graceTimer = time.AfterFunc(c.reconnectTimeout, func() {
		c.onReconnectGraceExpired(gen, cause)
	})
	c.connMu.Unlock()

	go func() {
		_ = tr.close(ErrSessionClosed)
	}()
	if c.onDisconnect != nil {
		go c.onDisconnect(cause)
	}
}

func (c *Client) handleTransportFatal(tr *clientTransport, cause error) {
	c.connMu.Lock()
	if c.transport != tr {
		c.connMu.Unlock()
		return
	}
	c.connMu.Unlock()
	c.fence(cause)
}

func (c *Client) onReconnectGraceExpired(gen uint64, cause error) {
	c.connMu.Lock()
	expired := c.reconnecting && c.reconnectGen == gen && !c.closed
	if expired {
		c.reconnecting = false
		c.graceTimer = nil
	}
	c.connMu.Unlock()
	if expired {
		fenceErr := ErrSessionClosed
		if cause != nil && !errors.Is(cause, ErrSessionClosed) {
			fenceErr = fmt.Errorf("%w: %w", ErrSessionClosed, cause)
		}
		c.fence(fenceErr)
	}
}

func (c *Client) fence(err error) {
	if err == nil {
		err = ErrSessionClosed
	}
	c.fenceOnce.Do(func() {
		c.fenceMu.Lock()
		c.fenceErr = err
		c.fenceMu.Unlock()
		c.fenced.Store(true)
		close(c.fenceCh)
		c.dataLimiter.close()

		c.connMu.Lock()
		c.reconnecting = false
		if c.graceTimer != nil {
			c.graceTimer.Stop()
			c.graceTimer = nil
		}
		tr := c.transport
		close(c.reconnectCh)
		c.reconnectCh = make(chan struct{})
		c.connMu.Unlock()

		if tr != nil {
			tr.failPending(err)
		}

		if c.onFence != nil {
			go c.onFence(err)
		}
	})
}

func (c *Client) effectiveErr() error {
	c.fenceMu.Lock()
	err := c.fenceErr
	c.fenceMu.Unlock()
	if err != nil {
		return err
	}
	return ErrSessionClosed
}

func (c *Client) IsFenced() bool {
	return c.fenced.Load()
}

func (c *Client) Fenced() <-chan struct{} {
	return c.fenceCh
}

func (c *Client) IsReconnecting() bool {
	c.connMu.Lock()
	r := c.reconnecting && !c.IsFenced() && !c.closed
	c.connMu.Unlock()
	return r
}

func (c *Client) SessionState() vfs.SessionState {
	return c.session.Load()
}

func (c *Client) Close() error {
	var closeErr error
	c.closeOnce.Do(func() {
		c.connMu.Lock()
		c.closed = true
		c.reconnecting = false
		if c.graceTimer != nil {
			c.graceTimer.Stop()
			c.graceTimer = nil
		}
		tr := c.transport
		c.transport = nil
		c.connMu.Unlock()

		c.fence(ErrSessionClosed)
		if tr != nil {
			closeErr = tr.close(ErrSessionClosed)
		}
	})
	return closeErr
}

func (c *Client) acquireTransport(ctx context.Context) (*clientTransport, error) {
	for {
		c.connMu.Lock()
		if c.IsFenced() || c.closed {
			c.connMu.Unlock()
			return nil, c.effectiveErr()
		}
		if c.transport != nil {
			tr := c.transport
			c.connMu.Unlock()
			return tr, nil
		}
		if !c.reconnecting {
			c.connMu.Unlock()
			return nil, c.effectiveErr()
		}
		waitCh := c.reconnectCh
		c.connMu.Unlock()

		select {
		case <-waitCh:
		case <-c.fenceCh:
			return nil, c.effectiveErr()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (c *Client) call(ctx context.Context, op uint8, segs [][]byte, highPri bool) (pooledBuf, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.IsFenced() {
		return pooledBuf{}, c.effectiveErr()
	}
	if err := ctx.Err(); err != nil {
		return pooledBuf{}, err
	}

	var totalLen int
	for _, s := range segs {
		totalLen += len(s)
	}
	if totalLen > MaxFramePayloadBytes {
		return pooledBuf{}, ErrFrameTooLarge
	}

	if !highPri {
		if err := c.dataLimiter.acquire(ctx, totalLen); err != nil {
			if c.IsFenced() {
				return pooledBuf{}, c.effectiveErr()
			}
			return pooledBuf{}, err
		}
		defer c.dataLimiter.release(totalLen)
	}

	for {
		tr, err := c.acquireTransport(ctx)
		if err != nil {
			return pooledBuf{}, err
		}
		reqID := c.nextReqID.Add(1)
		buf, sent, sendErr := tr.send(ctx, reqID, op, segs, highPri, c.fenceCh)
		if sendErr == nil {
			return buf, nil
		}
		if !sent && c.reconnectTimeout > 0 && !c.IsFenced() && ctx.Err() == nil &&
			(errors.Is(sendErr, ErrSessionClosed) || errors.Is(sendErr, ErrServerClosed)) {
			c.handleTransportDrop(tr, ErrSessionClosed)
			continue
		}
		if errors.Is(sendErr, fsmodel.ErrStaleEpoch) {
			c.fence(sendErr)
		}
		if c.IsFenced() && errors.Is(sendErr, ErrSessionClosed) {
			return pooledBuf{}, c.effectiveErr()
		}
		return pooledBuf{}, sendErr
	}
}

func (c *Client) recordMountResult(res fsmodel.MountBranchResult, leaseTTLNs int64) {
	mountID, _ := uuid.Parse(res.Mount.ID)
	c.mountMu.Lock()
	c.mounted = true
	c.mountRes = res
	c.leaseTTL = time.Duration(leaseTTLNs)
	c.mountMu.Unlock()
	c.session.Update(res.Mount.BranchName, res.Mount.WriterEpoch, mountID)
}

func (c *Client) Hello(ctx context.Context) (HelloResponse, error) {
	pb, err := c.call(ctx, OpHello, nil, true)
	if err != nil {
		return HelloResponse{}, err
	}
	defer pb.release()
	return decodeHelloResp(pb.data)
}

func (c *Client) Mount(ctx context.Context, req MountRequest) (fsmodel.MountBranchResult, error) {
	if req.Token == "" {
		c.connMu.Lock()
		req.Token = c.token
		c.connMu.Unlock()
	}
	pb, err := c.call(ctx, OpMount, [][]byte{encodeMountReq(req)}, true)
	if err != nil {
		return fsmodel.MountBranchResult{}, err
	}
	defer pb.release()

	resp, err := decodeMountResp(pb.data)
	if err != nil {
		return fsmodel.MountBranchResult{}, err
	}
	c.recordMountResult(resp.Result, resp.LeaseTTLNs)
	return resp.Result, nil
}

func (c *Client) Quiesce(ctx context.Context, req QuiesceRequest) (QuiesceResponse, error) {
	pb, err := c.call(ctx, OpQuiesce, [][]byte{encodeQuiesceReq(req)}, true)
	if err != nil {
		return QuiesceResponse{}, err
	}
	defer pb.release()
	return decodeQuiesceResp(pb.data)
}

func (c *Client) RebindBranch(ctx context.Context, req RebindBranchRequest) (fsmodel.MountBranchResult, error) {
	pb, err := c.call(ctx, OpRebindBranch, [][]byte{encodeRebindBranchReq(req)}, true)
	if err != nil {
		return fsmodel.MountBranchResult{}, err
	}
	defer pb.release()

	resp, err := decodeMountResp(pb.data)
	if err != nil {
		return fsmodel.MountBranchResult{}, err
	}
	c.recordMountResult(resp.Result, resp.LeaseTTLNs)
	return resp.Result, nil
}

func (c *Client) Reconnect(ctx context.Context, params ReconnectParams) (fsmodel.MountBranchResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.reconnectOpMu.Lock()
	defer c.reconnectOpMu.Unlock()

	if c.IsFenced() {
		return fsmodel.MountBranchResult{}, c.effectiveErr()
	}
	if params.Token == "" {
		return fsmodel.MountBranchResult{}, ErrAuthFailed
	}

	conn := params.Conn
	if conn == nil {
		if params.Endpoint == "" {
			return fsmodel.MountBranchResult{}, ErrInvalidAddr
		}
		dialCfg := c.dialConfig
		if params.DialConfig != nil {
			dialCfg = *params.DialConfig
		}
		dialed, _, err := DialConn(ctx, params.Endpoint, dialCfg)
		if err != nil {
			return fsmodel.MountBranchResult{}, err
		}
		conn = dialed
	}

	newTr := newClientTransport(conn, c.readTimeout, c.writeTimeout, c.handleTransportDrop, c.handleTransportFatal)
	rebindReq := RebindBranchRequest{
		DiskID:             params.DiskID,
		Branch:             params.Branch,
		ReadOnly:           params.ReadOnly,
		Token:              params.Token,
		SandboxInstanceUID: params.SandboxInstanceUID,
		WriterEpoch:        params.WriterEpoch,
		PinnedOpenInos:     params.PinnedOpenInos,
	}

	reqID := c.nextReqID.Add(1)
	pb, _, err := newTr.send(ctx, reqID, OpRebindBranch, [][]byte{encodeRebindBranchReq(rebindReq)}, true, c.fenceCh)
	if err != nil {
		_ = newTr.close(ErrSessionClosed)
		return fsmodel.MountBranchResult{}, err
	}
	resp, decErr := decodeMountResp(pb.data)
	pb.release()
	if decErr != nil {
		_ = newTr.close(ErrSessionClosed)
		return fsmodel.MountBranchResult{}, decErr
	}

	c.connMu.Lock()
	if c.closed || c.IsFenced() || newTr.isClosed() {
		c.connMu.Unlock()
		_ = newTr.close(ErrSessionClosed)
		return fsmodel.MountBranchResult{}, c.effectiveErr()
	}
	if c.graceTimer != nil {
		c.graceTimer.Stop()
		c.graceTimer = nil
	}
	c.reconnectGen++
	oldTr := c.transport
	c.transport = newTr
	c.reconnecting = false
	c.token = params.Token
	c.recordMountResult(resp.Result, resp.LeaseTTLNs)
	close(c.reconnectCh)
	c.reconnectCh = make(chan struct{})
	c.connMu.Unlock()

	if oldTr != nil {
		go func() {
			_ = oldTr.close(ErrSessionClosed)
		}()
	}
	if c.onReconnect != nil {
		c.onReconnect(resp.Result)
	}
	return resp.Result, nil
}

func (c *Client) Renew(ctx context.Context) (fsmodel.MountMeta, error) {
	pb, err := c.call(ctx, OpRenew, nil, true)
	if err != nil {
		return fsmodel.MountMeta{}, err
	}
	defer pb.release()
	return fsmodel.DecodeMountMeta(pb.data)
}

func (c *Client) Unmount(ctx context.Context) error {
	pb, err := c.call(ctx, OpUnmount, nil, true)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) MountBranch(ctx context.Context, diskID uuid.UUID, branch string, readOnly, force bool) (fsmodel.MountBranchResult, error) {
	c.connMu.Lock()
	tok := c.token
	c.connMu.Unlock()
	return c.Mount(ctx, MountRequest{
		DiskID:   diskID,
		Branch:   branch,
		ReadOnly: readOnly,
		Force:    force,
		Token:    tok,
	})
}

func (c *Client) RenewMount(ctx context.Context, _ uuid.UUID, _ string, _ uuid.UUID, _ bool, _ uint64) (fsmodel.MountMeta, error) {
	return c.Renew(ctx)
}

func (c *Client) UnmountBranch(ctx context.Context, _, _ uuid.UUID) error {
	return c.Unmount(ctx)
}

func (c *Client) MountLeaseTTL() time.Duration {
	c.mountMu.RLock()
	ttl := c.leaseTTL
	c.mountMu.RUnlock()
	if ttl <= 0 {
		return 30 * time.Second
	}
	return ttl
}

func (c *Client) Lookup(ctx context.Context, parentIno uint64, name string) (fsmodel.Entry, fsmodel.Inode, error) {
	pb, err := c.call(ctx, OpLookup, [][]byte{encodeLookupReq(parentIno, name)}, false)
	if err != nil {
		return fsmodel.Entry{}, fsmodel.Inode{}, err
	}
	defer pb.release()
	return decodeLookupResp(pb.data)
}

func (c *Client) GetAttr(ctx context.Context, ino uint64) (fsmodel.Inode, error) {
	pb, err := c.call(ctx, OpGetAttr, [][]byte{encodeInoReq(ino)}, false)
	if err != nil {
		return fsmodel.Inode{}, err
	}
	defer pb.release()
	return fsmodel.DecodeInode(pb.data)
}

func (c *Client) SetAttr(ctx context.Context, ino uint64, req fsmodel.SetAttrReq) (fsmodel.Inode, error) {
	pb, err := c.call(ctx, OpSetAttr, [][]byte{encodeSetAttrReq(ino, req)}, false)
	if err != nil {
		return fsmodel.Inode{}, err
	}
	defer pb.release()
	return fsmodel.DecodeInode(pb.data)
}

func (c *Client) Create(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (fsmodel.Inode, error) {
	pb, err := c.call(ctx, OpCreate, [][]byte{encodeCreateReq(parentIno, name, mode, uid, gid)}, false)
	if err != nil {
		return fsmodel.Inode{}, err
	}
	defer pb.release()
	return fsmodel.DecodeInode(pb.data)
}

func (c *Client) CreateTmpfile(ctx context.Context, parentIno uint64, mode, uid, gid uint32, exclusive bool) (fsmodel.Inode, error) {
	pb, err := c.call(ctx, OpCreateTmpfile, [][]byte{encodeCreateTmpfileReq(parentIno, mode, uid, gid, exclusive)}, false)
	if err != nil {
		return fsmodel.Inode{}, err
	}
	defer pb.release()
	return fsmodel.DecodeInode(pb.data)
}

func (c *Client) Mkdir(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (fsmodel.Inode, error) {
	pb, err := c.call(ctx, OpMkdir, [][]byte{encodeCreateReq(parentIno, name, mode, uid, gid)}, false)
	if err != nil {
		return fsmodel.Inode{}, err
	}
	defer pb.release()
	return fsmodel.DecodeInode(pb.data)
}

func (c *Client) Mknod(ctx context.Context, parentIno uint64, name string, mode, uid, gid, rdev uint32) (fsmodel.Inode, error) {
	pb, err := c.call(ctx, OpMknod, [][]byte{encodeMknodReq(parentIno, name, mode, uid, gid, rdev)}, false)
	if err != nil {
		return fsmodel.Inode{}, err
	}
	defer pb.release()
	return fsmodel.DecodeInode(pb.data)
}

func (c *Client) Symlink(ctx context.Context, parentIno uint64, name, target string, uid, gid uint32) (fsmodel.Inode, error) {
	pb, err := c.call(ctx, OpSymlink, [][]byte{encodeSymlinkReq(parentIno, name, target, uid, gid)}, false)
	if err != nil {
		return fsmodel.Inode{}, err
	}
	defer pb.release()
	return fsmodel.DecodeInode(pb.data)
}

func (c *Client) Readlink(ctx context.Context, ino uint64) ([]byte, error) {
	pb, err := c.call(ctx, OpReadlink, [][]byte{encodeInoReq(ino)}, false)
	if err != nil {
		return nil, err
	}
	defer pb.release()
	return append([]byte(nil), pb.data...), nil
}

func (c *Client) Link(ctx context.Context, ino, newParentIno uint64, newName string) (fsmodel.Inode, error) {
	pb, err := c.call(ctx, OpLink, [][]byte{encodeLinkReq(ino, newParentIno, newName)}, false)
	if err != nil {
		return fsmodel.Inode{}, err
	}
	defer pb.release()
	return fsmodel.DecodeInode(pb.data)
}

func (c *Client) Unlink(ctx context.Context, parentIno uint64, name string, openInClient bool) error {
	pb, err := c.call(ctx, OpUnlink, [][]byte{encodeUnlinkReq(parentIno, name, openInClient)}, false)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) Rmdir(ctx context.Context, parentIno uint64, name string) error {
	pb, err := c.call(ctx, OpRmdir, [][]byte{encodeLookupReq(parentIno, name)}, false)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) Rename(ctx context.Context, req fsmodel.RenameReq) error {
	pb, err := c.call(ctx, OpRename, [][]byte{encodeRenameReq(req)}, false)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) ReadInto(ctx context.Context, ino uint64, offset int64, size int, dst []byte) ([]byte, error) {
	if size < 0 || size > MaxDataPayloadBytes {
		return nil, ErrFrameTooLarge
	}
	pb, err := c.call(ctx, OpRead, [][]byte{encodeReadReq(ino, offset, size)}, false)
	if err != nil {
		return nil, err
	}
	defer pb.release()
	if len(dst) >= len(pb.data) {
		copy(dst, pb.data)
		return dst[:len(pb.data)], nil
	}
	return append([]byte(nil), pb.data...), nil
}

func (c *Client) WriteWithOptions(ctx context.Context, ino uint64, offset int64, data []byte, opts fsmodel.WriteOptions) (int, fsmodel.Inode, error) {
	if len(data) > MaxDataPayloadBytes {
		return 0, fsmodel.Inode{}, ErrFrameTooLarge
	}
	var meta [writeMetaHeaderSize]byte
	encodeWriteMetaHeader(meta[:], ino, offset, opts, uint32(len(data)))
	pb, err := c.call(ctx, OpWrite, [][]byte{meta[:], data}, false)
	if err != nil {
		return 0, fsmodel.Inode{}, err
	}
	defer pb.release()
	return decodeWriteResp(pb.data)
}

func (c *Client) Fsync(ctx context.Context, ino uint64) error {
	pb, err := c.call(ctx, OpFsync, [][]byte{encodeInoReq(ino)}, false)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) FsyncDir(ctx context.Context, ino uint64) error {
	pb, err := c.call(ctx, OpFsyncDir, [][]byte{encodeInoReq(ino)}, false)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) Fallocate(ctx context.Context, ino, offset, length uint64, mode uint32) error {
	pb, err := c.call(ctx, OpFallocate, [][]byte{encodeFallocateReq(ino, offset, length, mode)}, false)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) ReadDirPlusAfter(ctx context.Context, parentIno uint64, startAfterName string, limit uint32) ([]fsmodel.DirEntryPlus, error) {
	pb, err := c.call(ctx, OpReadDirPlusAfter, [][]byte{encodeReadDirPlusAfterReq(parentIno, startAfterName, limit)}, false)
	if err != nil {
		return nil, err
	}
	defer pb.release()
	return decodeDirEntryPlusList(pb.data)
}

func (c *Client) StatFS(ctx context.Context) (fsmodel.StatFSResult, error) {
	pb, err := c.call(ctx, OpStatFS, nil, false)
	if err != nil {
		return fsmodel.StatFSResult{}, err
	}
	defer pb.release()
	return decodeStatFSResp(pb.data)
}

func (c *Client) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	pb, err := c.call(ctx, OpGetXattr, [][]byte{encodeLookupReq(ino, name)}, false)
	if err != nil {
		return nil, err
	}
	defer pb.release()
	return append([]byte(nil), pb.data...), nil
}

func (c *Client) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	pb, err := c.call(ctx, OpListXattr, [][]byte{encodeInoReq(ino)}, false)
	if err != nil {
		return nil, err
	}
	defer pb.release()
	return decodeStringList(pb.data)
}

func (c *Client) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	pb, err := c.call(ctx, OpSetXattr, [][]byte{encodeSetXattrReq(ino, name, value, flags)}, false)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	pb, err := c.call(ctx, OpRemoveXattr, [][]byte{encodeLookupReq(ino, name)}, false)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) PurgeOrphanInode(ctx context.Context, ino uint64) error {
	pb, err := c.call(ctx, OpPurgeOrphanInode, [][]byte{encodeInoReq(ino)}, false)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) Sync(ctx context.Context) error {
	pb, err := c.call(ctx, OpSync, nil, false)
	if err != nil {
		return err
	}
	pb.release()
	return nil
}

func (c *Client) BranchInfo(ctx context.Context) (fsmodel.BranchMeta, error) {
	pb, err := c.call(ctx, OpBranchInfo, nil, false)
	if err != nil {
		return fsmodel.BranchMeta{}, err
	}
	defer pb.release()
	return fsmodel.DecodeBranchMeta(pb.data)
}
