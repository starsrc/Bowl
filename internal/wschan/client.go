package wschan

import (
	"context"
	"errors"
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
	OnFence             func(error)
	Token               string
	DialConfig          DialConfig
}

type callResult struct {
	hdr FrameHeader
	buf pooledBuf
	err error
}

type Client struct {
	conn        net.Conn
	writer      *priorityWriter
	dataLimiter *flowLimiter
	readTimeout time.Duration
	token       string
	onFence     func(error)

	nextReqID atomic.Uint64

	pendingMu sync.Mutex
	pending   map[uint64]chan callResult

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
	readDone  chan struct{}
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
	c := &Client{
		conn:        conn,
		dataLimiter: newFlowLimiter(opts.MaxInFlightRequests, opts.MaxInFlightBytes),
		readTimeout: readTimeout,
		token:       opts.Token,
		onFence:     opts.OnFence,
		pending:     make(map[uint64]chan callResult),
		fenceCh:     make(chan struct{}),
		readDone:    make(chan struct{}),
	}
	c.writer = newPriorityWriter(conn, opts.WriteTimeout, func(err error) {
		c.fence(ErrSessionClosed)
		_ = err
	})
	go c.readLoop()
	return c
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

		c.pendingMu.Lock()
		for id, ch := range c.pending {
			ch <- callResult{err: err}
			delete(c.pending, id)
		}
		c.pendingMu.Unlock()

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

func (c *Client) Close() error {
	var closeErr error
	c.closeOnce.Do(func() {
		c.fence(ErrSessionClosed)
		closeErr = c.conn.Close()
		c.writer.close()
		<-c.readDone
	})
	return closeErr
}

func (c *Client) readLoop() {
	defer close(c.readDone)
	for {
		hdr, err := readFrameHeader(c.conn)
		if err != nil {
			c.fence(ErrSessionClosed)
			return
		}
		pb, err := readFramePayload(c.conn, hdr.PayloadLen, c.readTimeout)
		if err != nil {
			c.fence(ErrSessionClosed)
			return
		}
		if hdr.Op == OpFence {
			fenceCause := decodeErrorPayload(pb.data)
			pb.release()
			c.fence(fenceCause)
			continue
		}
		c.pendingMu.Lock()
		ch, ok := c.pending[hdr.ReqID]
		if ok {
			delete(c.pending, hdr.ReqID)
		}
		c.pendingMu.Unlock()
		if !ok {
			pb.release()
			continue
		}
		ch <- callResult{hdr: hdr, buf: pb}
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

	reqID := c.nextReqID.Add(1)
	resCh := make(chan callResult, 1)

	c.pendingMu.Lock()
	if c.IsFenced() {
		c.pendingMu.Unlock()
		return pooledBuf{}, c.effectiveErr()
	}
	c.pending[reqID] = resCh
	c.pendingMu.Unlock()

	writeDone := make(chan struct{})
	enqErr := c.writer.enqueue(FrameHeader{
		Op:    op,
		ReqID: reqID,
	}, segs, highPri, func() {
		close(writeDone)
	})
	if enqErr != nil {
		c.pendingMu.Lock()
		delete(c.pending, reqID)
		c.pendingMu.Unlock()
		if c.IsFenced() {
			return pooledBuf{}, c.effectiveErr()
		}
		return pooledBuf{}, enqErr
	}

	select {
	case res := <-resCh:
		<-writeDone
		if res.err != nil {
			res.buf.release()
			return pooledBuf{}, res.err
		}
		if res.hdr.Flags&FlagError != 0 {
			remoteErr := decodeErrorPayload(res.buf.data)
			res.buf.release()
			if errors.Is(remoteErr, fsmodel.ErrStaleEpoch) {
				c.fence(remoteErr)
			}
			return pooledBuf{}, remoteErr
		}
		return res.buf, nil
	case <-c.fenceCh:
		<-writeDone
		c.pendingMu.Lock()
		delete(c.pending, reqID)
		c.pendingMu.Unlock()
		select {
		case res := <-resCh:
			res.buf.release()
		default:
		}
		return pooledBuf{}, c.effectiveErr()
	case <-ctx.Done():
		<-writeDone
		c.pendingMu.Lock()
		delete(c.pending, reqID)
		c.pendingMu.Unlock()
		select {
		case res := <-resCh:
			res.buf.release()
		default:
		}
		return pooledBuf{}, ctx.Err()
	}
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
	if req.Token == "" && c.token != "" {
		req.Token = c.token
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
	c.mountMu.Lock()
	c.mounted = true
	c.mountRes = resp.Result
	c.leaseTTL = time.Duration(resp.LeaseTTLNs)
	c.mountMu.Unlock()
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
	return c.Mount(ctx, MountRequest{
		DiskID:   diskID,
		Branch:   branch,
		ReadOnly: readOnly,
		Force:    force,
		Token:    c.token,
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
