package vfs

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/fsmodel"
)

const (
	defaultRWEntryTimeout = time.Second
	defaultRWAttrTimeout  = time.Second
	defaultMaxWrite       = 1 << 20
	defaultMaxReadAhead   = 1 << 20
	defaultMaxBackground  = 64
	defaultCongestion     = 48
)

type FSConfig struct {
	DiskID           uuid.UUID
	Branch           string
	MountID          uuid.UUID
	Epoch            uint64
	ReadOnly         bool
	DirectIO         bool
	AllowOther       bool
	EnableStatsFile  bool
	Debug            bool
	DisableWriteback bool
	NoSUIDNoDev      bool
	NoExec           bool
	EntryTimeout     time.Duration
	AttrTimeout      time.Duration
	OnFence          func(error)
}

type RawFS struct {
	fuse.RawFileSystem
	backend          Backend
	cfg              FSConfig
	entryTimeout     time.Duration
	attrTimeout      time.Duration
	explicitKillPriv atomic.Bool
	fenced           atomic.Bool
	fenceMu          sync.Mutex
	fenceErr         error
	handles          *handleTable
	inodeLocks       inodeLockTable
	stats            vfsStats
	server           atomic.Pointer[fuse.Server]
}

func NewRawFS(backend Backend, cfg FSConfig) *RawFS {
	if cfg.Branch == "" {
		cfg.Branch = fsmodel.DefaultBranchName
	}
	entryTimeout := cfg.EntryTimeout
	attrTimeout := cfg.AttrTimeout
	if !cfg.ReadOnly {
		if entryTimeout == 0 {
			entryTimeout = defaultRWEntryTimeout
		}
		if attrTimeout == 0 {
			attrTimeout = defaultRWAttrTimeout
		}
	}
	fs := &RawFS{
		RawFileSystem: fuse.NewDefaultRawFileSystem(),
		backend:       backend,
		cfg:           cfg,
		entryTimeout:  entryTimeout,
		attrTimeout:   attrTimeout,
		handles:       newHandleTable(),
	}
	fs.explicitKillPriv.Store(!cfg.ReadOnly)
	return fs
}

func NewRawFSWithBackend(backend Backend, cfg FSConfig) *RawFS {
	return NewRawFS(backend, cfg)
}

func BuildMountOptions(cfg FSConfig) *fuse.MountOptions {
	options := []string{"default_permissions"}
	if cfg.ReadOnly {
		options = append(options, "ro")
	}
	if cfg.NoSUIDNoDev {
		options = append(options, "nosuid", "nodev")
	}
	if cfg.NoExec {
		options = append(options, "noexec")
	}
	branch := cfg.Branch
	if branch == "" {
		branch = fsmodel.DefaultBranchName
	}
	disableWriteback := cfg.ReadOnly || cfg.DisableWriteback
	fsName := "bowl:" + cfg.DiskID.String() + "@" + branch
	return &fuse.MountOptions{
		FsName:               fsName,
		Name:                 "bowl",
		Options:              options,
		AllowOther:           cfg.AllowOther,
		EnableLocks:          false,
		DisableXAttrs:        false,
		MaxWrite:             defaultMaxWrite,
		MaxReadAhead:         defaultMaxReadAhead,
		MaxBackground:        defaultMaxBackground,
		CongestionThreshold:  defaultCongestion,
		ExtraCapabilities:    platformExtraCapabilities(cfg.ReadOnly, disableWriteback),
		DisabledCapabilities: platformDisabledCapabilities(cfg.ReadOnly, disableWriteback),
		DirectMount:          true,
		DirectMountStrict:    true,
		Debug:                cfg.Debug,
	}
}

func (fs *RawFS) String() string {
	return "bowl-vfs:" + fs.cfg.DiskID.String() + "@" + fs.cfg.Branch
}

func (fs *RawFS) Init(server *fuse.Server) {
	fs.server.Store(server)
	if server == nil {
		return
	}
	if !fs.cfg.ReadOnly {
		fs.explicitKillPriv.Store(kernelSupportsKillPrivV2(server.KernelSettings()))
	} else {
		fs.explicitKillPriv.Store(false)
	}
}

func (fs *RawFS) OnUnmount() {}

func (fs *RawFS) IsFenced() bool {
	return fs.fenced.Load()
}

func (fs *RawFS) FenceErr() error {
	fs.fenceMu.Lock()
	err := fs.fenceErr
	fs.fenceMu.Unlock()
	return err
}

func (fs *RawFS) Fence(err error) {
	if err == nil {
		err = ErrFenced
	}
	if fs.fenced.CompareAndSwap(false, true) {
		fs.fenceMu.Lock()
		fs.fenceErr = err
		fs.fenceMu.Unlock()
		if fs.cfg.OnFence != nil {
			fs.cfg.OnFence(err)
		}
	}
}

func (fs *RawFS) checkWritable() fuse.Status {
	if fs.cfg.ReadOnly {
		return fuse.EROFS
	}
	if fs.IsFenced() {
		return fuse.EBUSY
	}
	return fuse.OK
}

func (fs *RawFS) writeContext() context.Context {
	ctx := context.Background()
	if !fs.cfg.ReadOnly && fs.cfg.Epoch != 0 {
		return fsmodel.WithWriterEpoch(ctx, fs.cfg.Epoch)
	}
	return ctx
}

func (fs *RawFS) readContext(cancel <-chan struct{}) (context.Context, context.CancelFunc) {
	if cancel == nil {
		return context.Background(), func() {}
	}
	ctx, cancelFn := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		select {
		case <-cancel:
			cancelFn()
		case <-done:
		}
	}()
	return ctx, func() {
		close(done)
		cancelFn()
	}
}

func (fs *RawFS) withBackend(fn func(Backend) error) fuse.Status {
	if fs.backend == nil {
		return fuse.EIO
	}
	err := fn(fs.backend)
	if err != nil {
		if errors.Is(err, fsmodel.ErrStaleEpoch) {
			fs.Fence(err)
			return fuse.EBUSY
		}
		return diskErrToStatus(err)
	}
	return fuse.OK
}

func (fs *RawFS) checkedHandle(ino, fh uint64, wantDir bool) (*fileHandle, fuse.Status) {
	h, ok := fs.handles.get(fh)
	if !ok || h.ino != ino {
		return nil, fuse.EBADF
	}
	if wantDir && !h.isDir {
		return nil, fuse.Status(syscall.ENOTDIR)
	}
	if !wantDir && h.isDir {
		return nil, fuse.Status(syscall.EISDIR)
	}
	return h, fuse.OK
}

func splitNano(ns int64) (sec uint64, nsec uint32) {
	if ns <= 0 {
		return 0, 0
	}
	return uint64(ns / 1_000_000_000), uint32(ns % 1_000_000_000)
}

func fuseTimeToNano(sec uint64, nsec uint32) int64 {
	return int64(sec)*1_000_000_000 + int64(nsec)
}

func fillFuseAttr(out *fuse.Attr, ino fsmodel.Inode) {
	if out == nil {
		return
	}
	aSec, aNsec := splitNano(ino.Atime)
	mSec, mNsec := splitNano(ino.Mtime)
	cSec, cNsec := splitNano(ino.Ctime)
	*out = fuse.Attr{
		Ino:       ino.Ino,
		Size:      ino.Size,
		Blocks:    (ino.Size + 511) / 512,
		Atime:     aSec,
		Mtime:     mSec,
		Ctime:     cSec,
		Atimensec: aNsec,
		Mtimensec: mNsec,
		Ctimensec: cNsec,
		Mode:      ino.Mode,
		Nlink:     ino.Nlink,
		Owner: fuse.Owner{
			Uid: ino.UID,
			Gid: ino.GID,
		},
		Rdev:    ino.Rdev,
		Blksize: fsmodel.DefaultStatFSBlockSize,
	}
}

func (fs *RawFS) fillAttrOut(out *fuse.AttrOut, ino fsmodel.Inode) {
	if out == nil {
		return
	}
	timeout := fs.attrTimeout
	if fs.IsFenced() {
		timeout = 0
	}
	out.SetTimeout(timeout)
	fillFuseAttr(&out.Attr, ino)
}

func (fs *RawFS) fillEntryOut(out *fuse.EntryOut, ino fsmodel.Inode) {
	if out == nil {
		return
	}
	entryTTL := fs.entryTimeout
	attrTTL := fs.attrTimeout
	if fs.IsFenced() {
		entryTTL = 0
		attrTTL = 0
	}
	*out = fuse.EntryOut{
		NodeId:     ino.Ino,
		Generation: ino.Generation,
	}
	out.SetEntryTimeout(entryTTL)
	out.SetAttrTimeout(attrTTL)
	fillFuseAttr(&out.Attr, ino)
}
