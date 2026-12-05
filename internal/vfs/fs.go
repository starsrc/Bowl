package vfs

import (
	"cmp"
	"context"
	"errors"
	"slices"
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
	maxTrackedCacheItems  = 8192
)

type SessionState struct {
	Branch  string
	Epoch   uint64
	MountID uuid.UUID
}

type SessionStateOwner struct {
	cur atomic.Pointer[SessionState]
}

func NewSessionStateOwner(branch string, epoch uint64, mountID uuid.UUID) *SessionStateOwner {
	o := &SessionStateOwner{}
	o.Update(branch, epoch, mountID)
	return o
}

func (o *SessionStateOwner) Load() SessionState {
	if o == nil {
		return SessionState{Branch: fsmodel.DefaultBranchName}
	}
	if ptr := o.cur.Load(); ptr != nil {
		return *ptr
	}
	return SessionState{Branch: fsmodel.DefaultBranchName}
}

func (o *SessionStateOwner) Update(branch string, epoch uint64, mountID uuid.UUID) {
	if o == nil {
		return
	}
	if branch == "" {
		branch = fsmodel.DefaultBranchName
	}
	next := &SessionState{
		Branch:  branch,
		Epoch:   epoch,
		MountID: mountID,
	}
	o.cur.Store(next)
}

type EntryInvalidation struct {
	ParentIno uint64
	Name      string
}

type CacheInvalidator interface {
	InodeNotify(node uint64, off, length int64) fuse.Status
	EntryNotify(parent uint64, name string) fuse.Status
}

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
	SessionState     *SessionStateOwner
	CacheInvalidator CacheInvalidator
}

type RawFS struct {
	fuse.RawFileSystem
	backend          Backend
	cfg              FSConfig
	session          *SessionStateOwner
	invalidator      CacheInvalidator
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

	quiesceOpMu sync.Mutex
	quiesceMu   sync.Mutex
	quiescing   bool
	quiesced    bool
	activeOps   int
	resumeCh    chan struct{}
	drainCh     chan struct{}

	cacheMu       sync.Mutex
	cachedInodes  map[uint64]struct{}
	cachedEntries map[EntryInvalidation]struct{}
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
	session := cfg.SessionState
	if session == nil {
		session = NewSessionStateOwner(cfg.Branch, cfg.Epoch, cfg.MountID)
	} else if session.cur.Load() == nil {
		session.Update(cfg.Branch, cfg.Epoch, cfg.MountID)
	}
	fs := &RawFS{
		RawFileSystem: fuse.NewDefaultRawFileSystem(),
		backend:       backend,
		cfg:           cfg,
		session:       session,
		invalidator:   cfg.CacheInvalidator,
		entryTimeout:  entryTimeout,
		attrTimeout:   attrTimeout,
		handles:       newHandleTable(),
		resumeCh:      make(chan struct{}),
		cachedInodes:  make(map[uint64]struct{}),
		cachedEntries: make(map[EntryInvalidation]struct{}),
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
	return "bowl-vfs:" + fs.cfg.DiskID.String() + "@" + fs.SessionState().Branch
}

func (fs *RawFS) SessionState() SessionState {
	return fs.session.Load()
}

func (fs *RawFS) OpenInodes() []uint64 {
	return fs.handles.openInodes()
}

func (fs *RawFS) IsQuiesced() bool {
	fs.quiesceMu.Lock()
	q := fs.quiesced
	fs.quiesceMu.Unlock()
	return q
}

func (fs *RawFS) Quiesce(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	fs.quiesceOpMu.Lock()
	defer fs.quiesceOpMu.Unlock()

	fs.quiesceMu.Lock()
	if fs.quiesced {
		fs.quiesceMu.Unlock()
		return nil
	}
	fs.quiescing = true
	if fs.activeOps == 0 {
		fs.quiesced = true
		fs.quiescing = false
		fs.quiesceMu.Unlock()
		return nil
	}
	if fs.drainCh == nil {
		fs.drainCh = make(chan struct{})
	}
	waitCh := fs.drainCh
	fs.quiesceMu.Unlock()

	select {
	case <-waitCh:
		fs.quiesceMu.Lock()
		fs.quiesced = true
		fs.quiescing = false
		fs.quiesceMu.Unlock()
		return nil
	case <-ctx.Done():
		fs.quiesceMu.Lock()
		if !fs.quiesced {
			fs.quiescing = false
			fs.drainCh = nil
			close(fs.resumeCh)
			fs.resumeCh = make(chan struct{})
		}
		fs.quiesceMu.Unlock()
		return ctx.Err()
	}
}

func (fs *RawFS) Resume() {
	fs.quiesceOpMu.Lock()
	defer fs.quiesceOpMu.Unlock()

	fs.quiesceMu.Lock()
	if !fs.quiesced && !fs.quiescing {
		fs.quiesceMu.Unlock()
		return
	}
	fs.quiesced = false
	fs.quiescing = false
	fs.drainCh = nil
	close(fs.resumeCh)
	fs.resumeCh = make(chan struct{})
	fs.quiesceMu.Unlock()
}

func (fs *RawFS) beginOp(cancel <-chan struct{}) fuse.Status {
	for {
		fs.quiesceMu.Lock()
		if !fs.quiescing && !fs.quiesced {
			fs.activeOps++
			fs.quiesceMu.Unlock()
			return fuse.OK
		}
		waitCh := fs.resumeCh
		fs.quiesceMu.Unlock()

		select {
		case <-waitCh:
		case <-cancel:
			return fuse.EINTR
		}
	}
}

func (fs *RawFS) endOp() {
	fs.quiesceMu.Lock()
	if fs.activeOps > 0 {
		fs.activeOps--
	}
	if fs.activeOps == 0 && fs.drainCh != nil {
		close(fs.drainCh)
		fs.drainCh = nil
	}
	fs.quiesceMu.Unlock()
}

func (fs *RawFS) trackCachedInode(ino uint64) {
	if ino == 0 || ino == VirtualStatsIno {
		return
	}
	fs.cacheMu.Lock()
	if len(fs.cachedInodes) < maxTrackedCacheItems {
		fs.cachedInodes[ino] = struct{}{}
	}
	fs.cacheMu.Unlock()
}

func (fs *RawFS) trackCachedEntry(parentIno uint64, name string, childIno uint64) {
	if parentIno != 0 && name != "" && name != "." && name != ".." {
		fs.cacheMu.Lock()
		if len(fs.cachedEntries) < maxTrackedCacheItems {
			fs.cachedEntries[EntryInvalidation{ParentIno: parentIno, Name: name}] = struct{}{}
		}
		if childIno != 0 && childIno != VirtualStatsIno && len(fs.cachedInodes) < maxTrackedCacheItems {
			fs.cachedInodes[childIno] = struct{}{}
		}
		fs.cacheMu.Unlock()
		return
	}
	fs.trackCachedInode(childIno)
}

func (fs *RawFS) forgetCachedInode(ino uint64) {
	if ino == 0 {
		return
	}
	fs.cacheMu.Lock()
	delete(fs.cachedInodes, ino)
	fs.cacheMu.Unlock()
}

func (fs *RawFS) forgetCachedEntry(parentIno uint64, name string) {
	if parentIno == 0 || name == "" {
		return
	}
	fs.cacheMu.Lock()
	delete(fs.cachedEntries, EntryInvalidation{ParentIno: parentIno, Name: name})
	fs.cacheMu.Unlock()
}

func (fs *RawFS) activeInvalidator() CacheInvalidator {
	if fs.invalidator != nil {
		return fs.invalidator
	}
	if srv := fs.server.Load(); srv != nil {
		return srv
	}
	return nil
}

func (fs *RawFS) InvalidateCache(inodes []uint64, entries []EntryInvalidation) {
	fs.handles.resetAllDirCaches()

	inv := fs.activeInvalidator()

	fs.cacheMu.Lock()
	inoSet := make(map[uint64]struct{}, len(fs.cachedInodes)+len(inodes)+4)
	inoSet[fuse.FUSE_ROOT_ID] = struct{}{}
	for ino := range fs.cachedInodes {
		inoSet[ino] = struct{}{}
	}
	clear(fs.cachedInodes)

	entSet := make(map[EntryInvalidation]struct{}, len(fs.cachedEntries)+len(entries))
	for e := range fs.cachedEntries {
		entSet[e] = struct{}{}
	}
	clear(fs.cachedEntries)
	fs.cacheMu.Unlock()

	for _, ino := range fs.OpenInodes() {
		inoSet[ino] = struct{}{}
	}
	for _, ino := range inodes {
		if ino != 0 && ino != VirtualStatsIno {
			inoSet[ino] = struct{}{}
		}
	}
	for _, e := range entries {
		if e.ParentIno != 0 && e.Name != "" {
			entSet[e] = struct{}{}
		}
	}

	if inv == nil {
		return
	}

	sortedInos := make([]uint64, 0, len(inoSet))
	for ino := range inoSet {
		sortedInos = append(sortedInos, ino)
	}
	slices.Sort(sortedInos)

	sortedEnts := make([]EntryInvalidation, 0, len(entSet))
	for e := range entSet {
		sortedEnts = append(sortedEnts, e)
	}
	slices.SortFunc(sortedEnts, func(a, b EntryInvalidation) int {
		if c := cmp.Compare(a.ParentIno, b.ParentIno); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})

	for _, e := range sortedEnts {
		_ = inv.EntryNotify(e.ParentIno, e.Name)
	}
	for _, ino := range sortedInos {
		_ = inv.InodeNotify(ino, 0, 0)
	}
}

func (fs *RawFS) RebindBranch(branch string, epoch uint64, mountID uuid.UUID) {
	fs.session.Update(branch, epoch, mountID)
	fs.InvalidateCache(nil, nil)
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
	epoch := fs.SessionState().Epoch
	if !fs.cfg.ReadOnly && epoch != 0 {
		return fsmodel.WithWriterEpoch(ctx, epoch)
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
