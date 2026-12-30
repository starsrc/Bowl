//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

const (
	mountReadyFDEnv      = "_BOWL_MOUNT_READY_FD"
	defaultMountTTL      = 30 * time.Second
	mountCleanupTimeout  = 15 * time.Second
	daemonStartTimeout   = 30 * time.Second
	fuseMaxWrite         = 1 << 20
	writeBufFlushSize    = 4 << 20
	commitCacheTTL       = time.Hour
	rwBranchCacheTTL     = time.Second
	defaultStatfsBlocks  = 1 << 24
	defaultStatfsFiles   = 1 << 20
	defaultBlockSize     = 4096
	linuxRenameNoReplace = 1 << 0
	linuxRenameExchange  = 1 << 1
	linuxXattrCreate     = 1 << 0
	linuxXattrReplace    = 1 << 1
)

type daemonReadyPayload struct {
	Mount api.MountInfo `json:"mount"`
	PID   int           `json:"pid"`
	Error string        `json:"error,omitempty"`
}

func (a *app) mountVolume(cmd *cobra.Command, c *client.Client, opts fuseMountOptions) error {
	info, err := os.Stat(opts.Mountpoint)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return usageError("mountpoint %q is not a directory", opts.Mountpoint)
	}
	if !opts.Foreground {
		return a.spawnMountDaemon()
	}

	var readyFile *os.File
	if os.Getenv(mountReadyFDEnv) == "3" {
		readyFile = os.NewFile(3, "ready")
	}
	var readyOnce sync.Once
	sendReady := func(p daemonReadyPayload) {
		if readyFile == nil {
			return
		}
		readyOnce.Do(func() {
			_ = json.NewEncoder(readyFile).Encode(p)
			_ = readyFile.Close()
		})
	}

	err = runFuseMount(cmd.Context(), c, opts, func(m api.MountInfo) {
		if readyFile != nil {
			sendReady(daemonReadyPayload{Mount: m, PID: os.Getpid()})
			return
		}
		_ = a.printMount(mountOutput{MountInfo: m, PID: os.Getpid()})
	})
	if err != nil {
		sendReady(daemonReadyPayload{Error: err.Error()})
		return err
	}
	return nil
}

func (a *app) spawnMountDaemon() error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	r, w, err := os.Pipe()
	if err != nil {
		return err
	}
	defer r.Close()

	childArgs := append(slices.Clone(os.Args[1:]), "--foreground")
	child := exec.Command(exe, childArgs...)
	child.Env = append(os.Environ(), mountReadyFDEnv+"=3")
	child.ExtraFiles = []*os.File{w}
	child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	if err := child.Start(); err != nil {
		_ = w.Close()
		return err
	}
	_ = w.Close()

	type readResult struct {
		data []byte
		err  error
	}
	ch := make(chan readResult, 1)
	go func() {
		data, readErr := io.ReadAll(r)
		ch <- readResult{data: data, err: readErr}
	}()

	var res readResult
	select {
	case res = <-ch:
	case <-time.After(daemonStartTimeout):
		_ = child.Process.Kill()
		return errors.New("mount daemon timed out waiting for ready signal")
	}
	if res.err != nil {
		return res.err
	}
	if len(res.data) == 0 {
		return errors.New("mount daemon exited before becoming ready")
	}

	var payload daemonReadyPayload
	if err := json.Unmarshal(res.data, &payload); err != nil {
		return fmt.Errorf("decode mount daemon response: %w", err)
	}
	if payload.Error != "" {
		return errors.New(payload.Error)
	}
	return a.printMount(mountOutput{MountInfo: payload.Mount, PID: payload.PID})
}

func unmountVolume(mountpoint string) error {
	var lastErr error
	for _, bin := range []string{"fusermount3", "fusermount"} {
		out, err := exec.Command(bin, "-u", mountpoint).CombinedOutput()
		if err == nil {
			return nil
		}
		lastErr = fmt.Errorf("%s -u %s: %s", bin, mountpoint, strings.TrimSpace(string(out)))
		if len(out) == 0 {
			lastErr = err
		}
	}
	if err := syscall.Unmount(mountpoint, 0); err == nil {
		return nil
	}
	return lastErr
}

func runFuseMount(ctx context.Context, c *client.Client, opts fuseMountOptions, onReady func(api.MountInfo)) error {
	mountInfo, err := c.AcquireMount(ctx, opts.VolumeID, api.AcquireMountRequest{
		Branch:     opts.Branch,
		CommitID:   opts.CommitID,
		Mode:       opts.Mode,
		Mountpoint: opts.Mountpoint,
	})
	if err != nil {
		return err
	}

	release := func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), mountCleanupTimeout)
		defer cancel()
		_ = c.ReleaseMount(cleanupCtx, opts.VolumeID, mountInfo.ID)
	}

	fs := newBowlFS(c, mountInfo)
	mountOpts := &fuse.MountOptions{
		AllowOther:           opts.AllowOther,
		FsName:               "bowl:" + opts.VolumeID,
		Name:                 "bowl",
		MaxWrite:             fuseMaxWrite,
		DisabledCapabilities: fuse.CAP_NO_OPEN_SUPPORT,
	}
	if !fs.readOnly {
		mountOpts.ExtraCapabilities = fuse.CAP_WRITEBACK_CACHE
		mountOpts.EnableLocks = true
	}

	srv, err := fuse.NewServer(fs, opts.Mountpoint, mountOpts)
	if err != nil {
		release()
		return err
	}

	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		srv.Serve()
	}()
	if err := srv.WaitMount(); err != nil {
		_ = srv.Unmount()
		<-serveDone
		release()
		return err
	}

	ttl := mountInfo.ExpiresAt.Sub(mountInfo.HeartbeatAt)
	if ttl <= 0 {
		ttl = defaultMountTTL
	}
	hbInterval := max(ttl/3, time.Second)
	hbStop := make(chan struct{})
	hbErrCh := make(chan error, 1)
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		ticker := time.NewTicker(hbInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbStop:
				return
			case <-ticker.C:
				hbCtx, cancel := context.WithTimeout(context.Background(), hbInterval)
				_, hbErr := c.HeartbeatMount(hbCtx, opts.VolumeID, mountInfo.ID, api.HeartbeatMountRequest{})
				cancel()
				if hbErr != nil {
					fmt.Fprintf(os.Stderr, "bowl: mount %s heartbeat failed: %v\n", mountInfo.ID, hbErr)
					var apiErr *client.APIError
					if errors.As(hbErr, &apiErr) && (apiErr.StatusCode == http.StatusNotFound || apiErr.Code == api.CodeSessionClosed) {
						hbErrCh <- fmt.Errorf("mount lease lost: %w", hbErr)
						_ = srv.Unmount()
						return
					}
				}
			}
		}
	}()

	if onReady != nil {
		onReady(mountInfo)
	}

	var hbFatalErr error
	select {
	case <-ctx.Done():
		_ = srv.Unmount()
		<-serveDone
	case hbFatalErr = <-hbErrCh:
		<-serveDone
	case <-serveDone:
	}

	cleanupCtx, cancel := context.WithTimeout(context.Background(), mountCleanupTimeout)
	fs.flushAll(cleanupCtx)
	cancel()

	close(hbStop)
	hbWG.Wait()
	release()
	return hbFatalErr
}

type dirtyBuf struct {
	mu         sync.Mutex
	ranges     []api.VFSWriteRange
	totalBytes int64
}

func (b *dirtyBuf) put(off int64, data []byte) {
	end := off + int64(len(data))
	lo := 0
	for lo < len(b.ranges) && b.ranges[lo].Offset+int64(len(b.ranges[lo].Data)) < off {
		lo++
	}
	hi := lo
	for hi < len(b.ranges) && b.ranges[hi].Offset <= end {
		hi++
	}
	if lo+1 == hi && off == b.ranges[lo].Offset+int64(len(b.ranges[lo].Data)) {
		b.ranges[lo].Data = append(b.ranges[lo].Data, data...)
		b.totalBytes += int64(len(data))
		return
	}
	start, stop := off, end
	if lo < hi {
		start = min(start, b.ranges[lo].Offset)
		stop = max(stop, b.ranges[hi-1].Offset+int64(len(b.ranges[hi-1].Data)))
	}
	merged := make([]byte, stop-start)
	for _, r := range b.ranges[lo:hi] {
		copy(merged[r.Offset-start:], r.Data)
		b.totalBytes -= int64(len(r.Data))
	}
	copy(merged[off-start:], data)
	b.totalBytes += int64(len(merged))
	b.ranges = slices.Replace(b.ranges, lo, hi, api.VFSWriteRange{Offset: start, Data: merged})
}

func (b *dirtyBuf) truncate(size int64) {
	n := 0
	for _, r := range b.ranges {
		if r.Offset >= size {
			b.totalBytes -= int64(len(r.Data))
			continue
		}
		if end := r.Offset + int64(len(r.Data)); end > size {
			keep := size - r.Offset
			b.totalBytes -= int64(len(r.Data)) - keep
			r.Data = r.Data[:keep]
		}
		b.ranges[n] = r
		n++
	}
	clear(b.ranges[n:])
	b.ranges = b.ranges[:n]
}

type plockKey struct {
	ino   uint64
	owner uint64
}

type bowlFS struct {
	fuse.RawFileSystem
	client   *client.Client
	volID    string
	mountID  string
	readOnly bool
	isCommit bool
	entryTTL time.Duration
	attrTTL  time.Duration

	mu          sync.Mutex
	nextFH      uint64
	wbufs       map[uint64]*dirtyBuf
	openCount   map[uint64]int
	plockOwners map[plockKey]struct{}
	dirs        map[uint64][]api.VFSDirEntry
}

func newBowlFS(c *client.Client, m api.MountInfo) *bowlFS {
	isCommit := m.CommitID != ""
	readOnly := m.Mode == "ro" || isCommit
	var entryTTL, attrTTL time.Duration
	if isCommit {
		entryTTL = commitCacheTTL
		attrTTL = commitCacheTTL
	} else if !readOnly {
		entryTTL = rwBranchCacheTTL
		attrTTL = rwBranchCacheTTL
	}
	return &bowlFS{
		RawFileSystem: fuse.NewDefaultRawFileSystem(),
		client:        c,
		volID:         m.VolumeID,
		mountID:       m.ID,
		readOnly:      readOnly,
		isCommit:      isCommit,
		entryTTL:      entryTTL,
		attrTTL:       attrTTL,
		nextFH:        1,
		wbufs:         make(map[uint64]*dirtyBuf),
		openCount:     make(map[uint64]int),
		plockOwners:   make(map[plockKey]struct{}),
		dirs:          make(map[uint64][]api.VFSDirEntry),
	}
}

func (f *bowlFS) reqCtx(cancel <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, stop := context.WithCancel(context.Background())
	go func() {
		select {
		case <-cancel:
			stop()
		case <-ctx.Done():
		}
	}()
	return ctx, stop
}

func (f *bowlFS) getDirtyBuf(ino uint64, create bool) *dirtyBuf {
	f.mu.Lock()
	defer f.mu.Unlock()
	db := f.wbufs[ino]
	if db == nil && create {
		db = &dirtyBuf{}
		f.wbufs[ino] = db
	}
	return db
}

func (f *bowlFS) flushLocked(ctx context.Context, ino uint64, db *dirtyBuf) fuse.Status {
	if len(db.ranges) == 0 {
		return fuse.OK
	}
	if _, err := f.client.VFSWriteRanges(ctx, f.volID, f.mountID, ino, db.ranges); err != nil {
		return apiErrToStatus(err)
	}
	clear(db.ranges)
	db.ranges = db.ranges[:0]
	db.totalBytes = 0
	return fuse.OK
}

func (f *bowlFS) flushIno(ctx context.Context, ino uint64) fuse.Status {
	db := f.getDirtyBuf(ino, false)
	if db == nil {
		return fuse.OK
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	return f.flushLocked(ctx, ino, db)
}

func (f *bowlFS) flushAll(ctx context.Context) {
	f.mu.Lock()
	snapshot := make(map[uint64]*dirtyBuf, len(f.wbufs))
	for ino, db := range f.wbufs {
		snapshot[ino] = db
	}
	f.mu.Unlock()

	for ino, db := range snapshot {
		db.mu.Lock()
		_ = f.flushLocked(ctx, ino, db)
		db.mu.Unlock()
	}
}

func (f *bowlFS) fillAttr(out *fuse.Attr, a api.VFSAttr) {
	out.Ino = a.Ino
	out.Size = uint64(max(a.Size, 0))
	out.Blocks = (out.Size + 511) / 512
	out.Blksize = defaultBlockSize
	out.Owner = fuse.Owner{Uid: a.UID, Gid: a.GID}
	out.Mode = fuseMode(a.Kind, a.Mode)
	out.Nlink = a.Nlink
	mt := a.MtimeNs
	ct := a.CtimeNs
	if ct == 0 {
		ct = mt
	}
	out.Atime = uint64(mt / 1e9)
	out.Atimensec = uint32(mt % 1e9)
	out.Mtime = uint64(mt / 1e9)
	out.Mtimensec = uint32(mt % 1e9)
	out.Ctime = uint64(ct / 1e9)
	out.Ctimensec = uint32(ct % 1e9)
}

func (f *bowlFS) fillEntryOut(out *fuse.EntryOut, a api.VFSAttr) {
	out.NodeId = a.Ino
	out.Generation = 1
	out.SetEntryTimeout(f.entryTTL)
	out.SetAttrTimeout(f.attrTTL)
	f.fillAttr(&out.Attr, a)
}

func (f *bowlFS) Lookup(cancel <-chan struct{}, header *fuse.InHeader, name string, out *fuse.EntryOut) fuse.Status {
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	attr, err := f.client.VFSLookup(ctx, f.volID, f.mountID, header.NodeId, name)
	if err != nil {
		return apiErrToStatus(err)
	}
	f.fillEntryOut(out, attr)
	return fuse.OK
}

func (f *bowlFS) GetAttr(cancel <-chan struct{}, input *fuse.GetAttrIn, out *fuse.AttrOut) fuse.Status {
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if st := f.flushIno(ctx, input.NodeId); !st.Ok() {
		return st
	}
	attr, err := f.client.VFSGetAttr(ctx, f.volID, f.mountID, input.NodeId)
	if err != nil {
		return apiErrToStatus(err)
	}
	out.SetTimeout(f.attrTTL)
	f.fillAttr(&out.Attr, attr)
	return fuse.OK
}

func (f *bowlFS) SetAttr(cancel <-chan struct{}, input *fuse.SetAttrIn, out *fuse.AttrOut) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if sz, ok := input.GetSize(); ok {
		if db := f.getDirtyBuf(input.NodeId, false); db != nil {
			db.mu.Lock()
			db.truncate(int64(sz))
			st := f.flushLocked(ctx, input.NodeId, db)
			db.mu.Unlock()
			if !st.Ok() {
				return st
			}
		}
	} else if st := f.flushIno(ctx, input.NodeId); !st.Ok() {
		return st
	}

	var req api.VFSSetAttrRequest
	if mode, ok := input.GetMode(); ok {
		m := mode & 0o7777
		req.Mode = &m
	}
	if uid, ok := input.GetUID(); ok {
		req.UID = &uid
	}
	if gid, ok := input.GetGID(); ok {
		req.GID = &gid
	}
	if mt, ok := input.GetMTime(); ok {
		ns := mt.UnixNano()
		req.MtimeNs = &ns
	}
	if sz, ok := input.GetSize(); ok {
		s := int64(sz)
		req.Size = &s
	}

	var (
		attr api.VFSAttr
		err  error
	)
	if req.Mode != nil || req.UID != nil || req.GID != nil || req.MtimeNs != nil || req.Size != nil {
		attr, err = f.client.VFSSetAttr(ctx, f.volID, f.mountID, input.NodeId, req)
	} else {
		attr, err = f.client.VFSGetAttr(ctx, f.volID, f.mountID, input.NodeId)
	}
	if err != nil {
		return apiErrToStatus(err)
	}
	out.SetTimeout(f.attrTTL)
	f.fillAttr(&out.Attr, attr)
	return fuse.OK
}

func (f *bowlFS) Mkdir(cancel <-chan struct{}, input *fuse.MkdirIn, name string, out *fuse.EntryOut) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	attr, err := f.client.VFSMkdir(ctx, f.volID, f.mountID, api.VFSMkdirRequest{
		Parent: input.NodeId,
		Name:   name,
		Mode:   input.Mode & 0o7777,
		UID:    input.Uid,
		GID:    input.Gid,
	})
	if err != nil {
		return apiErrToStatus(err)
	}
	f.fillEntryOut(out, attr)
	return fuse.OK
}

func (f *bowlFS) Symlink(cancel <-chan struct{}, header *fuse.InHeader, pointedTo string, linkName string, out *fuse.EntryOut) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	attr, err := f.client.VFSSymlink(ctx, f.volID, f.mountID, api.VFSSymlinkRequest{
		Parent: header.NodeId,
		Name:   linkName,
		Target: pointedTo,
		UID:    header.Uid,
		GID:    header.Gid,
	})
	if err != nil {
		return apiErrToStatus(err)
	}
	f.fillEntryOut(out, attr)
	return fuse.OK
}

func (f *bowlFS) Readlink(cancel <-chan struct{}, header *fuse.InHeader) ([]byte, fuse.Status) {
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	target, err := f.client.VFSReadLink(ctx, f.volID, f.mountID, header.NodeId)
	if err != nil {
		return nil, apiErrToStatus(err)
	}
	return []byte(target), fuse.OK
}

func (f *bowlFS) Link(cancel <-chan struct{}, input *fuse.LinkIn, filename string, out *fuse.EntryOut) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	attr, err := f.client.VFSLink(ctx, f.volID, f.mountID, api.VFSLinkRequest{
		Ino:       input.Oldnodeid,
		NewParent: input.NodeId,
		NewName:   filename,
	})
	if err != nil {
		return apiErrToStatus(err)
	}
	f.fillEntryOut(out, attr)
	return fuse.OK
}

func (f *bowlFS) Unlink(cancel <-chan struct{}, header *fuse.InHeader, name string) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if err := f.client.VFSUnlink(ctx, f.volID, f.mountID, header.NodeId, name); err != nil {
		return apiErrToStatus(err)
	}
	return fuse.OK
}

func (f *bowlFS) Rmdir(cancel <-chan struct{}, header *fuse.InHeader, name string) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if err := f.client.VFSRmdir(ctx, f.volID, f.mountID, header.NodeId, name); err != nil {
		return apiErrToStatus(err)
	}
	return fuse.OK
}

func (f *bowlFS) Rename(cancel <-chan struct{}, input *fuse.RenameIn, oldName string, newName string) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	if input.Flags&^(linuxRenameNoReplace|linuxRenameExchange) != 0 {
		return fuse.EINVAL
	}
	var flags uint32
	if input.Flags&linuxRenameNoReplace != 0 {
		flags |= api.VFSRenameNoReplace
	}
	if input.Flags&linuxRenameExchange != 0 {
		flags |= api.VFSRenameExchange
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if err := f.client.VFSRename(ctx, f.volID, f.mountID, api.VFSRenameRequest{
		OldParent: input.NodeId,
		OldName:   oldName,
		NewParent: input.Newdir,
		NewName:   newName,
		Flags:     flags,
	}); err != nil {
		return apiErrToStatus(err)
	}
	return fuse.OK
}

func (f *bowlFS) GetXAttr(cancel <-chan struct{}, header *fuse.InHeader, attr string, dest []byte) (uint32, fuse.Status) {
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	val, err := f.client.VFSGetXattr(ctx, f.volID, f.mountID, header.NodeId, attr)
	if err != nil {
		if apiErr, ok := errors.AsType[*client.APIError](err); ok && apiErr.Code == api.CodeNotFound {
			return 0, fuse.ENODATA
		}
		return 0, apiErrToStatus(err)
	}
	if len(dest) == 0 {
		return uint32(len(val)), fuse.OK
	}
	if len(dest) < len(val) {
		return uint32(len(val)), fuse.ERANGE
	}
	copy(dest, val)
	return uint32(len(val)), fuse.OK
}

func (f *bowlFS) SetXAttr(cancel <-chan struct{}, input *fuse.SetXAttrIn, attr string, data []byte) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	if input.Flags&^(linuxXattrCreate|linuxXattrReplace) != 0 {
		return fuse.EINVAL
	}
	var flags uint32
	if input.Flags&linuxXattrCreate != 0 {
		flags |= api.VFSXattrCreate
	}
	if input.Flags&linuxXattrReplace != 0 {
		flags |= api.VFSXattrReplace
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if err := f.client.VFSSetXattr(ctx, f.volID, f.mountID, input.NodeId, attr, data, flags); err != nil {
		if apiErr, ok := errors.AsType[*client.APIError](err); ok && apiErr.Code == api.CodeNotFound {
			return fuse.ENODATA
		}
		return apiErrToStatus(err)
	}
	return fuse.OK
}

func (f *bowlFS) ListXAttr(cancel <-chan struct{}, header *fuse.InHeader, dest []byte) (uint32, fuse.Status) {
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	names, err := f.client.VFSListXattr(ctx, f.volID, f.mountID, header.NodeId)
	if err != nil {
		return 0, apiErrToStatus(err)
	}
	var buf []byte
	for _, name := range names {
		buf = append(buf, name...)
		buf = append(buf, 0)
	}
	if len(dest) == 0 {
		return uint32(len(buf)), fuse.OK
	}
	if len(dest) < len(buf) {
		return uint32(len(buf)), fuse.ERANGE
	}
	copy(dest, buf)
	return uint32(len(buf)), fuse.OK
}

func (f *bowlFS) RemoveXAttr(cancel <-chan struct{}, header *fuse.InHeader, attr string) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if err := f.client.VFSRemoveXattr(ctx, f.volID, f.mountID, header.NodeId, attr); err != nil {
		if apiErr, ok := errors.AsType[*client.APIError](err); ok && apiErr.Code == api.CodeNotFound {
			return fuse.ENODATA
		}
		return apiErrToStatus(err)
	}
	return fuse.OK
}

func (f *bowlFS) GetLk(cancel <-chan struct{}, input *fuse.LkIn, out *fuse.LkOut) fuse.Status {
	typ, ok := fuseLockType(input.Lk.Typ)
	if !ok {
		return fuse.EINVAL
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	lk, err := f.client.VFSGetlk(ctx, f.volID, f.mountID, api.VFSGetlkRequest{
		Ino: input.NodeId,
		Lock: api.VFSPlock{
			Owner: input.Owner,
			PID:   input.Lk.Pid,
			Type:  typ,
			Start: int64(min(input.Lk.Start, math.MaxInt64)),
			End:   int64(min(input.Lk.End, math.MaxInt64)),
		},
	})
	if err != nil {
		return apiErrToStatus(err)
	}
	switch lk.Type {
	case api.VFSLockShared:
		out.Lk = fuse.FileLock{Start: uint64(lk.Start), End: uint64(lk.End), Typ: syscall.F_RDLCK, Pid: lk.PID}
	case api.VFSLockExcl:
		out.Lk = fuse.FileLock{Start: uint64(lk.Start), End: uint64(lk.End), Typ: syscall.F_WRLCK, Pid: lk.PID}
	default:
		out.Lk.Typ = syscall.F_UNLCK
	}
	return fuse.OK
}

func (f *bowlFS) SetLk(cancel <-chan struct{}, input *fuse.LkIn) fuse.Status {
	return f.setLock(cancel, input, false)
}

func (f *bowlFS) SetLkw(cancel <-chan struct{}, input *fuse.LkIn) fuse.Status {
	return f.setLock(cancel, input, true)
}

func (f *bowlFS) setLock(cancel <-chan struct{}, input *fuse.LkIn, block bool) fuse.Status {
	typ, ok := fuseLockType(input.Lk.Typ)
	if !ok {
		return fuse.EINVAL
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if input.LkFlags&fuse.LK_FLOCK != 0 {
		if err := f.client.VFSFlock(ctx, f.volID, f.mountID, api.VFSFlockRequest{
			Ino:   input.NodeId,
			Owner: input.Owner,
			Type:  typ,
			Block: block,
		}); err != nil {
			return apiErrToStatus(err)
		}
		return fuse.OK
	}
	if err := f.client.VFSSetlk(ctx, f.volID, f.mountID, api.VFSSetlkRequest{
		Ino: input.NodeId,
		Lock: api.VFSPlock{
			Owner: input.Owner,
			PID:   input.Lk.Pid,
			Type:  typ,
			Start: int64(min(input.Lk.Start, math.MaxInt64)),
			End:   int64(min(input.Lk.End, math.MaxInt64)),
		},
		Block: block,
	}); err != nil {
		return apiErrToStatus(err)
	}
	if typ != api.VFSLockUnlock {
		f.mu.Lock()
		f.plockOwners[plockKey{ino: input.NodeId, owner: input.Owner}] = struct{}{}
		f.mu.Unlock()
	}
	return fuse.OK
}

func (f *bowlFS) Create(cancel <-chan struct{}, input *fuse.CreateIn, name string, out *fuse.CreateOut) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	attr, err := f.client.VFSCreate(ctx, f.volID, f.mountID, api.VFSCreateRequest{
		Parent: input.NodeId,
		Name:   name,
		Mode:   input.Mode & 0o7777,
		UID:    input.Uid,
		GID:    input.Gid,
		Excl:   input.Flags&syscall.O_EXCL != 0,
	})
	if err != nil {
		return apiErrToStatus(err)
	}
	if _, err := f.client.VFSOpen(ctx, f.volID, f.mountID, attr.Ino); err != nil {
		return apiErrToStatus(err)
	}

	f.mu.Lock()
	fh := f.nextFH
	f.nextFH++
	f.openCount[attr.Ino]++
	f.mu.Unlock()

	f.fillEntryOut(&out.EntryOut, attr)
	out.Fh = fh
	return fuse.OK
}

func (f *bowlFS) Open(cancel <-chan struct{}, input *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	accMode := input.Flags & syscall.O_ACCMODE
	writable := accMode != syscall.O_RDONLY || input.Flags&syscall.O_TRUNC != 0
	if writable && f.readOnly {
		return fuse.EROFS
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if _, err := f.client.VFSOpen(ctx, f.volID, f.mountID, input.NodeId); err != nil {
		return apiErrToStatus(err)
	}

	f.mu.Lock()
	fh := f.nextFH
	f.nextFH++
	f.openCount[input.NodeId]++
	f.mu.Unlock()

	out.Fh = fh
	if f.isCommit {
		out.OpenFlags = fuse.FOPEN_KEEP_CACHE
	} else if f.readOnly {
		out.OpenFlags = fuse.FOPEN_DIRECT_IO
	}
	return fuse.OK
}

func (f *bowlFS) Read(cancel <-chan struct{}, input *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if st := f.flushIno(ctx, input.NodeId); !st.Ok() {
		return nil, st
	}
	data, err := f.client.VFSReadData(ctx, f.volID, f.mountID, input.NodeId, int64(input.Offset), int64(len(buf)))
	if err != nil {
		return nil, apiErrToStatus(err)
	}
	return fuse.ReadResultData(data), fuse.OK
}

func (f *bowlFS) Write(cancel <-chan struct{}, input *fuse.WriteIn, data []byte) (uint32, fuse.Status) {
	if f.readOnly {
		return 0, fuse.EROFS
	}
	if len(data) == 0 {
		return 0, fuse.OK
	}

	db := f.getDirtyBuf(input.NodeId, true)
	db.mu.Lock()
	defer db.mu.Unlock()

	db.put(int64(input.Offset), data)
	if db.totalBytes >= writeBufFlushSize {
		ctx, stop := f.reqCtx(cancel)
		defer stop()
		if st := f.flushLocked(ctx, input.NodeId, db); !st.Ok() {
			return 0, st
		}
	}
	return uint32(len(data)), fuse.OK
}

func (f *bowlFS) Flush(cancel <-chan struct{}, input *fuse.FlushIn) fuse.Status {
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if st := f.flushIno(ctx, input.NodeId); !st.Ok() {
		return st
	}
	if !f.readOnly && input.LockOwner != 0 {
		key := plockKey{ino: input.NodeId, owner: input.LockOwner}
		f.mu.Lock()
		_, hasPlock := f.plockOwners[key]
		delete(f.plockOwners, key)
		f.mu.Unlock()
		if hasPlock {
			if err := f.client.VFSSetlk(ctx, f.volID, f.mountID, api.VFSSetlkRequest{
				Ino:  input.NodeId,
				Lock: api.VFSPlock{Owner: input.LockOwner, Type: api.VFSLockUnlock, Start: 0, End: math.MaxInt64},
			}); err != nil {
				return apiErrToStatus(err)
			}
		}
	}
	return fuse.OK
}

func (f *bowlFS) Fsync(cancel <-chan struct{}, input *fuse.FsyncIn) fuse.Status {
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	return f.flushIno(ctx, input.NodeId)
}

func (f *bowlFS) Release(_ <-chan struct{}, input *fuse.ReleaseIn) {
	ctx, cancel := context.WithTimeout(context.Background(), mountCleanupTimeout)
	defer cancel()

	_ = f.flushIno(ctx, input.NodeId)
	if !f.readOnly && input.ReleaseFlags&fuse.FUSE_RELEASE_FLOCK_UNLOCK != 0 {
		_ = f.client.VFSFlock(ctx, f.volID, f.mountID, api.VFSFlockRequest{
			Ino:   input.NodeId,
			Owner: input.LockOwner,
			Type:  api.VFSLockUnlock,
		})
	}
	_ = f.client.VFSRelease(ctx, f.volID, f.mountID, input.NodeId)

	f.mu.Lock()
	if f.openCount[input.NodeId] <= 1 {
		delete(f.openCount, input.NodeId)
		delete(f.wbufs, input.NodeId)
	} else {
		f.openCount[input.NodeId]--
	}
	f.mu.Unlock()
}

func (f *bowlFS) OpenDir(cancel <-chan struct{}, input *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	entries, err := f.client.VFSReadDir(ctx, f.volID, f.mountID, input.NodeId, true)
	if err != nil {
		return apiErrToStatus(err)
	}
	f.mu.Lock()
	fh := f.nextFH
	f.nextFH++
	f.dirs[fh] = entries
	f.mu.Unlock()
	out.Fh = fh
	return fuse.OK
}

func (f *bowlFS) ReadDir(_ <-chan struct{}, input *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	f.mu.Lock()
	entries, ok := f.dirs[input.Fh]
	f.mu.Unlock()
	if !ok {
		return fuse.EBADF
	}
	for i := int(input.Offset); i < len(entries); i++ {
		e := entries[i]
		if !out.AddDirEntry(fuse.DirEntry{
			Name: e.Name,
			Ino:  e.Ino,
			Mode: fuseMode(e.Kind, e.Attr.Mode),
			Off:  uint64(i + 1),
		}) {
			break
		}
	}
	return fuse.OK
}

func (f *bowlFS) ReadDirPlus(_ <-chan struct{}, input *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	f.mu.Lock()
	entries, ok := f.dirs[input.Fh]
	f.mu.Unlock()
	if !ok {
		return fuse.EBADF
	}
	for i := int(input.Offset); i < len(entries); i++ {
		e := entries[i]
		eo := out.AddDirLookupEntry(fuse.DirEntry{
			Name: e.Name,
			Ino:  e.Ino,
			Mode: fuseMode(e.Kind, e.Attr.Mode),
			Off:  uint64(i + 1),
		})
		if eo == nil {
			break
		}
		f.fillEntryOut(eo, *e.Attr)
	}
	return fuse.OK
}

func (f *bowlFS) ReleaseDir(input *fuse.ReleaseIn) {
	f.mu.Lock()
	delete(f.dirs, input.Fh)
	f.mu.Unlock()
}

func (f *bowlFS) Access(_ <-chan struct{}, input *fuse.AccessIn) fuse.Status {
	if f.readOnly && input.Mask&0x2 != 0 {
		return fuse.EROFS
	}
	return fuse.OK
}

func (f *bowlFS) StatFs(_ <-chan struct{}, _ *fuse.InHeader, out *fuse.StatfsOut) fuse.Status {
	out.Blocks = defaultStatfsBlocks
	out.Bfree = defaultStatfsBlocks
	out.Bavail = defaultStatfsBlocks
	out.Files = defaultStatfsFiles
	out.Ffree = defaultStatfsFiles
	out.Bsize = defaultBlockSize
	out.Frsize = defaultBlockSize
	out.NameLen = 255
	return fuse.OK
}

func fuseLockType(typ uint32) (uint8, bool) {
	switch typ {
	case syscall.F_UNLCK:
		return api.VFSLockUnlock, true
	case syscall.F_RDLCK:
		return api.VFSLockShared, true
	case syscall.F_WRLCK:
		return api.VFSLockExcl, true
	default:
		return 0, false
	}
}

func fuseMode(kind string, perm uint32) uint32 {
	p := perm & 0o7777
	switch kind {
	case "dir":
		return syscall.S_IFDIR | p
	case "symlink":
		return syscall.S_IFLNK | p
	default:
		return syscall.S_IFREG | p
	}
}

func apiErrToStatus(err error) fuse.Status {
	if errors.Is(err, context.Canceled) {
		return fuse.EINTR
	}
	apiErr, ok := errors.AsType[*client.APIError](err)
	if !ok {
		return fuse.EIO
	}
	switch apiErr.Code {
	case api.CodeNotFound:
		return fuse.ENOENT
	case api.CodeAlreadyExists:
		return fuse.Status(syscall.EEXIST)
	case api.CodeNotDir:
		return fuse.ENOTDIR
	case api.CodeIsDir:
		return fuse.EISDIR
	case api.CodeNotEmpty:
		return fuse.Status(syscall.ENOTEMPTY)
	case api.CodeWouldBlock:
		return fuse.Status(syscall.EAGAIN)
	case api.CodeReadOnly:
		return fuse.EROFS
	case api.CodeQuotaExceeded:
		return fuse.Status(syscall.ENOSPC)
	case api.CodeMountActive, api.CodeConflict:
		return fuse.EBUSY
	case api.CodeForbidden:
		return fuse.EACCES
	case api.CodeInvalidInput:
		return fuse.EINVAL
	default:
		return fuse.EIO
	}
}
