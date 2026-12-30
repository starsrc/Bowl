//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path"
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
	commitCacheTTL       = time.Hour
	rwBranchCacheTTL     = time.Second
	defaultStatfsBlocks  = 1 << 24
	defaultStatfsFiles   = 1 << 20
	defaultBlockSize     = 4096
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
	srv, err := fuse.NewServer(fs, opts.Mountpoint, &fuse.MountOptions{
		AllowOther:    opts.AllowOther,
		FsName:        "bowl:" + opts.VolumeID,
		Name:          "bowl",
		DisableXAttrs: true,
		MaxWrite:      fuseMaxWrite,
	})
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
				_, _ = c.HeartbeatMount(hbCtx, opts.VolumeID, mountInfo.ID, api.HeartbeatMountRequest{})
				cancel()
			}
		}
	}()

	if onReady != nil {
		onReady(mountInfo)
	}

	select {
	case <-ctx.Done():
		_ = srv.Unmount()
		<-serveDone
	case <-serveDone:
	}

	cleanupCtx, cancel := context.WithTimeout(context.Background(), mountCleanupTimeout)
	fs.mu.Lock()
	var dirtyHandles []*openFile
	for _, of := range fs.files {
		if of.writable {
			dirtyHandles = append(dirtyHandles, of)
		}
	}
	fs.mu.Unlock()
	for _, of := range dirtyHandles {
		_ = fs.flushHandle(cleanupCtx, of)
	}
	cancel()

	close(hbStop)
	hbWG.Wait()
	release()
	return nil
}

type openFile struct {
	mu       sync.Mutex
	ino      uint64
	writable bool
	tmp      *os.File
	hydrated bool
	dirty    bool
	unlinked bool
	mode     uint32
	attr     api.FileAttrInfo
}

type openDir struct {
	dirPath string
	entries []api.DirEntryInfo
}

type bowlFS struct {
	fuse.RawFileSystem
	client   *client.Client
	volID    string
	ref      string
	branch   string
	mountID  string
	readOnly bool
	isCommit bool
	entryTTL time.Duration
	attrTTL  time.Duration

	mu        sync.Mutex
	nextIno   uint64
	inoToPath map[uint64]string
	pathToIno map[string]uint64
	nlookup   map[uint64]uint64
	unlinked  map[uint64]bool
	nextFH    uint64
	files     map[uint64]*openFile
	dirs      map[uint64]*openDir
}

func newBowlFS(c *client.Client, m api.MountInfo) *bowlFS {
	ref := m.Branch
	isCommit := false
	if m.CommitID != "" {
		ref = m.CommitID
		isCommit = true
	}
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
		ref:           ref,
		branch:        m.Branch,
		mountID:       m.ID,
		readOnly:      readOnly,
		isCommit:      isCommit,
		entryTTL:      entryTTL,
		attrTTL:       attrTTL,
		nextIno:       2,
		inoToPath:     map[uint64]string{1: "/"},
		pathToIno:     map[string]uint64{"/": 1},
		nlookup:       map[uint64]uint64{1: 1},
		unlinked:      make(map[uint64]bool),
		nextFH:        1,
		files:         make(map[uint64]*openFile),
		dirs:          make(map[uint64]*openDir),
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

func (f *bowlFS) pathOf(ino uint64) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unlinked[ino] {
		return "", false
	}
	p, ok := f.inoToPath[ino]
	return p, ok
}

func (f *bowlFS) lookupIno(p string, incLookup bool) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ino, ok := f.pathToIno[p]; ok {
		if incLookup {
			f.nlookup[ino]++
		}
		return ino
	}
	ino := f.nextIno
	f.nextIno++
	f.inoToPath[ino] = p
	f.pathToIno[p] = ino
	if incLookup {
		f.nlookup[ino] = 1
	}
	return ino
}

func (f *bowlFS) getFile(fh uint64) *openFile {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.files[fh]
}

func (f *bowlFS) unlinkPathLocked(p string) {
	ino, ok := f.pathToIno[p]
	if !ok {
		return
	}
	delete(f.pathToIno, p)
	f.unlinked[ino] = true
	for _, of := range f.files {
		if of.ino == ino {
			of.mu.Lock()
			of.unlinked = true
			of.mu.Unlock()
		}
	}
}

func (f *bowlFS) renameInoPrefix(oldPath, newPath string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unlinkPathLocked(newPath)
	prefix := oldPath + "/"
	for ino, p := range f.inoToPath {
		if f.unlinked[ino] {
			continue
		}
		var updated string
		if p == oldPath {
			updated = newPath
		} else if strings.HasPrefix(p, prefix) {
			updated = newPath + strings.TrimPrefix(p, oldPath)
		} else {
			continue
		}
		delete(f.pathToIno, p)
		f.inoToPath[ino] = updated
		f.pathToIno[updated] = ino
	}
}

func (f *bowlFS) findActiveWriteHandle(ino uint64) *openFile {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, of := range f.files {
		if of.ino == ino && of.writable {
			return of
		}
	}
	return nil
}

func (f *bowlFS) applyOpenFileSize(out *fuse.Attr, of *openFile) {
	if of == nil {
		return
	}
	of.mu.Lock()
	if of.hydrated && of.tmp != nil {
		if st, err := of.tmp.Stat(); err == nil {
			out.Size = uint64(st.Size())
			out.Blocks = (out.Size + 511) / 512
		}
	}
	of.mu.Unlock()
}

func (f *bowlFS) fillUnlinkedAttr(out *fuse.Attr, ino uint64, of *openFile) {
	of.mu.Lock()
	attr := of.attr
	if of.tmp != nil {
		if st, err := of.tmp.Stat(); err == nil {
			attr.Size = st.Size()
		}
	}
	f.fillAttr(out, ino, attr)
	out.Nlink = 0
	of.mu.Unlock()
}

func (f *bowlFS) fillAttr(out *fuse.Attr, ino uint64, a api.FileAttrInfo) {
	out.Ino = ino
	out.Size = uint64(max(a.Size, 0))
	out.Blocks = (out.Size + 511) / 512
	out.Blksize = defaultBlockSize
	out.Owner = fuse.Owner{Uid: a.UID, Gid: a.GID}
	out.Mode = fuseMode(a.Kind, a.Mode)
	if a.Kind == "dir" {
		out.Nlink = 2
	} else {
		out.Nlink = 1
	}
	mt := a.Mtime
	if mt.IsZero() {
		mt = time.Now()
	}
	ct := a.Ctime
	if ct.IsZero() {
		ct = mt
	}
	out.Atime = uint64(mt.Unix())
	out.Atimensec = uint32(mt.Nanosecond())
	out.Mtime = uint64(mt.Unix())
	out.Mtimensec = uint32(mt.Nanosecond())
	out.Ctime = uint64(ct.Unix())
	out.Ctimensec = uint32(ct.Nanosecond())
}

func (f *bowlFS) fillEntryOut(out *fuse.EntryOut, ino uint64, a api.FileAttrInfo) {
	out.NodeId = ino
	out.Generation = 1
	out.SetEntryTimeout(f.entryTTL)
	out.SetAttrTimeout(f.attrTTL)
	f.fillAttr(&out.Attr, ino, a)
}

func (f *bowlFS) Lookup(cancel <-chan struct{}, header *fuse.InHeader, name string, out *fuse.EntryOut) fuse.Status {
	parentPath, ok := f.pathOf(header.NodeId)
	if !ok {
		return fuse.ENOENT
	}
	childPath := path.Join(parentPath, name)
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	attr, err := f.client.StatPath(ctx, f.volID, f.ref, childPath)
	if err != nil {
		return apiErrToStatus(err)
	}
	ino := f.lookupIno(childPath, true)
	f.fillEntryOut(out, ino, attr)
	f.applyOpenFileSize(&out.Attr, f.findActiveWriteHandle(ino))
	return fuse.OK
}

func (f *bowlFS) Forget(nodeid, nlookup uint64) {
	if nodeid == 1 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if cur := f.nlookup[nodeid]; cur <= nlookup {
		delete(f.nlookup, nodeid)
		if p, ok := f.inoToPath[nodeid]; ok {
			if f.pathToIno[p] == nodeid {
				delete(f.pathToIno, p)
			}
			delete(f.inoToPath, nodeid)
		}
		delete(f.unlinked, nodeid)
	} else {
		f.nlookup[nodeid] = cur - nlookup
	}
}

func (f *bowlFS) GetAttr(cancel <-chan struct{}, input *fuse.GetAttrIn, out *fuse.AttrOut) fuse.Status {
	out.SetTimeout(f.attrTTL)
	if input.Flags()&fuse.FUSE_GETATTR_FH != 0 {
		if of := f.getFile(input.Fh()); of != nil {
			of.mu.Lock()
			unlinked := of.unlinked
			of.mu.Unlock()
			if unlinked {
				f.fillUnlinkedAttr(&out.Attr, of.ino, of)
				return fuse.OK
			}
		}
	}

	p, ok := f.pathOf(input.NodeId)
	if !ok {
		if of := f.findActiveWriteHandle(input.NodeId); of != nil {
			f.fillUnlinkedAttr(&out.Attr, input.NodeId, of)
			return fuse.OK
		}
		return fuse.ENOENT
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	attr, err := f.client.StatPath(ctx, f.volID, f.ref, p)
	if err != nil {
		return apiErrToStatus(err)
	}
	f.fillAttr(&out.Attr, input.NodeId, attr)
	f.applyOpenFileSize(&out.Attr, f.findActiveWriteHandle(input.NodeId))
	return fuse.OK
}

func (f *bowlFS) SetAttr(cancel <-chan struct{}, input *fuse.SetAttrIn, out *fuse.AttrOut) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	out.SetTimeout(f.attrTTL)
	ctx, stop := f.reqCtx(cancel)
	defer stop()

	var of *openFile
	if fh, ok := input.GetFh(); ok {
		of = f.getFile(fh)
	}
	if of == nil {
		of = f.findActiveWriteHandle(input.NodeId)
	}

	req := api.SetAttrRequest{Branch: f.branch}
	hasMeta := false
	if newSize, ok := input.GetSize(); ok {
		if of != nil {
			of.mu.Lock()
			if err := f.ensureHydratedLocked(ctx, of); err != nil {
				of.mu.Unlock()
				return apiErrToStatus(err)
			}
			if err := of.tmp.Truncate(int64(newSize)); err != nil {
				of.mu.Unlock()
				return fuse.EIO
			}
			of.dirty = true
			of.attr.Size = int64(newSize)
			unlinked := of.unlinked
			of.mu.Unlock()
			if unlinked {
				f.fillUnlinkedAttr(&out.Attr, input.NodeId, of)
				return fuse.OK
			}
		} else {
			p, exists := f.pathOf(input.NodeId)
			if !exists {
				return fuse.ENOENT
			}
			if newSize == 0 {
				sz := int64(0)
				req.Size = &sz
				hasMeta = true
			} else {
				tmp, err := os.CreateTemp("", "bowl-fuse-trunc-*")
				if err != nil {
					return fuse.EIO
				}
				tmpName := tmp.Name()
				rc, err := f.client.ReadFile(ctx, f.volID, f.ref, p)
				if err != nil {
					_ = tmp.Close()
					_ = os.Remove(tmpName)
					return apiErrToStatus(err)
				}
				_, copyErr := io.Copy(tmp, rc)
				_ = rc.Close()
				if copyErr == nil {
					copyErr = tmp.Truncate(int64(newSize))
				}
				if copyErr == nil {
					_, copyErr = tmp.Seek(0, io.SeekStart)
				}
				if copyErr != nil {
					_ = tmp.Close()
					_ = os.Remove(tmpName)
					return fuse.EIO
				}
				mkdirParents := false
				_, putErr := f.client.WriteFileStream(ctx, f.volID, f.branch, p, tmp, client.PathWriteOptions{
					MountID:      f.mountID,
					MkdirParents: &mkdirParents,
				})
				_ = tmp.Close()
				_ = os.Remove(tmpName)
				if putErr != nil {
					return apiErrToStatus(putErr)
				}
			}
		}
	}

	if mode, ok := input.GetMode(); ok {
		req.Mode = &mode
		hasMeta = true
		if of != nil {
			of.mu.Lock()
			of.mode = mode
			of.attr.Mode = mode
			of.mu.Unlock()
		}
	}
	if uid, ok := input.GetUID(); ok {
		req.UID = &uid
		hasMeta = true
	}
	if gid, ok := input.GetGID(); ok {
		req.GID = &gid
		hasMeta = true
	}
	if mt, ok := input.GetMTime(); ok {
		u := mt.UTC()
		req.Mtime = &u
		hasMeta = true
	}

	p, exists := f.pathOf(input.NodeId)
	if !exists {
		if of != nil {
			f.fillUnlinkedAttr(&out.Attr, input.NodeId, of)
			return fuse.OK
		}
		return fuse.ENOENT
	}

	var attr api.FileAttrInfo
	var err error
	if hasMeta {
		req.Path = p
		attr, err = f.client.SetAttr(ctx, f.volID, req, f.mountID)
	} else {
		attr, err = f.client.StatPath(ctx, f.volID, f.ref, p)
	}
	if err != nil {
		return apiErrToStatus(err)
	}
	f.fillAttr(&out.Attr, input.NodeId, attr)
	f.applyOpenFileSize(&out.Attr, of)
	return fuse.OK
}

func (f *bowlFS) Mkdir(cancel <-chan struct{}, input *fuse.MkdirIn, name string, out *fuse.EntryOut) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	parentPath, ok := f.pathOf(input.NodeId)
	if !ok {
		return fuse.ENOENT
	}
	childPath := path.Join(parentPath, name)
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	attr, err := f.client.Mkdir(ctx, f.volID, api.MkdirRequest{
		Branch: f.branch,
		Path:   childPath,
		Mode:   input.Mode & 0o7777,
	}, f.mountID)
	if err != nil {
		return apiErrToStatus(err)
	}
	ino := f.lookupIno(childPath, true)
	f.fillEntryOut(out, ino, attr)
	return fuse.OK
}

func (f *bowlFS) Symlink(cancel <-chan struct{}, header *fuse.InHeader, pointedTo string, linkName string, out *fuse.EntryOut) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	parentPath, ok := f.pathOf(header.NodeId)
	if !ok {
		return fuse.ENOENT
	}
	childPath := path.Join(parentPath, linkName)
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	attr, err := f.client.Symlink(ctx, f.volID, api.SymlinkRequest{
		Branch: f.branch,
		Path:   childPath,
		Target: pointedTo,
	}, f.mountID)
	if err != nil {
		return apiErrToStatus(err)
	}
	ino := f.lookupIno(childPath, true)
	f.fillEntryOut(out, ino, attr)
	return fuse.OK
}

func (f *bowlFS) Readlink(cancel <-chan struct{}, header *fuse.InHeader) ([]byte, fuse.Status) {
	p, ok := f.pathOf(header.NodeId)
	if !ok {
		return nil, fuse.ENOENT
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	attr, err := f.client.StatPath(ctx, f.volID, f.ref, p)
	if err != nil {
		return nil, apiErrToStatus(err)
	}
	if attr.Kind != "symlink" {
		return nil, fuse.EINVAL
	}
	return []byte(attr.SymlinkTarget), fuse.OK
}

func (f *bowlFS) Unlink(cancel <-chan struct{}, header *fuse.InHeader, name string) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	parentPath, ok := f.pathOf(header.NodeId)
	if !ok {
		return fuse.ENOENT
	}
	childPath := path.Join(parentPath, name)
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	recursive := false
	if _, err := f.client.DeletePath(ctx, f.volID, f.branch, childPath, client.PathDeleteOptions{
		MountID:   f.mountID,
		Recursive: &recursive,
		OnlyFile:  true,
	}); err != nil {
		return apiErrToStatus(err)
	}
	f.mu.Lock()
	f.unlinkPathLocked(childPath)
	f.mu.Unlock()
	return fuse.OK
}

func (f *bowlFS) Rmdir(cancel <-chan struct{}, header *fuse.InHeader, name string) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	parentPath, ok := f.pathOf(header.NodeId)
	if !ok {
		return fuse.ENOENT
	}
	childPath := path.Join(parentPath, name)
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	recursive := false
	if _, err := f.client.DeletePath(ctx, f.volID, f.branch, childPath, client.PathDeleteOptions{
		MountID:   f.mountID,
		Recursive: &recursive,
		OnlyDir:   true,
	}); err != nil {
		return apiErrToStatus(err)
	}
	f.mu.Lock()
	f.unlinkPathLocked(childPath)
	f.mu.Unlock()
	return fuse.OK
}

func (f *bowlFS) Rename(cancel <-chan struct{}, input *fuse.RenameIn, oldName string, newName string) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	if input.Flags != 0 {
		return fuse.EINVAL
	}
	oldParent, ok := f.pathOf(input.NodeId)
	if !ok {
		return fuse.ENOENT
	}
	newParent, ok := f.pathOf(input.Newdir)
	if !ok {
		return fuse.ENOENT
	}
	oldPath := path.Join(oldParent, oldName)
	newPath := path.Join(newParent, newName)
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	if err := f.client.Rename(ctx, f.volID, api.RenameRequest{
		Branch:  f.branch,
		OldPath: oldPath,
		NewPath: newPath,
	}, f.mountID); err != nil {
		return apiErrToStatus(err)
	}
	f.renameInoPrefix(oldPath, newPath)
	return fuse.OK
}

func (f *bowlFS) Create(cancel <-chan struct{}, input *fuse.CreateIn, name string, out *fuse.CreateOut) fuse.Status {
	if f.readOnly {
		return fuse.EROFS
	}
	parentPath, ok := f.pathOf(input.NodeId)
	if !ok {
		return fuse.ENOENT
	}
	childPath := path.Join(parentPath, name)
	mode := input.Mode & 0o7777
	if mode == 0 {
		mode = 0o644
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	mkdirParents := false
	if _, err := f.client.WriteFileStream(ctx, f.volID, f.branch, childPath, http.NoBody, client.PathWriteOptions{
		Mode:         mode,
		MountID:      f.mountID,
		MkdirParents: &mkdirParents,
	}); err != nil {
		return apiErrToStatus(err)
	}
	attr, err := f.client.StatPath(ctx, f.volID, f.ref, childPath)
	if err != nil {
		return apiErrToStatus(err)
	}
	tmp, err := os.CreateTemp("", "bowl-fuse-*")
	if err != nil {
		return fuse.EIO
	}
	ino := f.lookupIno(childPath, true)
	of := &openFile{
		ino:      ino,
		writable: true,
		tmp:      tmp,
		hydrated: true,
		mode:     mode,
		attr:     attr,
	}
	f.mu.Lock()
	fh := f.nextFH
	f.nextFH++
	f.files[fh] = of
	f.mu.Unlock()

	f.fillEntryOut(&out.EntryOut, ino, attr)
	out.Fh = fh
	return fuse.OK
}

func (f *bowlFS) Open(cancel <-chan struct{}, input *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	p, ok := f.pathOf(input.NodeId)
	if !ok {
		return fuse.ENOENT
	}
	accMode := input.Flags & syscall.O_ACCMODE
	writable := accMode != syscall.O_RDONLY || input.Flags&syscall.O_TRUNC != 0
	if writable && f.readOnly {
		return fuse.EROFS
	}

	of := &openFile{
		ino:      input.NodeId,
		writable: writable,
	}
	if writable {
		ctx, stop := f.reqCtx(cancel)
		attr, err := f.client.StatPath(ctx, f.volID, f.ref, p)
		stop()
		if err != nil {
			return apiErrToStatus(err)
		}
		tmp, err := os.CreateTemp("", "bowl-fuse-*")
		if err != nil {
			return fuse.EIO
		}
		of.tmp = tmp
		of.mode = attr.Mode
		of.attr = attr
		if input.Flags&syscall.O_TRUNC != 0 {
			of.hydrated = true
			of.dirty = true
			of.attr.Size = 0
		}
	} else {
		if f.isCommit {
			out.OpenFlags = fuse.FOPEN_KEEP_CACHE
		} else if f.readOnly {
			out.OpenFlags = fuse.FOPEN_DIRECT_IO
		}
	}

	f.mu.Lock()
	fh := f.nextFH
	f.nextFH++
	f.files[fh] = of
	f.mu.Unlock()
	out.Fh = fh
	return fuse.OK
}

func (f *bowlFS) ensureHydratedLocked(ctx context.Context, of *openFile) error {
	if of.hydrated {
		return nil
	}
	p, ok := f.pathOf(of.ino)
	if !ok {
		of.hydrated = true
		return nil
	}
	rc, err := f.client.ReadFile(ctx, f.volID, f.ref, p)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(of.tmp, rc)
	_ = rc.Close()
	if copyErr != nil {
		return copyErr
	}
	of.hydrated = true
	return nil
}

func (f *bowlFS) Read(cancel <-chan struct{}, input *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	of := f.getFile(input.Fh)
	if of == nil {
		return nil, fuse.EBADF
	}

	of.mu.Lock()
	if of.writable && of.hydrated && of.tmp != nil {
		n, err := of.tmp.ReadAt(buf, int64(input.Offset))
		of.mu.Unlock()
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fuse.EIO
		}
		return fuse.ReadResultData(buf[:n]), fuse.OK
	}
	of.mu.Unlock()

	p, ok := f.pathOf(input.NodeId)
	if !ok {
		return nil, fuse.ENOENT
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	data, _, err := f.client.ReadFileRange(ctx, f.volID, f.ref, p, int64(input.Offset), int64(len(buf)))
	if err != nil {
		return nil, apiErrToStatus(err)
	}
	return fuse.ReadResultData(data), fuse.OK
}

func (f *bowlFS) Write(cancel <-chan struct{}, input *fuse.WriteIn, data []byte) (uint32, fuse.Status) {
	if f.readOnly {
		return 0, fuse.EROFS
	}
	of := f.getFile(input.Fh)
	if of == nil || !of.writable || of.tmp == nil {
		return 0, fuse.EBADF
	}

	ctx, stop := f.reqCtx(cancel)
	defer stop()

	of.mu.Lock()
	defer of.mu.Unlock()
	if err := f.ensureHydratedLocked(ctx, of); err != nil {
		return 0, apiErrToStatus(err)
	}
	n, err := of.tmp.WriteAt(data, int64(input.Offset))
	if err != nil {
		return 0, fuse.EIO
	}
	of.dirty = true
	if end := int64(input.Offset) + int64(n); end > of.attr.Size {
		of.attr.Size = end
	}
	return uint32(n), fuse.OK
}

func (f *bowlFS) flushHandle(ctx context.Context, of *openFile) fuse.Status {
	of.mu.Lock()
	defer of.mu.Unlock()
	if !of.writable || !of.dirty || of.unlinked || of.tmp == nil {
		return fuse.OK
	}
	p, ok := f.pathOf(of.ino)
	if !ok {
		of.unlinked = true
		of.dirty = false
		return fuse.OK
	}
	if _, err := of.tmp.Seek(0, io.SeekStart); err != nil {
		return fuse.EIO
	}
	mkdirParents := false
	if _, err := f.client.WriteFileStream(ctx, f.volID, f.branch, p, of.tmp, client.PathWriteOptions{
		Mode:         of.mode,
		MountID:      f.mountID,
		MkdirParents: &mkdirParents,
	}); err != nil {
		return apiErrToStatus(err)
	}
	of.dirty = false
	return fuse.OK
}

func (f *bowlFS) Flush(cancel <-chan struct{}, input *fuse.FlushIn) fuse.Status {
	of := f.getFile(input.Fh)
	if of == nil {
		return fuse.OK
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	return f.flushHandle(ctx, of)
}

func (f *bowlFS) Fsync(cancel <-chan struct{}, input *fuse.FsyncIn) fuse.Status {
	of := f.getFile(input.Fh)
	if of == nil {
		return fuse.OK
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	return f.flushHandle(ctx, of)
}

func (f *bowlFS) Release(_ <-chan struct{}, input *fuse.ReleaseIn) {
	f.mu.Lock()
	of := f.files[input.Fh]
	delete(f.files, input.Fh)
	f.mu.Unlock()
	if of == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), mountCleanupTimeout)
	_ = f.flushHandle(ctx, of)
	cancel()

	of.mu.Lock()
	if of.tmp != nil {
		name := of.tmp.Name()
		_ = of.tmp.Close()
		_ = os.Remove(name)
		of.tmp = nil
	}
	of.mu.Unlock()
}

func (f *bowlFS) OpenDir(cancel <-chan struct{}, input *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	dirPath, ok := f.pathOf(input.NodeId)
	if !ok {
		return fuse.ENOENT
	}
	ctx, stop := f.reqCtx(cancel)
	defer stop()
	entries, err := f.client.ReadDir(ctx, f.volID, f.ref, dirPath)
	if err != nil {
		return apiErrToStatus(err)
	}
	f.mu.Lock()
	fh := f.nextFH
	f.nextFH++
	f.dirs[fh] = &openDir{dirPath: dirPath, entries: entries}
	f.mu.Unlock()
	out.Fh = fh
	return fuse.OK
}

func (f *bowlFS) ReadDir(_ <-chan struct{}, input *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	f.mu.Lock()
	od := f.dirs[input.Fh]
	f.mu.Unlock()
	if od == nil {
		return fuse.EBADF
	}
	for i := int(input.Offset); i < len(od.entries); i++ {
		e := od.entries[i]
		childPath := path.Join(od.dirPath, e.Name)
		ino := f.lookupIno(childPath, false)
		if !out.AddDirEntry(fuse.DirEntry{
			Name: e.Name,
			Ino:  ino,
			Mode: fuseMode(e.Kind, e.Mode),
			Off:  uint64(i + 1),
		}) {
			break
		}
	}
	return fuse.OK
}

func (f *bowlFS) ReadDirPlus(_ <-chan struct{}, input *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	f.mu.Lock()
	od := f.dirs[input.Fh]
	f.mu.Unlock()
	if od == nil {
		return fuse.EBADF
	}
	for i := int(input.Offset); i < len(od.entries); i++ {
		e := od.entries[i]
		childPath := path.Join(od.dirPath, e.Name)
		ino := f.lookupIno(childPath, true)
		eo := out.AddDirLookupEntry(fuse.DirEntry{
			Name: e.Name,
			Ino:  ino,
			Mode: fuseMode(e.Kind, e.Mode),
			Off:  uint64(i + 1),
		})
		if eo == nil {
			f.Forget(ino, 1)
			break
		}
		f.fillEntryOut(eo, ino, api.FileAttrInfo{
			Kind:          e.Kind,
			Mode:          e.Mode,
			UID:           e.UID,
			GID:           e.GID,
			Size:          e.Size,
			Mtime:         e.Mtime,
			Ctime:         e.Ctime,
			SymlinkTarget: e.SymlinkTarget,
		})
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

func fuseMode(kind string, perm uint32) uint32 {
	p := perm & 0o7777
	switch kind {
	case "dir":
		if p == 0 {
			p = 0o755
		}
		return syscall.S_IFDIR | p
	case "symlink":
		if p == 0 {
			p = 0o777
		}
		return syscall.S_IFLNK | p
	default:
		if p == 0 {
			p = 0o644
		}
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
	if apiErr.StatusCode == http.StatusRequestEntityTooLarge || apiErr.Code == api.CodeQuotaExceeded {
		return fuse.Status(syscall.ENOSPC)
	}
	msg := strings.ToLower(apiErr.Message)
	switch apiErr.Code {
	case api.CodeNotFound:
		return fuse.ENOENT
	case api.CodeAlreadyExists:
		return fuse.Status(syscall.EEXIST)
	case api.CodeMountActive:
		return fuse.EBUSY
	case api.CodeForbidden:
		return fuse.EACCES
	case api.CodeConflict:
		if strings.Contains(msg, "not empty") {
			return fuse.Status(syscall.ENOTEMPTY)
		}
		return fuse.EBUSY
	case api.CodeInvalidInput:
		switch {
		case strings.Contains(msg, "not a directory"):
			return fuse.ENOTDIR
		case strings.Contains(msg, "is a directory"):
			return fuse.EISDIR
		default:
			return fuse.EINVAL
		}
	}
	switch apiErr.StatusCode {
	case http.StatusNotFound:
		return fuse.ENOENT
	case http.StatusForbidden:
		return fuse.EACCES
	case http.StatusConflict:
		return fuse.EBUSY
	case http.StatusBadRequest:
		return fuse.EINVAL
	default:
		return fuse.EIO
	}
}
