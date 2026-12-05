package vfs

import (
	"context"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/fsmodel"
)

type recordingCacheInvalidator struct {
	mu      sync.Mutex
	inodes  []uint64
	entries []EntryInvalidation
}

func (r *recordingCacheInvalidator) InodeNotify(node uint64, _, _ int64) fuse.Status {
	r.mu.Lock()
	r.inodes = append(r.inodes, node)
	r.mu.Unlock()
	return fuse.OK
}

func (r *recordingCacheInvalidator) EntryNotify(parent uint64, name string) fuse.Status {
	r.mu.Lock()
	r.entries = append(r.entries, EntryInvalidation{ParentIno: parent, Name: name})
	r.mu.Unlock()
	return fuse.OK
}

func (r *recordingCacheInvalidator) snapshot() ([]uint64, []EntryInvalidation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	inos := append([]uint64(nil), r.inodes...)
	ents := append([]EntryInvalidation(nil), r.entries...)
	return inos, ents
}

type blockingBackend struct {
	Backend
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingBackend) GetAttr(ctx context.Context, ino uint64) (fsmodel.Inode, error) {
	b.once.Do(func() {
		close(b.started)
	})
	select {
	case <-b.release:
	case <-ctx.Done():
		return fsmodel.Inode{}, ctx.Err()
	}
	return b.Backend.GetAttr(ctx, ino)
}

type switchableBackend struct {
	mu      sync.RWMutex
	current Backend
}

func (s *switchableBackend) set(b Backend) {
	s.mu.Lock()
	s.current = b
	s.mu.Unlock()
}

func (s *switchableBackend) get() Backend {
	s.mu.RLock()
	b := s.current
	s.mu.RUnlock()
	return b
}

func (s *switchableBackend) Lookup(ctx context.Context, parentIno uint64, name string) (fsmodel.Entry, fsmodel.Inode, error) {
	return s.get().Lookup(ctx, parentIno, name)
}

func (s *switchableBackend) GetAttr(ctx context.Context, ino uint64) (fsmodel.Inode, error) {
	return s.get().GetAttr(ctx, ino)
}

func (s *switchableBackend) SetAttr(ctx context.Context, ino uint64, req fsmodel.SetAttrReq) (fsmodel.Inode, error) {
	return s.get().SetAttr(ctx, ino, req)
}

func (s *switchableBackend) Create(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (fsmodel.Inode, error) {
	return s.get().Create(ctx, parentIno, name, mode, uid, gid)
}

func (s *switchableBackend) CreateTmpfile(ctx context.Context, parentIno uint64, mode, uid, gid uint32, exclusive bool) (fsmodel.Inode, error) {
	return s.get().CreateTmpfile(ctx, parentIno, mode, uid, gid, exclusive)
}

func (s *switchableBackend) Mkdir(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (fsmodel.Inode, error) {
	return s.get().Mkdir(ctx, parentIno, name, mode, uid, gid)
}

func (s *switchableBackend) Mknod(ctx context.Context, parentIno uint64, name string, mode, uid, gid, rdev uint32) (fsmodel.Inode, error) {
	return s.get().Mknod(ctx, parentIno, name, mode, uid, gid, rdev)
}

func (s *switchableBackend) Symlink(ctx context.Context, parentIno uint64, name, target string, uid, gid uint32) (fsmodel.Inode, error) {
	return s.get().Symlink(ctx, parentIno, name, target, uid, gid)
}

func (s *switchableBackend) Readlink(ctx context.Context, ino uint64) ([]byte, error) {
	return s.get().Readlink(ctx, ino)
}

func (s *switchableBackend) Link(ctx context.Context, ino, newParentIno uint64, newName string) (fsmodel.Inode, error) {
	return s.get().Link(ctx, ino, newParentIno, newName)
}

func (s *switchableBackend) Unlink(ctx context.Context, parentIno uint64, name string, openInClient bool) error {
	return s.get().Unlink(ctx, parentIno, name, openInClient)
}

func (s *switchableBackend) Rmdir(ctx context.Context, parentIno uint64, name string) error {
	return s.get().Rmdir(ctx, parentIno, name)
}

func (s *switchableBackend) Rename(ctx context.Context, req fsmodel.RenameReq) error {
	return s.get().Rename(ctx, req)
}

func (s *switchableBackend) ReadInto(ctx context.Context, ino uint64, offset int64, size int, dst []byte) ([]byte, error) {
	return s.get().ReadInto(ctx, ino, offset, size, dst)
}

func (s *switchableBackend) WriteWithOptions(ctx context.Context, ino uint64, offset int64, data []byte, opts fsmodel.WriteOptions) (int, fsmodel.Inode, error) {
	return s.get().WriteWithOptions(ctx, ino, offset, data, opts)
}

func (s *switchableBackend) Fsync(ctx context.Context, ino uint64) error {
	return s.get().Fsync(ctx, ino)
}

func (s *switchableBackend) FsyncDir(ctx context.Context, ino uint64) error {
	return s.get().FsyncDir(ctx, ino)
}

func (s *switchableBackend) Fallocate(ctx context.Context, ino, offset, length uint64, mode uint32) error {
	return s.get().Fallocate(ctx, ino, offset, length, mode)
}

func (s *switchableBackend) ReadDirPlusAfter(ctx context.Context, parentIno uint64, startAfterName string, limit uint32) ([]fsmodel.DirEntryPlus, error) {
	return s.get().ReadDirPlusAfter(ctx, parentIno, startAfterName, limit)
}

func (s *switchableBackend) StatFS(ctx context.Context) (fsmodel.StatFSResult, error) {
	return s.get().StatFS(ctx)
}

func (s *switchableBackend) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	return s.get().GetXattr(ctx, ino, name)
}

func (s *switchableBackend) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	return s.get().ListXattr(ctx, ino)
}

func (s *switchableBackend) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	return s.get().SetXattr(ctx, ino, name, value, flags)
}

func (s *switchableBackend) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	return s.get().RemoveXattr(ctx, ino, name)
}

func (s *switchableBackend) PurgeOrphanInode(ctx context.Context, ino uint64) error {
	return s.get().PurgeOrphanInode(ctx, ino)
}

func (s *switchableBackend) Sync(ctx context.Context) error {
	return s.get().Sync(ctx)
}

func (s *switchableBackend) BranchInfo(ctx context.Context) (fsmodel.BranchMeta, error) {
	return s.get().BranchInfo(ctx)
}

func TestC3Step21_RawFS_OpenInodes_SortedDeduplicatedAndExcludesVirtualStats(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	ctx := context.Background()

	mntRes, err := node.MountBranch(ctx, diskID, fsmodel.DefaultBranchName, false, false)
	require.NoError(t, err)
	mountID := uuid.MustParse(mntRes.Mount.ID)

	rawFS := NewRawFS(disk.NewBranchBackend(node, diskID, fsmodel.DefaultBranchName), FSConfig{
		DiskID:          diskID,
		Branch:          fsmodel.DefaultBranchName,
		MountID:         mountID,
		Epoch:           mntRes.Mount.WriterEpoch,
		EnableStatsFile: true,
	})

	require.Empty(t, rawFS.OpenInodes())

	var dirEntry fuse.EntryOut
	require.Equal(t, fuse.OK, rawFS.Mkdir(nil, &fuse.MkdirIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0o755,
	}, "sub", &dirEntry))

	var fileA, fileB fuse.CreateOut
	require.Equal(t, fuse.OK, rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "a.txt", &fileA))
	require.Equal(t, fuse.OK, rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: dirEntry.NodeId},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "b.txt", &fileB))

	var dupOpen fuse.OpenOut
	require.Equal(t, fuse.OK, rawFS.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: fileA.NodeId},
		Flags:    uint32(syscall.O_RDONLY),
	}, &dupOpen))

	var dirOpen fuse.OpenOut
	require.Equal(t, fuse.OK, rawFS.OpenDir(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: dirEntry.NodeId},
	}, &dirOpen))

	var statsOpen fuse.OpenOut
	require.Equal(t, fuse.OK, rawFS.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: VirtualStatsIno},
		Flags:    uint32(syscall.O_RDONLY),
	}, &statsOpen))

	got := rawFS.OpenInodes()
	want := []uint64{dirEntry.NodeId, fileA.NodeId, fileB.NodeId}
	require.Equal(t, want, got)

	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: fileA.NodeId}, Fh: dupOpen.Fh})
	require.Equal(t, want, rawFS.OpenInodes())

	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: fileA.NodeId}, Fh: fileA.Fh})
	require.Equal(t, []uint64{dirEntry.NodeId, fileB.NodeId}, rawFS.OpenInodes())

	rawFS.ReleaseDir(&fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: dirEntry.NodeId}, Fh: dirOpen.Fh})
	require.Equal(t, []uint64{fileB.NodeId}, rawFS.OpenInodes())

	rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: fileB.NodeId}, Fh: fileB.Fh})
	require.Empty(t, rawFS.OpenInodes())
}

func TestC3Step21_RawFS_QuiesceAndResume_DrainsInFlightParksNewAndRollsBackOnCancel(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	ctx := context.Background()

	mntRes, err := node.MountBranch(ctx, diskID, fsmodel.DefaultBranchName, false, false)
	require.NoError(t, err)
	mountID := uuid.MustParse(mntRes.Mount.ID)

	bb := &blockingBackend{
		Backend: disk.NewBranchBackend(node, diskID, fsmodel.DefaultBranchName),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	rawFS := NewRawFS(bb, FSConfig{
		DiskID:  diskID,
		Branch:  fsmodel.DefaultBranchName,
		MountID: mountID,
		Epoch:   mntRes.Mount.WriterEpoch,
	})

	inFlightDone := make(chan fuse.Status, 1)
	go func() {
		var out fuse.AttrOut
		inFlightDone <- rawFS.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}, &out)
	}()
	<-bb.started

	shortCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, rawFS.Quiesce(shortCtx), context.DeadlineExceeded)
	require.False(t, rawFS.IsQuiesced())

	quiesceDone := make(chan error, 1)
	go func() {
		quiesceDone <- rawFS.Quiesce(ctx)
	}()

	time.Sleep(30 * time.Millisecond)
	select {
	case err := <-quiesceDone:
		t.Fatalf("Quiesce returned early while in-flight op was still running: %v", err)
	default:
	}

	parkedDone := make(chan fuse.Status, 1)
	go func() {
		var out fuse.StatfsOut
		parkedDone <- rawFS.StatFs(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, &out)
	}()

	close(bb.release)
	require.Equal(t, fuse.OK, <-inFlightDone)
	require.NoError(t, <-quiesceDone)
	require.True(t, rawFS.IsQuiesced())

	select {
	case st := <-parkedDone:
		t.Fatalf("new op completed while RawFS was quiesced: %v", st)
	case <-time.After(40 * time.Millisecond):
	}

	rawFS.Resume()
	require.False(t, rawFS.IsQuiesced())
	require.Equal(t, fuse.OK, <-parkedDone)
}

func TestC3Step21_RawFS_ConcurrentResumeWhileQuiesceDrainsDoesNotHangQuiesce(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	ctx := context.Background()

	mntRes, err := node.MountBranch(ctx, diskID, fsmodel.DefaultBranchName, false, false)
	require.NoError(t, err)
	mountID := uuid.MustParse(mntRes.Mount.ID)

	bb := &blockingBackend{
		Backend: disk.NewBranchBackend(node, diskID, fsmodel.DefaultBranchName),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	rawFS := NewRawFS(bb, FSConfig{
		DiskID:  diskID,
		Branch:  fsmodel.DefaultBranchName,
		MountID: mountID,
		Epoch:   mntRes.Mount.WriterEpoch,
	})

	inFlightDone := make(chan fuse.Status, 1)
	go func() {
		var out fuse.AttrOut
		inFlightDone <- rawFS.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}, &out)
	}()
	<-bb.started

	qCtx, qCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer qCancel()
	quiesceDone := make(chan error, 1)
	go func() {
		quiesceDone <- rawFS.Quiesce(qCtx)
	}()

	time.Sleep(30 * time.Millisecond)

	resumeDone := make(chan struct{})
	go func() {
		defer close(resumeDone)
		rawFS.Resume()
	}()

	time.Sleep(30 * time.Millisecond)
	close(bb.release)

	require.Equal(t, fuse.OK, <-inFlightDone)
	require.NoError(t, <-quiesceDone, "Quiesce must not hang when Resume is called concurrently during drain")

	select {
	case <-resumeDone:
	case <-time.After(time.Second):
		t.Fatal("Resume did not complete after Quiesce finished")
	}
	require.False(t, rawFS.IsQuiesced())
}

func TestC3Step21_RawFS_SingleSourceSessionStateAndRebindCacheInvalidation(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	ctx := context.Background()

	mnt1, err := node.MountBranch(ctx, diskID, fsmodel.DefaultBranchName, false, false)
	require.NoError(t, err)
	mountID1 := uuid.MustParse(mnt1.Mount.ID)

	owner := NewSessionStateOwner(fsmodel.DefaultBranchName, mnt1.Mount.WriterEpoch, mountID1)
	inv := &recordingCacheInvalidator{}
	sw := &switchableBackend{current: disk.NewBranchBackend(node, diskID, fsmodel.DefaultBranchName)}

	rawFS := NewRawFS(sw, FSConfig{
		DiskID:           diskID,
		Branch:           fsmodel.DefaultBranchName,
		MountID:          mountID1,
		Epoch:            mnt1.Mount.WriterEpoch,
		SessionState:     owner,
		CacheInvalidator: inv,
	})

	var created fuse.CreateOut
	require.Equal(t, fuse.OK, rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "hello.txt", &created))

	n, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
	}, []byte("from-main"))
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(9), n)

	_, err = node.SealOnlineCommit(fsmodel.WithWriterEpoch(ctx, mnt1.Mount.WriterEpoch), diskID, fsmodel.DefaultBranchName, disk.SealOnlineCommitOptions{
		Message:        "seal-before-fork",
		PinnedOpenInos: rawFS.OpenInodes(),
	})
	require.NoError(t, err)

	forkMeta, err := node.ForkBranch(ctx, diskID, fsmodel.DefaultBranchName, "fork-b", uuid.Nil)
	require.NoError(t, err)
	require.NotEqual(t, mnt1.Mount.WriterEpoch, forkMeta.WriterEpoch)

	mnt2, err := node.ReattachBranch(ctx, diskID, "fork-b", false, forkMeta.WriterEpoch)
	require.NoError(t, err)
	mountID2 := uuid.MustParse(mnt2.Mount.ID)

	sw.set(disk.NewBranchBackend(node, diskID, "fork-b"))
	rawFS.RebindBranch("fork-b", mnt2.Mount.WriterEpoch, mountID2)

	state := rawFS.SessionState()
	require.Equal(t, "fork-b", state.Branch)
	require.Equal(t, mnt2.Mount.WriterEpoch, state.Epoch)
	require.Equal(t, mountID2, state.MountID)
	require.Equal(t, state, owner.Load())

	require.Equal(t, fuse.OK, rawFS.Flush(nil, &fuse.FlushIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
	}))
	require.False(t, rawFS.IsFenced(), "single-source session state must prevent ErrStaleEpoch self-fencing after rebind")

	n2, st2 := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: created.NodeId},
		Fh:       created.Fh,
		Offset:   9,
	}, []byte("-rebound"))
	require.Equal(t, fuse.OK, st2)
	require.Equal(t, uint32(8), n2)

	inos, ents := inv.snapshot()
	require.Contains(t, inos, uint64(fuse.FUSE_ROOT_ID))
	require.Contains(t, inos, created.NodeId)
	require.Contains(t, ents, EntryInvalidation{ParentIno: fuse.FUSE_ROOT_ID, Name: "hello.txt"})
}
