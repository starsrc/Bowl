package vfs

import (
	"context"
	"encoding/binary"
	"fmt"
	"runtime"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

type testVFSEnv struct {
	node   *disk.NodeStore
	diskID uuid.UUID
	epoch  uint64
	fs     *RawFS
	now    *time.Time
}

func newTestVFSEnv(t *testing.T, cfgOverride func(*FSConfig)) *testVFSEnv {
	t.Helper()
	cur := time.Date(2026, 5, 1, 9, 0, 0, 0, time.UTC)
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir: t.TempDir(),
		Now:     func() time.Time { return cur },
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	info, err := node.CreateDisk(ctx, "vfs-test", 1<<30)
	require.NoError(t, err)
	diskID, err := uuid.Parse(info.DiskID)
	require.NoError(t, err)

	cfg := FSConfig{
		DiskID:          diskID,
		Branch:          disk.DefaultBranchName,
		EnableStatsFile: true,
	}
	if cfgOverride != nil {
		cfgOverride(&cfg)
	}
	mntRes, err := node.MountBranch(ctx, diskID, cfg.Branch, cfg.ReadOnly, false)
	require.NoError(t, err)
	mntID, err := uuid.Parse(mntRes.Mount.ID)
	require.NoError(t, err)
	cfg.MountID = mntID
	cfg.Epoch = mntRes.Mount.WriterEpoch

	return &testVFSEnv{
		node:   node,
		diskID: diskID,
		epoch:  cfg.Epoch,
		fs:     NewRawFS(disk.NewBranchBackend(node, cfg.DiskID, cfg.Branch), cfg),
		now:    &cur,
	}
}

func TestStep26_BuildMountOptions_Capabilities(t *testing.T) {
	id := uuid.New()
	rwOpts := BuildMountOptions(FSConfig{DiskID: id, Branch: "main", ReadOnly: false})
	require.NotZero(t, rwOpts.ExtraCapabilities&fuse.CAP_WRITEBACK_CACHE)
	require.NotZero(t, rwOpts.DisabledCapabilities&fuse.CAP_PASSTHROUGH)
	require.Zero(t, rwOpts.DisabledCapabilities&fuse.CAP_WRITEBACK_CACHE)
	if runtime.GOOS == "linux" {
		require.NotZero(t, rwOpts.ExtraCapabilities&capHandleKillPrivV2)
	}

	roOpts := BuildMountOptions(FSConfig{DiskID: id, Branch: "main", ReadOnly: true})
	require.Zero(t, roOpts.ExtraCapabilities&fuse.CAP_WRITEBACK_CACHE)
	require.NotZero(t, roOpts.DisabledCapabilities&fuse.CAP_WRITEBACK_CACHE)
	require.NotZero(t, roOpts.DisabledCapabilities&fuse.CAP_PASSTHROUGH)
	require.Contains(t, roOpts.Options, "ro")
}

func TestStep26_ReadOnWriteOnlyHandle(t *testing.T) {
	env := newTestVFSEnv(t, nil)

	var createOut fuse.CreateOut
	st := env.fs.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "wronly.bin", &createOut)
	require.Equal(t, fuse.OK, st)

	written, st := env.fs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   0,
	}, []byte("hello-rmw"))
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(9), written)

	buf := make([]byte, 32)
	res, st := env.fs.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   0,
		Size:     32,
	}, buf)
	require.Equal(t, fuse.OK, st)
	got, st := res.Bytes(buf)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, "hello-rmw", string(got))

	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})
}

func TestStep26_KillPrivV2AndWriteCacheAndAppend(t *testing.T) {
	env := newTestVFSEnv(t, func(c *FSConfig) {
		c.DirectIO = true
	})

	var createOut fuse.CreateOut
	st := env.fs.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o6755,
	}, "priv.bin", &createOut)
	require.Equal(t, fuse.OK, st)
	ino := createOut.NodeId
	origMtime := createOut.Mtime
	origCtime := createOut.Ctime

	st = env.fs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: ino}}, "security.capability", []byte{1, 2, 3})
	require.Equal(t, fuse.OK, st)

	*env.now = env.now.Add(10 * time.Minute)
	_, st = env.fs.Write(nil, &fuse.WriteIn{
		InHeader:   fuse.InHeader{NodeId: ino},
		Fh:         createOut.Fh,
		Offset:     0,
		WriteFlags: fuseWriteCache,
	}, []byte("cache"))
	require.Equal(t, fuse.OK, st)

	var attrOut fuse.AttrOut
	st = env.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: ino}}, &attrOut)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint64(5), attrOut.Size)
	require.Equal(t, origMtime, attrOut.Mtime)
	require.Equal(t, origCtime, attrOut.Ctime)
	require.Equal(t, uint32(0o6000), attrOut.Mode&0o6000)

	capBuf := make([]byte, 16)
	capSz, st := env.fs.GetXAttr(nil, &fuse.InHeader{NodeId: ino}, "security.capability", capBuf)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(3), capSz)

	_, st = env.fs.Write(nil, &fuse.WriteIn{
		InHeader:   fuse.InHeader{NodeId: ino},
		Fh:         createOut.Fh,
		Offset:     5,
		WriteFlags: fuseWriteKillSUIDGID,
	}, []byte("kill"))
	require.Equal(t, fuse.OK, st)

	st = env.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: ino}}, &attrOut)
	require.Equal(t, fuse.OK, st)
	require.Zero(t, attrOut.Mode&0o6000)
	_, st = env.fs.GetXAttr(nil, &fuse.InHeader{NodeId: ino}, "security.capability", capBuf)
	require.Equal(t, fuse.Status(syscall.ENODATA), st)

	explicitSec := uint64(1700000123)
	explicitNsec := uint32(456000000)
	st = env.fs.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader:  fuse.InHeader{NodeId: ino},
			Valid:     fuse.FATTR_MODE | fuse.FATTR_CTIME,
			Mode:      syscall.S_IFREG | 0o6755,
			Ctime:     explicitSec,
			Ctimensec: explicitNsec,
		},
	}, &attrOut)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, explicitSec, attrOut.Ctime)
	require.Equal(t, explicitNsec, attrOut.Ctimensec)

	st = env.fs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: ino}}, "security.capability", []byte{7, 8})
	require.Equal(t, fuse.OK, st)

	var truncOpen fuse.OpenOut
	st = env.fs.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: ino},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_TRUNC),
		Mode:     0,
	}, &truncOpen)
	require.Equal(t, fuse.OK, st)
	st = env.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: ino}}, &attrOut)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(0o6000), attrOut.Mode&0o6000)
	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: truncOpen.Fh})

	st = env.fs.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: ino},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_TRUNC),
		Mode:     fuseOpenKillSUIDGID,
	}, &truncOpen)
	require.Equal(t, fuse.OK, st)
	st = env.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: ino}}, &attrOut)
	require.Equal(t, fuse.OK, st)
	require.Zero(t, attrOut.Mode&0o6000)
	_, st = env.fs.GetXAttr(nil, &fuse.InHeader{NodeId: ino}, "security.capability", capBuf)
	require.Equal(t, fuse.Status(syscall.ENODATA), st)
	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: truncOpen.Fh})

	var appOpen fuse.OpenOut
	st = env.fs.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: ino},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_APPEND),
	}, &appOpen)
	require.Equal(t, fuse.OK, st)
	require.NotZero(t, appOpen.OpenFlags&fuse.FOPEN_DIRECT_IO)

	_, st = env.fs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: appOpen.Fh, Offset: 0}, []byte("one-"))
	require.Equal(t, fuse.OK, st)
	_, st = env.fs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: appOpen.Fh, Offset: 0}, []byte("two"))
	require.Equal(t, fuse.OK, st)

	readBuf := make([]byte, 32)
	res, st := env.fs.Read(nil, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: createOut.Fh, Offset: 0, Size: 32}, readBuf)
	require.Equal(t, fuse.OK, st)
	got, st := res.Bytes(readBuf)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, "one-two", string(got))

	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: appOpen.Fh})
	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: createOut.Fh})
}

func TestStep26_AppendImmutableDirectIOFallbackAndSetFlagsEBUSY(t *testing.T) {
	env := newTestVFSEnv(t, nil)

	var createOut fuse.CreateOut
	st := env.fs.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "flags.bin", &createOut)
	require.Equal(t, fuse.OK, st)
	ino := createOut.NodeId
	require.Zero(t, createOut.OpenFlags&fuse.FOPEN_DIRECT_IO)

	inBuf := make([]byte, 8)
	binary.LittleEndian.PutUint64(inBuf, 0x00000020)
	var ioOut fuse.IoctlOut
	st = env.fs.Ioctl(nil, &fuse.IoctlIn{
		InHeader: fuse.InHeader{NodeId: ino},
		Cmd:      0x40086602,
	}, inBuf, &ioOut, nil)
	require.Equal(t, fuse.EBUSY, st)

	xInBuf := make([]byte, 28)
	binary.LittleEndian.PutUint32(xInBuf[:4], 0x00000010)
	st = env.fs.Ioctl(nil, &fuse.IoctlIn{
		InHeader: fuse.InHeader{NodeId: ino},
		Cmd:      0x401c5820,
	}, xInBuf, &ioOut, nil)
	require.Equal(t, fuse.EBUSY, st)

	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: createOut.Fh})

	st = env.fs.Ioctl(nil, &fuse.IoctlIn{
		InHeader: fuse.InHeader{NodeId: ino},
		Cmd:      0x40086602,
	}, inBuf, &ioOut, nil)
	require.Equal(t, fuse.OK, st)

	var openOut fuse.OpenOut
	st = env.fs.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: ino},
		Flags:    uint32(syscall.O_RDWR | syscall.O_APPEND),
	}, &openOut)
	require.Equal(t, fuse.OK, st)
	require.NotZero(t, openOut.OpenFlags&fuse.FOPEN_DIRECT_IO)

	_, st = env.fs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: openOut.Fh, Offset: 0}, []byte("app1"))
	require.Equal(t, fuse.OK, st)
	_, st = env.fs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: openOut.Fh, Offset: 0}, []byte("app2"))
	require.Equal(t, fuse.OK, st)
	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: openOut.Fh})

	binary.LittleEndian.PutUint64(inBuf, 0x00000010)
	st = env.fs.Ioctl(nil, &fuse.IoctlIn{
		InHeader: fuse.InHeader{NodeId: ino},
		Cmd:      0x40086602,
	}, inBuf, &ioOut, nil)
	require.Equal(t, fuse.OK, st)

	st = env.fs.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: ino},
		Flags:    uint32(syscall.O_RDWR),
	}, &openOut)
	require.Equal(t, fuse.OK, st)
	require.NotZero(t, openOut.OpenFlags&fuse.FOPEN_DIRECT_IO)

	_, st = env.fs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: openOut.Fh, Offset: 0}, []byte("nope"))
	require.Equal(t, fuse.EPERM, st)
	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: ino}, Fh: openOut.Fh})
}

func TestStep26_TmpfileAndOrphanCleanup(t *testing.T) {
	env := newTestVFSEnv(t, nil)

	var tmp1 fuse.CreateOut
	st := env.fs.Tmpfile(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR),
		Mode:     syscall.S_IFREG | 0o600,
	}, &tmp1)
	require.Equal(t, fuse.OK, st)
	_, st = env.fs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: tmp1.NodeId}, Fh: tmp1.Fh}, []byte("promoted"))
	require.Equal(t, fuse.OK, st)

	var linked fuse.EntryOut
	st = env.fs.Link(nil, &fuse.LinkIn{
		InHeader:  fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Oldnodeid: tmp1.NodeId,
	}, "promoted.txt", &linked)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(1), linked.Nlink)
	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: tmp1.NodeId}, Fh: tmp1.Fh})

	var attrOut fuse.AttrOut
	st = env.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: tmp1.NodeId}}, &attrOut)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint64(8), attrOut.Size)

	var tmp2 fuse.CreateOut
	st = env.fs.Tmpfile(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR),
		Mode:     syscall.S_IFREG | 0o600,
	}, &tmp2)
	require.Equal(t, fuse.OK, st)
	_, st = env.fs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: tmp2.NodeId}, Fh: tmp2.Fh}, []byte("ephemeral"))
	require.Equal(t, fuse.OK, st)
	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: tmp2.NodeId}, Fh: tmp2.Fh})

	st = env.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: tmp2.NodeId}}, &attrOut)
	require.Equal(t, fuse.ENOENT, st)
}

func TestStep26_ReadDirPlusPaginationAndCacheRelease(t *testing.T) {
	env := newTestVFSEnv(t, nil)

	var dirOut fuse.EntryOut
	st := env.fs.Mkdir(nil, &fuse.MkdirIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0o755,
	}, "paged", &dirOut)
	require.Equal(t, fuse.OK, st)

	const totalFiles = 600
	for i := range totalFiles {
		var c fuse.CreateOut
		st = env.fs.Create(nil, &fuse.CreateIn{
			InHeader: fuse.InHeader{NodeId: dirOut.NodeId},
			Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT),
			Mode:     syscall.S_IFREG | 0o644,
		}, fmt.Sprintf("item-%04d", i), &c)
		require.Equal(t, fuse.OK, st)
		env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: c.NodeId}, Fh: c.Fh})
	}

	var openDir fuse.OpenOut
	st = env.fs.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: dirOut.NodeId}}, &openDir)
	require.Equal(t, fuse.OK, st)

	seen := make([]string, 0, totalFiles+2)
	var offset uint64
	for {
		buf := make([]byte, 4096)
		list := fuse.NewDirEntryList(buf, offset)
		st = env.fs.ReadDirPlus(nil, &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: dirOut.NodeId},
			Fh:       openDir.Fh,
			Offset:   offset,
			Size:     uint32(len(buf)),
		}, list)
		require.Equal(t, fuse.OK, st)
		raw := list.Bytes()
		if len(raw) == 0 {
			break
		}
		require.LessOrEqual(t, env.fs.handles.dirCacheLen(openDir.Fh), int(disk.MaxReadDirAfterLimit))
		parsed := parseRawDirPlusEntries(t, raw)
		require.NotEmpty(t, parsed)
		for _, p := range parsed {
			require.Greater(t, p.off, offset)
			offset = p.off
			seen = append(seen, p.name)
		}
	}
	require.Len(t, seen, totalFiles+2)
	require.Equal(t, ".", seen[0])
	require.Equal(t, "..", seen[1])
	require.Equal(t, "item-0000", seen[2])
	require.Equal(t, "item-0599", seen[totalFiles+1])

	rewindBuf := make([]byte, 256)
	rewindList := fuse.NewDirEntryList(rewindBuf, 0)
	st = env.fs.ReadDir(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: dirOut.NodeId},
		Fh:       openDir.Fh,
		Offset:   0,
		Size:     uint32(len(rewindBuf)),
	}, rewindList)
	require.Equal(t, fuse.OK, st)
	require.LessOrEqual(t, env.fs.handles.dirCacheLen(openDir.Fh), int(disk.MaxReadDirAfterLimit))

	env.fs.ReleaseDir(&fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: dirOut.NodeId}, Fh: openDir.Fh})
	require.Zero(t, env.fs.handles.dirCacheLen(openDir.Fh))
}

type parsedDirEnt struct {
	name string
	off  uint64
}

func parseRawDirPlusEntries(t *testing.T, raw []byte) []parsedDirEnt {
	t.Helper()
	entryOutSize := int(unsafe.Sizeof(fuse.EntryOut{}))
	const direntHeaderSize = 24
	var out []parsedDirEnt
	pos := 0
	for pos < len(raw) {
		require.LessOrEqual(t, pos+entryOutSize+direntHeaderSize, len(raw))
		off := binary.LittleEndian.Uint64(raw[pos+entryOutSize+8 : pos+entryOutSize+16])
		nameLen := int(binary.LittleEndian.Uint32(raw[pos+entryOutSize+16 : pos+entryOutSize+20]))
		nameStart := pos + entryOutSize + direntHeaderSize
		require.LessOrEqual(t, nameStart+nameLen, len(raw))
		name := string(raw[nameStart : nameStart+nameLen])
		out = append(out, parsedDirEnt{name: name, off: off})
		recLen := (entryOutSize + direntHeaderSize + nameLen + 7) &^ 7
		pos += recLen
	}
	return out
}

func TestStep26_VirtualStatsFile(t *testing.T) {
	env := newTestVFSEnv(t, nil)

	var entryOut fuse.EntryOut
	st := env.fs.Lookup(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, ".stats", &entryOut)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, VirtualStatsIno, entryOut.NodeId)

	var badOpen fuse.OpenOut
	st = env.fs.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: VirtualStatsIno},
		Flags:    uint32(syscall.O_WRONLY),
	}, &badOpen)
	require.Equal(t, fuse.EACCES, st)

	var openOut fuse.OpenOut
	st = env.fs.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: VirtualStatsIno},
		Flags:    uint32(syscall.O_RDONLY),
	}, &openOut)
	require.Equal(t, fuse.OK, st)
	require.NotZero(t, openOut.OpenFlags&fuse.FOPEN_DIRECT_IO)

	buf := make([]byte, 8192)
	res, st := env.fs.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: VirtualStatsIno},
		Fh:       openOut.Fh,
		Offset:   0,
		Size:     uint32(len(buf)),
	}, buf)
	require.Equal(t, fuse.OK, st)
	data, st := res.Bytes(buf)
	require.Equal(t, fuse.OK, st)
	text := string(data)
	require.Contains(t, text, "lookup")
	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: VirtualStatsIno}, Fh: openOut.Fh})
}

func TestStep26_FullPOSIXOpsSurface(t *testing.T) {
	env := newTestVFSEnv(t, nil)

	var mknodOut fuse.EntryOut
	st := env.fs.Mknod(nil, &fuse.MknodIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     syscall.S_IFIFO | 0o644,
	}, "pipe0", &mknodOut)
	require.Equal(t, fuse.OK, st)

	var symOut fuse.EntryOut
	st = env.fs.Symlink(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "/target/path", "link0", &symOut)
	require.Equal(t, fuse.OK, st)

	target, st := env.fs.Readlink(nil, &fuse.InHeader{NodeId: symOut.NodeId})
	require.Equal(t, fuse.OK, st)
	require.Equal(t, "/target/path", string(target))

	var fileA fuse.CreateOut
	st = env.fs.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "a.txt", &fileA)
	require.Equal(t, fuse.OK, st)

	n, st := env.fs.Writev(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileA.NodeId},
		Fh:       fileA.Fh,
		Offset:   0,
	}, [][]byte{[]byte("hello "), []byte("world")})
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(11), n)

	st = env.fs.Fallocate(nil, &fuse.FallocateIn{
		InHeader: fuse.InHeader{NodeId: fileA.NodeId},
		Fh:       fileA.Fh,
		Offset:   0,
		Length:   32,
		Mode:     0,
	})
	require.Equal(t, fuse.OK, st)

	st = env.fs.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fileA.NodeId}, Fh: fileA.Fh})
	require.Equal(t, fuse.OK, st)

	st = env.fs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fileA.NodeId}}, "user.k", []byte("val"))
	require.Equal(t, fuse.OK, st)
	xSz, st := env.fs.GetXAttr(nil, &fuse.InHeader{NodeId: fileA.NodeId}, "user.k", nil)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, uint32(3), xSz)
	xList := make([]byte, 64)
	lSz, st := env.fs.ListXAttr(nil, &fuse.InHeader{NodeId: fileA.NodeId}, xList)
	require.Equal(t, fuse.OK, st)
	require.Equal(t, "user.k\x00", string(xList[:lSz]))
	st = env.fs.RemoveXAttr(nil, &fuse.InHeader{NodeId: fileA.NodeId}, "user.k")
	require.Equal(t, fuse.OK, st)

	st = env.fs.Rename(nil, &fuse.RenameIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Newdir:   fuse.FUSE_ROOT_ID,
	}, "a.txt", "b.txt")
	require.Equal(t, fuse.OK, st)

	var sf fuse.StatfsOut
	st = env.fs.StatFs(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, &sf)
	require.Equal(t, fuse.OK, st)
	require.Positive(t, sf.Blocks)

	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: fileA.NodeId}, Fh: fileA.Fh})
	st = env.fs.Unlink(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "b.txt")
	require.Equal(t, fuse.OK, st)
	env.fs.Forget(fileA.NodeId, 1)
}

func TestRawFS_GivenOpenDirRemovedByRmdir_WhenGetAttrCalled_ThenReturnsZeroNlinkUntilRelease(t *testing.T) {
	env := newTestVFSEnv(t, nil)

	var dirOut fuse.EntryOut
	st := env.fs.Mkdir(nil, &fuse.MkdirIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0o755,
	}, "open-removed", &dirOut)
	require.Equal(t, fuse.OK, st)

	var openOut fuse.OpenOut
	st = env.fs.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: dirOut.NodeId}}, &openOut)
	require.Equal(t, fuse.OK, st)

	st = env.fs.Rmdir(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "open-removed")
	require.Equal(t, fuse.OK, st)

	var attrOut fuse.AttrOut
	st = env.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: dirOut.NodeId}}, &attrOut)
	require.Equal(t, fuse.OK, st)
	require.Zero(t, attrOut.Nlink)

	st = env.fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: dirOut.NodeId}, Fh: openOut.Fh})
	require.Equal(t, fuse.OK, st)

	env.fs.ReleaseDir(&fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: dirOut.NodeId}, Fh: openOut.Fh})
	st = env.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: dirOut.NodeId}}, &attrOut)
	require.Equal(t, fuse.ENOENT, st)
}

func TestRawFS_GivenVirtualStatsEnabled_WhenCreateEntryTargetsStats_ThenReturnsGuardErrorsAndRecordsStats(t *testing.T) {
	env := newTestVFSEnv(t, nil)

	var fileOut fuse.CreateOut
	st := env.fs.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "target.txt", &fileOut)
	require.Equal(t, fuse.OK, st)
	env.fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: fileOut.NodeId}, Fh: fileOut.Fh})

	var entryOut fuse.EntryOut

	st = env.fs.Mkdir(nil, &fuse.MkdirIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0o755,
	}, ".stats", &entryOut)
	require.Equal(t, fuse.EACCES, st)

	st = env.fs.Mkdir(nil, &fuse.MkdirIn{
		InHeader: fuse.InHeader{NodeId: VirtualStatsIno},
		Mode:     0o755,
	}, "sub", &entryOut)
	require.Equal(t, fuse.Status(syscall.ENOTDIR), st)

	st = env.fs.Mknod(nil, &fuse.MknodIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     syscall.S_IFIFO | 0o644,
	}, ".stats", &entryOut)
	require.Equal(t, fuse.EACCES, st)

	st = env.fs.Mknod(nil, &fuse.MknodIn{
		InHeader: fuse.InHeader{NodeId: VirtualStatsIno},
		Mode:     syscall.S_IFIFO | 0o644,
	}, "pipe", &entryOut)
	require.Equal(t, fuse.Status(syscall.ENOTDIR), st)

	st = env.fs.Symlink(nil, &fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, "/target", ".stats", &entryOut)
	require.Equal(t, fuse.EACCES, st)

	st = env.fs.Symlink(nil, &fuse.InHeader{NodeId: VirtualStatsIno}, "/target", "sym", &entryOut)
	require.Equal(t, fuse.Status(syscall.ENOTDIR), st)

	st = env.fs.Link(nil, &fuse.LinkIn{
		InHeader:  fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Oldnodeid: fileOut.NodeId,
	}, ".stats", &entryOut)
	require.Equal(t, fuse.EACCES, st)

	st = env.fs.Link(nil, &fuse.LinkIn{
		InHeader:  fuse.InHeader{NodeId: VirtualStatsIno},
		Oldnodeid: fileOut.NodeId,
	}, "hard", &entryOut)
	require.Equal(t, fuse.Status(syscall.ENOTDIR), st)

	st = env.fs.Link(nil, &fuse.LinkIn{
		InHeader:  fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Oldnodeid: VirtualStatsIno,
	}, "stats-link", &entryOut)
	require.Equal(t, fuse.EACCES, st)

	st = env.fs.Link(nil, &fuse.LinkIn{
		InHeader:  fuse.InHeader{NodeId: VirtualStatsIno},
		Oldnodeid: VirtualStatsIno,
	}, "stats-link-under-stats", &entryOut)
	require.Equal(t, fuse.EACCES, st)

	require.Equal(t, uint64(2), env.fs.stats.ops[opMkdir].errors.Load())
	require.Equal(t, uint64(2), env.fs.stats.ops[opMknod].errors.Load())
	require.Equal(t, uint64(2), env.fs.stats.ops[opSymlink].errors.Load())
	require.Equal(t, uint64(4), env.fs.stats.ops[opLink].errors.Load())
}
