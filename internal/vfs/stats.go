package vfs

import (
	"fmt"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
)

const (
	VirtualStatsIno      uint64 = (uint64(1) << 63) - 1
	virtualStatsName            = ".stats"
	virtualStatsAttrSize uint64 = 64 * 1024
)

type opKind uint8

const (
	opLookup opKind = iota
	opGetAttr
	opSetAttr
	opMknod
	opMkdir
	opUnlink
	opRmdir
	opRename
	opLink
	opSymlink
	opReadlink
	opGetXAttr
	opListXAttr
	opSetXAttr
	opRemoveXAttr
	opCreate
	opTmpfile
	opOpen
	opRead
	opWrite
	opWritev
	opFlush
	opRelease
	opFsync
	opFallocate
	opOpenDir
	opReadDir
	opReadDirPlus
	opFsyncDir
	opReleaseDir
	opStatFs
	opIoctl
	opForget
	opKindCount
)

var opKindNames = [opKindCount]string{
	opLookup:      "lookup",
	opGetAttr:     "getattr",
	opSetAttr:     "setattr",
	opMknod:       "mknod",
	opMkdir:       "mkdir",
	opUnlink:      "unlink",
	opRmdir:       "rmdir",
	opRename:      "rename",
	opLink:        "link",
	opSymlink:     "symlink",
	opReadlink:    "readlink",
	opGetXAttr:    "getxattr",
	opListXAttr:   "listxattr",
	opSetXAttr:    "setxattr",
	opRemoveXAttr: "removexattr",
	opCreate:      "create",
	opTmpfile:     "tmpfile",
	opOpen:        "open",
	opRead:        "read",
	opWrite:       "write",
	opWritev:      "writev",
	opFlush:       "flush",
	opRelease:     "release",
	opFsync:       "fsync",
	opFallocate:   "fallocate",
	opOpenDir:     "opendir",
	opReadDir:     "readdir",
	opReadDirPlus: "readdirplus",
	opFsyncDir:    "fsyncdir",
	opReleaseDir:  "releasedir",
	opStatFs:      "statfs",
	opIoctl:       "ioctl",
	opForget:      "forget",
}

type opCounter struct {
	calls     atomic.Uint64
	errors    atomic.Uint64
	latencyNS atomic.Uint64
}

type vfsStats struct {
	ops        [opKindCount]opCounter
	readBytes  atomic.Uint64
	writeBytes atomic.Uint64
}

func (s *vfsStats) record(op opKind, start time.Time, st fuse.Status, bytes uint64) {
	c := &s.ops[op]
	c.calls.Add(1)
	if st != fuse.OK {
		c.errors.Add(1)
	}
	if d := time.Since(start); d > 0 {
		c.latencyNS.Add(uint64(d))
	}
	if st == fuse.OK && bytes > 0 {
		switch op {
		case opRead:
			s.readBytes.Add(bytes)
		case opWrite, opWritev:
			s.writeBytes.Add(bytes)
		}
	}
}

func (s *vfsStats) format() []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "vfs.read_bytes: %d\n", s.readBytes.Load())
	fmt.Fprintf(&b, "vfs.write_bytes: %d\n", s.writeBytes.Load())
	for i := range opKindCount {
		calls := s.ops[i].calls.Load()
		errs := s.ops[i].errors.Load()
		latNS := s.ops[i].latencyNS.Load()
		var avgUS float64
		if calls > 0 {
			avgUS = float64(latNS) / float64(calls) / 1000.0
		}
		fmt.Fprintf(&b, "op.%s: calls=%d errors=%d total_ns=%d avg_us=%.2f\n",
			opKindNames[i], calls, errs, latNS, avgUS)
	}
	return []byte(b.String())
}

func (fs *RawFS) isVirtualStatsName(parent uint64, name string) bool {
	return fs.cfg.EnableStatsFile && parent == fuse.FUSE_ROOT_ID && name == virtualStatsName
}

func (fs *RawFS) isVirtualStatsIno(ino uint64) bool {
	return fs.cfg.EnableStatsFile && ino == VirtualStatsIno
}

func (fs *RawFS) fillVirtualStatsAttr(out *fuse.Attr) {
	if out == nil {
		return
	}
	now := time.Now()
	sec := uint64(max(int64(0), now.Unix()))
	nsec := uint32(max(0, now.Nanosecond()))
	*out = fuse.Attr{
		Ino:       VirtualStatsIno,
		Size:      virtualStatsAttrSize,
		Mode:      syscall.S_IFREG | 0o444,
		Nlink:     1,
		Blksize:   4096,
		Atime:     sec,
		Atimensec: nsec,
		Mtime:     sec,
		Mtimensec: nsec,
		Ctime:     sec,
		Ctimensec: nsec,
	}
}

func (fs *RawFS) fillVirtualStatsEntryOut(out *fuse.EntryOut) {
	if out == nil {
		return
	}
	*out = fuse.EntryOut{
		NodeId:     VirtualStatsIno,
		Generation: 1,
	}
	out.SetEntryTimeout(0)
	out.SetAttrTimeout(0)
	fs.fillVirtualStatsAttr(&out.Attr)
}

func (fs *RawFS) openVirtualStats(input *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	accMode := input.Flags & uint32(syscall.O_ACCMODE)
	if accMode == syscall.O_ACCMODE {
		return fuse.EINVAL
	}
	if accMode == syscall.O_WRONLY || accMode == syscall.O_RDWR ||
		input.Flags&uint32(syscall.O_TRUNC|syscall.O_APPEND) != 0 {
		return fuse.EACCES
	}
	h := fs.handles.open(VirtualStatsIno, input.Flags, false, true)
	out.Fh = h.fh
	out.OpenFlags = fuse.FOPEN_DIRECT_IO
	return fuse.OK
}

func sanitizeStatsValue(s string) string {
	return strings.NewReplacer("\r", " ", "\n", " ").Replace(strings.TrimSpace(s))
}

func (fs *RawFS) formatStats() []byte {
	var b strings.Builder
	fenced := fs.IsFenced()
	fmt.Fprintf(&b, "fenced: %t\n", fenced)
	if fenced {
		reason := ErrFenced.Error()
		if err := fs.FenceErr(); err != nil {
			reason = err.Error()
		}
		fmt.Fprintf(&b, "fence_reason: %s\n", sanitizeStatsValue(reason))
	}
	fmt.Fprintf(&b, "epoch: %d\n", fs.SessionState().Epoch)
	b.Write(fs.stats.format())
	return []byte(b.String())
}

func (fs *RawFS) readVirtualStats(input *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	h, st := fs.checkedHandle(VirtualStatsIno, input.Fh, false)
	if st != fuse.OK {
		return nil, st
	}
	h.statsMu.Lock()
	if h.statsSnap == nil {
		h.statsSnap = fs.formatStats()
	}
	snap := h.statsSnap
	h.statsMu.Unlock()

	want := int(input.Size)
	if len(buf) > 0 && len(buf) < want {
		want = len(buf)
	}
	if want <= 0 || input.Offset >= uint64(len(snap)) {
		return fuse.ReadResultData(nil), fuse.OK
	}
	rem := snap[input.Offset:]
	n := min(want, len(rem))
	if len(buf) >= n {
		copy(buf[:n], rem[:n])
		return fuse.ReadResultData(buf[:n]), fuse.OK
	}
	out := make([]byte, n)
	copy(out, rem[:n])
	return fuse.ReadResultData(out), fuse.OK
}
