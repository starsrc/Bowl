package vfs

import (
	"encoding/binary"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/fsmodel"
)

const (
	fsIocGetFlags   uint32 = 0x80086601
	fsIoc32GetFlags uint32 = 0x80046601
	fsIocSetFlags   uint32 = 0x40086602
	fsIoc32SetFlags uint32 = 0x40046602

	fsIocFSGetXattr uint32 = 0x801c581f
	fsIocFSSetXattr uint32 = 0x401c5820

	fsImmutableFl    uint32 = 0x00000010
	fsAppendFl       uint32 = 0x00000020
	fsXflagImmutable uint32 = 0x00000008
	fsXflagAppend    uint32 = 0x00000010
)

func copyXattrValue(val, dest []byte) (uint32, fuse.Status) {
	valLen := uint32(len(val))
	if len(dest) == 0 {
		return valLen, fuse.OK
	}
	if len(dest) < len(val) {
		return valLen, fuse.Status(syscall.ERANGE)
	}
	copy(dest, val)
	return valLen, fuse.OK
}

func formatXattrList(names []string, dest []byte) (uint32, fuse.Status) {
	var total int
	for _, name := range names {
		total += len(name) + 1
	}
	totalLen := uint32(total)
	if len(dest) == 0 {
		return totalLen, fuse.OK
	}
	if len(dest) < total {
		return totalLen, fuse.Status(syscall.ERANGE)
	}
	offset := 0
	for _, name := range names {
		copy(dest[offset:], name)
		offset += len(name)
		dest[offset] = 0
		offset++
	}
	return totalLen, fuse.OK
}

func (fs *RawFS) GetXAttr(cancel <-chan struct{}, header *fuse.InHeader, attr string, dest []byte) (sz uint32, status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opGetXAttr, start, status, 0) }()

	if fs.isVirtualStatsIno(header.NodeId) {
		return 0, fuse.Status(syscall.ENODATA)
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return 0, status
	}
	defer fs.endOp()

	ctx, done := fs.readContext(cancel)
	defer done()

	var val []byte
	status = fs.withBackend(func(b Backend) error {
		got, err := b.GetXattr(ctx, header.NodeId, attr)
		if err != nil {
			return err
		}
		val = got
		return nil
	})
	if status != fuse.OK {
		return 0, status
	}
	return copyXattrValue(val, dest)
}

func (fs *RawFS) ListXAttr(cancel <-chan struct{}, header *fuse.InHeader, dest []byte) (sz uint32, status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opListXAttr, start, status, 0) }()

	if fs.isVirtualStatsIno(header.NodeId) {
		return 0, fuse.OK
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return 0, status
	}
	defer fs.endOp()

	ctx, done := fs.readContext(cancel)
	defer done()

	var names []string
	status = fs.withBackend(func(b Backend) error {
		got, err := b.ListXattr(ctx, header.NodeId)
		if err != nil {
			return err
		}
		names = got
		return nil
	})
	if status != fuse.OK {
		return 0, status
	}
	return formatXattrList(names, dest)
}

func (fs *RawFS) SetXAttr(cancel <-chan struct{}, input *fuse.SetXAttrIn, attr string, data []byte) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opSetXAttr, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsIno(input.NodeId) {
		return fuse.EACCES
	}

	ctx := fs.writeContext()
	return fs.withBackend(func(b Backend) error {
		return b.SetXattr(ctx, input.NodeId, attr, data, input.Flags)
	})
}

func (fs *RawFS) RemoveXAttr(cancel <-chan struct{}, header *fuse.InHeader, attr string) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opRemoveXAttr, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsIno(header.NodeId) {
		return fuse.EACCES
	}

	ctx := fs.writeContext()
	return fs.withBackend(func(b Backend) error {
		return b.RemoveXattr(ctx, header.NodeId, attr)
	})
}

func diskFlagsToVFS(flags uint32) uint32 {
	var out uint32
	if flags&fsmodel.FlagImmutable != 0 {
		out |= fsImmutableFl
	}
	if flags&fsmodel.FlagAppend != 0 {
		out |= fsAppendFl
	}
	return out
}

func diskFlagsToXFlags(flags uint32) uint32 {
	var out uint32
	if flags&fsmodel.FlagImmutable != 0 {
		out |= fsXflagImmutable
	}
	if flags&fsmodel.FlagAppend != 0 {
		out |= fsXflagAppend
	}
	return out
}

func parseVFSFlags(inbuf []byte) (uint32, fuse.Status) {
	if len(inbuf) < 4 {
		return 0, fuse.EINVAL
	}
	var raw uint64
	if len(inbuf) >= 8 {
		raw = binary.LittleEndian.Uint64(inbuf[:8])
	} else {
		raw = uint64(binary.LittleEndian.Uint32(inbuf[:4]))
	}
	if raw&^uint64(fsImmutableFl|fsAppendFl) != 0 {
		return 0, fuse.Status(syscall.EOPNOTSUPP)
	}
	var out uint32
	if uint32(raw)&fsImmutableFl != 0 {
		out |= fsmodel.FlagImmutable
	}
	if uint32(raw)&fsAppendFl != 0 {
		out |= fsmodel.FlagAppend
	}
	return out, fuse.OK
}

func parseXFlags(inbuf []byte) (uint32, fuse.Status) {
	if len(inbuf) < 28 {
		return 0, fuse.EINVAL
	}
	xflags := binary.LittleEndian.Uint32(inbuf[:4])
	if xflags&^(fsXflagImmutable|fsXflagAppend) != 0 {
		return 0, fuse.Status(syscall.EOPNOTSUPP)
	}
	var out uint32
	if xflags&fsXflagImmutable != 0 {
		out |= fsmodel.FlagImmutable
	}
	if xflags&fsXflagAppend != 0 {
		out |= fsmodel.FlagAppend
	}
	return out, fuse.OK
}

func writeVFSFlags(outbuf []byte, flags uint32) {
	vfsFlags := diskFlagsToVFS(flags)
	clear(outbuf)
	if len(outbuf) >= 8 {
		binary.LittleEndian.PutUint64(outbuf[:8], uint64(vfsFlags))
	} else {
		binary.LittleEndian.PutUint32(outbuf[:4], vfsFlags)
	}
}

func writeXFlags(outbuf []byte, flags uint32) {
	clear(outbuf)
	binary.LittleEndian.PutUint32(outbuf[:4], diskFlagsToXFlags(flags))
}

func (fs *RawFS) Ioctl(cancel <-chan struct{}, input *fuse.IoctlIn, inbuf []byte, output *fuse.IoctlOut, outbuf []byte) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opIoctl, start, status, 0) }()

	switch input.Cmd {
	case fsIocGetFlags, fsIoc32GetFlags,
		fsIocSetFlags, fsIoc32SetFlags,
		fsIocFSGetXattr, fsIocFSSetXattr:
	default:
		return fuse.Status(syscall.ENOTTY)
	}

	if fs.isVirtualStatsIno(input.NodeId) {
		return fuse.Status(syscall.ENOTTY)
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	switch input.Cmd {
	case fsIocGetFlags, fsIoc32GetFlags, fsIocFSGetXattr:
		minOut := 4
		if input.Cmd == fsIocFSGetXattr {
			minOut = 28
		}
		if len(outbuf) < minOut {
			return fuse.EINVAL
		}
		ctx, done := fs.readContext(cancel)
		defer done()

		var diskFlags uint32
		status = fs.withBackend(func(b Backend) error {
			inode, err := b.GetAttr(ctx, input.NodeId)
			if err != nil {
				return err
			}
			diskFlags = inode.Flags
			return nil
		})
		if status != fuse.OK {
			return status
		}
		if input.Cmd == fsIocFSGetXattr {
			writeXFlags(outbuf, diskFlags)
		} else {
			writeVFSFlags(outbuf, diskFlags)
		}
		if output != nil {
			output.Result = 0
		}
		return fuse.OK

	case fsIocSetFlags, fsIoc32SetFlags, fsIocFSSetXattr:
		if status = fs.checkWritable(); status != fuse.OK {
			return status
		}
		var diskFlags uint32
		if input.Cmd == fsIocFSSetXattr {
			diskFlags, status = parseXFlags(inbuf)
		} else {
			diskFlags, status = parseVFSFlags(inbuf)
		}
		if status != fuse.OK {
			return status
		}

		unlock := fs.inodeLocks.lock(input.NodeId)
		defer unlock()

		if fs.handles.hasCachedWriteHandle(input.NodeId) {
			return fuse.EBUSY
		}

		ctx := fs.writeContext()
		status = fs.withBackend(func(b Backend) error {
			_, err := b.SetAttr(ctx, input.NodeId, fsmodel.SetAttrReq{
				Flags: &diskFlags,
			})
			return err
		})
		if status != fuse.OK {
			return status
		}
		if output != nil {
			output.Result = 0
		}
		return fuse.OK

	default:
		return fuse.Status(syscall.ENOTTY)
	}
}
