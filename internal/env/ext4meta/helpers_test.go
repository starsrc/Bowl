package ext4meta_test

import (
	"bytes"
	"fmt"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/objectstore"
)

const richSmallObjectKey = objectstore.ObjectKey("01900000-0000-7000-8000-000000000001")

func testDev(major, minor uint32) uint64 {
	return uint64(minor&0xff) |
		(uint64(major&0xfff) << 8) |
		(uint64(minor&^uint32(0xff)) << 12) |
		(uint64(major&^uint32(0xfff)) << 32)
}

func buildRichInodes() ([]ext4meta.InputInode, map[objectstore.ObjectKey][]byte) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 555666777, time.UTC)
	objData := map[objectstore.ObjectKey][]byte{}

	payload1 := bytes.Repeat([]byte("hello-bowl-ext4!"), 1024)
	objData[richSmallObjectKey] = payload1

	key2 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000002")
	payload2 := make([]byte, 32*ext4meta.BlockSize)
	for i := range payload2 {
		payload2[i] = byte((i*31 + 7) & 0xFF)
	}
	objData[key2] = payload2

	key3 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000003")
	objData[key3] = []byte("partA-and-partB-subblock-data-1234567890")

	rootEntries := []ext4meta.DirEntry{
		{Name: "empty.txt", Ino: 2, Kind: ext4meta.KindRegular},
		{Name: "small.txt", Ino: 3, Kind: ext4meta.KindRegular},
		{Name: "hardlink.txt", Ino: 3, Kind: ext4meta.KindRegular},
		{Name: "sparse_multi.bin", Ino: 4, Kind: ext4meta.KindRegular},
		{Name: "subblock.bin", Ino: 5, Kind: ext4meta.KindRegular},
		{Name: "fast.lnk", Ino: 6, Kind: ext4meta.KindSymlink},
		{Name: "slow.lnk", Ino: 7, Kind: ext4meta.KindSymlink},
		{Name: "null.chr", Ino: 8, Kind: ext4meta.KindChar},
		{Name: "disk.blk", Ino: 9, Kind: ext4meta.KindBlock},
		{Name: "pipe.fifo", Ino: 10, Kind: ext4meta.KindFIFO},
		{Name: "ipc.sock", Ino: 11, Kind: ext4meta.KindSocket},
		{Name: "bigdir", Ino: 12, Kind: ext4meta.KindDir},
	}

	inodes := []ext4meta.InputInode{
		{
			Ino: ext4meta.InputRootIno, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindDir,
			Mode: 0o755, UID: 0, GID: 0, Nlink: 3, Atime: now, Mtime: now, Ctime: now,
			Entries: rootEntries,
		},
		{
			Ino: 2, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o644, UID: 1000, GID: 1000, Nlink: 1, Size: 0, Atime: now, Mtime: now, Ctime: now,
			Extents: []ext4meta.FileExtent{},
		},
		{
			Ino: 3, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o640, UID: 70000, GID: 70001, Nlink: 2, Size: int64(len(payload1)),
			Atime: now, Mtime: now, Ctime: now,
			Xattrs: map[string][]byte{
				"user.tag":   []byte("inline-ok"),
				"user.empty": {},
			},
			Extents: []ext4meta.FileExtent{
				{FileOffset: 0, Length: int64(len(payload1)), Key: richSmallObjectKey, ObjectOffset: 0},
			},
		},
	}

	var multiExtents []ext4meta.FileExtent
	for i := range 10 {
		multiExtents = append(multiExtents, ext4meta.FileExtent{
			FileOffset:   int64(i*2) * ext4meta.BlockSize,
			Length:       ext4meta.BlockSize,
			Key:          key2,
			ObjectOffset: int64(i) * ext4meta.BlockSize,
		})
	}
	inodes = append(inodes,
		ext4meta.InputInode{
			Ino: 4, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o600, Nlink: 1, Size: 20 * ext4meta.BlockSize, Atime: now, Mtime: now, Ctime: now,
			Xattrs: map[string][]byte{
				"user.large":      bytes.Repeat([]byte("X"), 300),
				"security.custom": []byte("cap-value"),
				"trusted.overlay": []byte("yes"),
			},
			Extents: multiExtents,
		},
		ext4meta.InputInode{
			Ino: 5, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o644, Nlink: 1, Size: 2500, Atime: now, Mtime: now, Ctime: now,
			Extents: []ext4meta.FileExtent{
				{FileOffset: 0, Length: 5, Key: key3, ObjectOffset: 0},
				{FileOffset: 100, Length: 10, Key: key3, ObjectOffset: 10},
				{FileOffset: 2490, Length: 10, Key: key3, ObjectOffset: 20},
			},
		},
		ext4meta.InputInode{
			Ino: 6, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindSymlink,
			Mode: 0o777, Nlink: 1, Size: 9, Atime: now, Mtime: now, Ctime: now,
			SymlinkTarget: "small.txt",
		},
		ext4meta.InputInode{
			Ino: 7, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindSymlink,
			Mode: 0o777, Nlink: 1, Size: int64(len(strings.Repeat("long-segment/", 10))),
			Atime: now, Mtime: now, Ctime: now,
			SymlinkTarget: strings.Repeat("long-segment/", 10),
		},
		ext4meta.InputInode{
			Ino: 8, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindChar,
			Mode: 0o666, Nlink: 1, Rdev: testDev(1, 3), Atime: now, Mtime: now, Ctime: now,
		},
		ext4meta.InputInode{
			Ino: 9, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindBlock,
			Mode: 0o660, Nlink: 1, Rdev: testDev(259, 1024), Atime: now, Mtime: now, Ctime: now,
		},
		ext4meta.InputInode{
			Ino: 10, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindFIFO,
			Mode: 0o644, Nlink: 1, Atime: now, Mtime: now, Ctime: now,
		},
		ext4meta.InputInode{
			Ino: 11, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindSocket,
			Mode: 0o755, Nlink: 1, Atime: now, Mtime: now, Ctime: now,
		},
	)

	var bigEntries []ext4meta.DirEntry
	nextIno := ext4meta.Ino(100)
	for i := range 220 {
		name := fmt.Sprintf("entry_%04d_padding_name_for_multiblock_dir.txt", i)
		bigEntries = append(bigEntries, ext4meta.DirEntry{
			Name: name,
			Ino:  nextIno,
			Kind: ext4meta.KindRegular,
		})
		inodes = append(inodes, ext4meta.InputInode{
			Ino: nextIno, ParentIno: 12, Kind: ext4meta.KindRegular,
			Mode: 0o644, Nlink: 1, Size: 0, Atime: now, Mtime: now, Ctime: now,
			Extents: []ext4meta.FileExtent{},
		})
		nextIno++
	}
	inodes = append(inodes, ext4meta.InputInode{
		Ino: 12, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindDir,
		Mode: 0o755, Nlink: 2, Atime: now, Mtime: now, Ctime: now,
		Entries: bigEntries,
	})

	return inodes, objData
}
