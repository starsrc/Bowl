package ext4meta_test

import (
	"bytes"
	"fmt"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const richSmallObjectKey = objectstore.ObjectKey("01900000-0000-7000-8000-000000000001")

func testDev(major, minor uint32) uint64 {
	return uint64(minor&0xff) |
		(uint64(major&0xfff) << 8) |
		(uint64(minor&^uint32(0xff)) << 12) |
		(uint64(major&^uint32(0xfff)) << 32)
}

func buildRichInodes() ([]fstree.ExportedInode, map[objectstore.ObjectKey][]byte) {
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

	var inodes []fstree.ExportedInode
	rootEntries := []fstree.DirEntry{
		{Name: "empty.txt", Ino: 2, Kind: fstree.KindRegular},
		{Name: "small.txt", Ino: 3, Kind: fstree.KindRegular},
		{Name: "hardlink.txt", Ino: 3, Kind: fstree.KindRegular},
		{Name: "sparse_multi.bin", Ino: 4, Kind: fstree.KindRegular},
		{Name: "subblock.bin", Ino: 5, Kind: fstree.KindRegular},
		{Name: "fast.lnk", Ino: 6, Kind: fstree.KindSymlink},
		{Name: "slow.lnk", Ino: 7, Kind: fstree.KindSymlink},
		{Name: "null.chr", Ino: 8, Kind: fstree.KindChar},
		{Name: "disk.blk", Ino: 9, Kind: fstree.KindBlock},
		{Name: "pipe.fifo", Ino: 10, Kind: fstree.KindFIFO},
		{Name: "ipc.sock", Ino: 11, Kind: fstree.KindSocket},
		{Name: "bigdir", Ino: 12, Kind: fstree.KindDir},
	}

	inodes = append(inodes,
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, UID: 0, GID: 0, Nlink: 3,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Entries:   rootEntries,
		},
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: 2, Kind: fstree.KindRegular, Mode: 0o644, UID: 1000, GID: 1000, Nlink: 1, Size: 0,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Extents:   []fstree.FileExtent{},
		},
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: 3, Kind: fstree.KindRegular, Mode: 0o640, UID: 70000, GID: 70001, Nlink: 2, Size: int64(len(payload1)),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Xattrs: map[string][]byte{
				"user.tag":   []byte("inline-ok"),
				"user.empty": {},
			},
			Extents: []fstree.FileExtent{
				{FileOffset: 0, Length: int64(len(payload1)), Key: richSmallObjectKey, ObjectOffset: 0},
			},
		},
	)

	var multiExtents []fstree.FileExtent
	for i := range 10 {
		multiExtents = append(multiExtents, fstree.FileExtent{
			FileOffset:   int64(i*2) * ext4meta.BlockSize,
			Length:       ext4meta.BlockSize,
			Key:          key2,
			ObjectOffset: int64(i) * ext4meta.BlockSize,
		})
	}
	inodes = append(inodes,
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: 4, Kind: fstree.KindRegular, Mode: 0o600, UID: 0, GID: 0, Nlink: 1,
				Size:  20 * ext4meta.BlockSize,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Xattrs: map[string][]byte{
				"user.large":      bytes.Repeat([]byte("X"), 300),
				"security.custom": []byte("cap-value"),
				"trusted.overlay": []byte("yes"),
			},
			Extents: multiExtents,
		},
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: 5, Kind: fstree.KindRegular, Mode: 0o644, UID: 0, GID: 0, Nlink: 1,
				Size:  2500,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Extents: []fstree.FileExtent{
				{FileOffset: 0, Length: 5, Key: key3, ObjectOffset: 0},
				{FileOffset: 100, Length: 10, Key: key3, ObjectOffset: 10},
				{FileOffset: 2490, Length: 10, Key: key3, ObjectOffset: 20},
			},
		},
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: 6, Kind: fstree.KindSymlink, Mode: 0o777, UID: 0, GID: 0, Nlink: 1, Size: 9,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno:     fstree.RootIno,
			SymlinkTarget: "small.txt",
		},
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: 7, Kind: fstree.KindSymlink, Mode: 0o777, UID: 0, GID: 0, Nlink: 1,
				Size:  int64(len(strings.Repeat("long-segment/", 10))),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno:     fstree.RootIno,
			SymlinkTarget: strings.Repeat("long-segment/", 10),
		},
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: 8, Kind: fstree.KindChar, Mode: 0o666, UID: 0, GID: 0, Nlink: 1,
				Rdev:  testDev(1, 3),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
		},
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: 9, Kind: fstree.KindBlock, Mode: 0o660, UID: 0, GID: 0, Nlink: 1,
				Rdev:  testDev(259, 1024),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
		},
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: 10, Kind: fstree.KindFIFO, Mode: 0o644, UID: 0, GID: 0, Nlink: 1,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
		},
		fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: 11, Kind: fstree.KindSocket, Mode: 0o755, UID: 0, GID: 0, Nlink: 1,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
		},
	)

	var bigEntries []fstree.DirEntry
	nextIno := fstree.Ino(100)
	for i := range 220 {
		name := fmt.Sprintf("entry_%04d_padding_name_for_multiblock_dir.txt", i)
		bigEntries = append(bigEntries, fstree.DirEntry{
			Name: name,
			Ino:  nextIno,
			Kind: fstree.KindRegular,
		})
		inodes = append(inodes, fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: nextIno, Kind: fstree.KindRegular, Mode: 0o644, UID: 0, GID: 0, Nlink: 1, Size: 0,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: 12,
			Extents:   []fstree.FileExtent{},
		})
		nextIno++
	}
	inodes = append(inodes, fstree.ExportedInode{
		Attr: fstree.Attr{
			Ino: 12, Kind: fstree.KindDir, Mode: 0o755, UID: 0, GID: 0, Nlink: 2,
			Atime: now, Mtime: now, Ctime: now,
		},
		ParentIno: fstree.RootIno,
		Entries:   bigEntries,
	})

	return inodes, objData
}

func appendUnwrittenLeaf(m *ext4meta.BaseManifest) ext4meta.ExtentLeaf {
	leaf := ext4meta.ExtentLeaf{
		LogicalBlock:  42,
		Length:        7,
		Unwritten:     true,
		PhysicalBlock: 1<<33 + 99,
	}
	if sparse := m.ByPath()["/sparse_multi.bin"]; sparse != nil {
		sparse.Ext4Leaves = append(sparse.Ext4Leaves, leaf)
	}
	return leaf
}
