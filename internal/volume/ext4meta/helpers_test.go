package ext4meta_test

import (
	"bytes"
	"fmt"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/layer"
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

func buildRichInodes() ([]layer.ExportedInode, map[objectstore.ObjectKey][]byte) {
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

	var inodes []layer.ExportedInode
	rootEntries := []layer.DirEntry{
		{Name: "empty.txt", Ino: 2, Kind: layer.KindRegular},
		{Name: "small.txt", Ino: 3, Kind: layer.KindRegular},
		{Name: "hardlink.txt", Ino: 3, Kind: layer.KindRegular},
		{Name: "sparse_multi.bin", Ino: 4, Kind: layer.KindRegular},
		{Name: "subblock.bin", Ino: 5, Kind: layer.KindRegular},
		{Name: "fast.lnk", Ino: 6, Kind: layer.KindSymlink},
		{Name: "slow.lnk", Ino: 7, Kind: layer.KindSymlink},
		{Name: "null.chr", Ino: 8, Kind: layer.KindChar},
		{Name: "disk.blk", Ino: 9, Kind: layer.KindBlock},
		{Name: "pipe.fifo", Ino: 10, Kind: layer.KindFIFO},
		{Name: "ipc.sock", Ino: 11, Kind: layer.KindSocket},
		{Name: "bigdir", Ino: 12, Kind: layer.KindDir},
	}

	inodes = append(inodes,
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, UID: 0, GID: 0, Nlink: 3,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Entries:   rootEntries,
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 2, Kind: layer.KindRegular, Mode: 0o644, UID: 1000, GID: 1000, Nlink: 1, Size: 0,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Extents:   []layer.FileExtent{},
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 3, Kind: layer.KindRegular, Mode: 0o640, UID: 70000, GID: 70001, Nlink: 2, Size: int64(len(payload1)),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Xattrs: map[string][]byte{
				"user.tag":   []byte("inline-ok"),
				"user.empty": {},
			},
			Extents: []layer.FileExtent{
				{FileOffset: 0, Length: int64(len(payload1)), Key: richSmallObjectKey, ObjectOffset: 0},
			},
		},
	)

	var multiExtents []layer.FileExtent
	for i := range 10 {
		multiExtents = append(multiExtents, layer.FileExtent{
			FileOffset:   int64(i*2) * ext4meta.BlockSize,
			Length:       ext4meta.BlockSize,
			Key:          key2,
			ObjectOffset: int64(i) * ext4meta.BlockSize,
		})
	}
	inodes = append(inodes,
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 4, Kind: layer.KindRegular, Mode: 0o600, UID: 0, GID: 0, Nlink: 1,
				Size:  20 * ext4meta.BlockSize,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Xattrs: map[string][]byte{
				"user.large":      bytes.Repeat([]byte("X"), 300),
				"security.custom": []byte("cap-value"),
				"trusted.overlay": []byte("yes"),
			},
			Extents: multiExtents,
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 5, Kind: layer.KindRegular, Mode: 0o644, UID: 0, GID: 0, Nlink: 1,
				Size:  2500,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Extents: []layer.FileExtent{
				{FileOffset: 0, Length: 5, Key: key3, ObjectOffset: 0},
				{FileOffset: 100, Length: 10, Key: key3, ObjectOffset: 10},
				{FileOffset: 2490, Length: 10, Key: key3, ObjectOffset: 20},
			},
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 6, Kind: layer.KindSymlink, Mode: 0o777, UID: 0, GID: 0, Nlink: 1, Size: 9,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno:     layer.RootIno,
			SymlinkTarget: "small.txt",
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 7, Kind: layer.KindSymlink, Mode: 0o777, UID: 0, GID: 0, Nlink: 1,
				Size:  int64(len(strings.Repeat("long-segment/", 10))),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno:     layer.RootIno,
			SymlinkTarget: strings.Repeat("long-segment/", 10),
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 8, Kind: layer.KindChar, Mode: 0o666, UID: 0, GID: 0, Nlink: 1,
				Rdev:  testDev(1, 3),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 9, Kind: layer.KindBlock, Mode: 0o660, UID: 0, GID: 0, Nlink: 1,
				Rdev:  testDev(259, 1024),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 10, Kind: layer.KindFIFO, Mode: 0o644, UID: 0, GID: 0, Nlink: 1,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 11, Kind: layer.KindSocket, Mode: 0o755, UID: 0, GID: 0, Nlink: 1,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
		},
	)

	var bigEntries []layer.DirEntry
	nextIno := layer.Ino(100)
	for i := range 220 {
		name := fmt.Sprintf("entry_%04d_padding_name_for_multiblock_dir.txt", i)
		bigEntries = append(bigEntries, layer.DirEntry{
			Name: name,
			Ino:  nextIno,
			Kind: layer.KindRegular,
		})
		inodes = append(inodes, layer.ExportedInode{
			Attr: layer.Attr{
				Ino: nextIno, Kind: layer.KindRegular, Mode: 0o644, UID: 0, GID: 0, Nlink: 1, Size: 0,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: 12,
			Extents:   []layer.FileExtent{},
		})
		nextIno++
	}
	inodes = append(inodes, layer.ExportedInode{
		Attr: layer.Attr{
			Ino: 12, Kind: layer.KindDir, Mode: 0o755, UID: 0, GID: 0, Nlink: 2,
			Atime: now, Mtime: now, Ctime: now,
		},
		ParentIno: layer.RootIno,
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
