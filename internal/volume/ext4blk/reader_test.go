package ext4blk_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestReadFSValidationAndUnwrittenExtents(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	inodes := []fstree.ExportedInode{
		{
			Attr: fstree.Attr{
				Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
			Entries: []fstree.DirEntry{
				{Name: "bad-entry-name", Ino: 2, Kind: fstree.KindRegular},
				{Name: "lnk", Ino: 3, Kind: fstree.KindSymlink},
			},
		},
		{
			Attr: fstree.Attr{
				Ino: 2, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1, Size: 4096,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: fstree.RootIno,
		},
		{
			Attr: fstree.Attr{
				Ino: 3, Kind: fstree.KindSymlink, Mode: 0o777, Nlink: 1,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno:     fstree.RootIno,
			SymlinkTarget: "ok-target-symlink",
		},
	}
	bundle, err := ext4meta.SynthesizeBundle(inodes, testDiskSizeBytes)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}

	raw := make([]byte, 8<<20)
	for _, mb := range bundle.MetaBlocks {
		off := int(mb.LBA) * ext4meta.BlockSize
		if off+ext4meta.BlockSize <= len(raw) {
			copy(raw[off:off+ext4meta.BlockSize], mb.Data)
		}
	}

	invalidCases := []struct {
		name    string
		needle  string
		corrupt byte
	}{
		{name: "non-utf8-dir-entry", needle: "bad-entry-name", corrupt: 0xFF},
		{name: "non-utf8-symlink-target", needle: "ok-target-symlink", corrupt: 0xFE},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			img := slices.Clone(raw)
			idx := bytes.Index(img, []byte(tc.needle))
			if idx < 0 {
				t.Fatalf("needle %q not found in synthesized image", tc.needle)
			}
			img[idx] = tc.corrupt
			if _, err := ext4blk.ReadFS(bytes.NewReader(img)); !errors.Is(err, ext4blk.ErrInvalidInput) {
				t.Errorf("ReadFS(%s) err = %v, want %v", tc.name, err, ext4blk.ErrInvalidInput)
			}
		})
	}

	t.Run("unwritten-extent-zeros", func(t *testing.T) {
		unwrittenImg := slices.Clone(raw)
		sb, err := ext4meta.DecodeSuperblock(unwrittenImg[ext4meta.SuperblockOffset : ext4meta.SuperblockOffset+ext4meta.SuperblockSize])
		if err != nil {
			t.Fatalf("DecodeSuperblock: %v", err)
		}
		gd, err := ext4meta.DecodeGroupDesc(unwrittenImg[ext4meta.BlockSize : ext4meta.BlockSize+ext4meta.GroupDescSize])
		if err != nil {
			t.Fatalf("DecodeGroupDesc: %v", err)
		}
		fileExt4Ino := bundle.BaseManifest.ByPath()["/bad-entry-name"].Ext4Ino
		local := (fileExt4Ino - 1) % sb.InodesPerGroup
		inoOff := int(gd.InodeTableLo)*ext4meta.BlockSize + int(local)*int(sb.InodeSize)
		parsedIno, err := ext4meta.DecodeInode(unwrittenImg[inoOff : inoOff+int(sb.InodeSize)])
		if err != nil {
			t.Fatalf("DecodeInode: %v", err)
		}
		const dataLBA = 1500
		copy(unwrittenImg[dataLBA*ext4meta.BlockSize:(dataLBA+1)*ext4meta.BlockSize], bytes.Repeat([]byte{0xAB}, ext4meta.BlockSize))
		setInlineExtents(t, &parsedIno, []ext4meta.ExtentLeaf{{
			LogicalBlock:  0,
			Length:        1,
			Unwritten:     true,
			PhysicalBlock: dataLBA,
		}})
		if err := ext4meta.EncodeInode(unwrittenImg[inoOff:inoOff+int(sb.InodeSize)], parsedIno); err != nil {
			t.Fatalf("EncodeInode: %v", err)
		}
		fs, err := ext4blk.ReadFS(bytes.NewReader(unwrittenImg))
		if err != nil {
			t.Fatalf("ReadFS unwritten: %v", err)
		}
		got, err := fs.ReadFile(fs.ByPath["/bad-entry-name"])
		if err != nil {
			t.Fatalf("ReadFile unwritten: %v", err)
		}
		assertBytesEqual(t, "unwritten extent", got, make([]byte, 4096))
	})
}

func TestReadFSHTreeDir(t *testing.T) {
	_, snap, sb := setupHTreeSnapshot(t)
	if sb.FeatureCompat&ext4meta.FeatureCompatDirIndex == 0 {
		t.Errorf("sb.FeatureCompat = 0x%x, want FeatureCompatDirIndex (0x%x) set", sb.FeatureCompat, ext4meta.FeatureCompatDirIndex)
	}

	parsedFS, err := ext4blk.ReadFS(snap)
	if err != nil {
		t.Fatalf("ReadFS on HTree dir: %v", err)
	}
	for _, path := range []string{"/htree", "/htree/a.txt", "/htree/b.txt"} {
		if parsedFS.ByPath[path] == nil {
			t.Errorf("parsedFS.ByPath[%q] = nil, want entry", path)
		}
	}
}
