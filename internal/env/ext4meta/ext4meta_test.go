package ext4meta_test

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/objectstore"
)

const (
	testBlockSize     = ext4meta.BlockSize
	testInodeSize     = 256
	testGroupDescSize = 32
	testRootIno       = 2
	testSuperMagic    = 0xEF53
	testExtentMagic   = 0xF30A
	testXattrMagic    = 0xEA020000
	testDiskAlignment = 32768 * testBlockSize
)

func TestSynthesizeRichImage(t *testing.T) {
	inodes, objData, wantSmall, wantSparse := buildRichInodes()

	bundle, err := ext4meta.Synthesize(inodes, 512<<20)
	if err != nil {
		t.Fatalf("Synthesize: %v", err)
	}
	if bundle.DiskSizeBytes != 512<<20 || bundle.BlockSize != testBlockSize {
		t.Fatalf("bundle header = (%d, %d), want (%d, %d)", bundle.DiskSizeBytes, bundle.BlockSize, 512<<20, testBlockSize)
	}

	bundle2, err := ext4meta.Synthesize(inodes, 512<<20)
	if err != nil {
		t.Fatalf("Synthesize(2): %v", err)
	}
	if !reflect.DeepEqual(bundle, bundle2) {
		t.Fatalf("Synthesize is not deterministic across identical inputs")
	}

	imgPath := materializeImage(t, bundle, objData)
	f, err := os.Open(imgPath)
	if err != nil {
		t.Fatalf("open image: %v", err)
	}
	defer f.Close()

	ins := openExt4Inspector(t, f)
	if ins.featureCompat&0x002C != 0x002C {
		t.Errorf("FeatureCompat = 0x%x, want has_journal|ext_attr|dir_index (0x2c)", ins.featureCompat)
	}

	smallIno, smallRaw := ins.lookup(t, "/small.txt")
	hardIno, _ := ins.lookup(t, "/hardlink.txt")
	if smallIno != hardIno || smallRaw.links != 2 || smallRaw.uid != 70000 || smallRaw.gid != 70001 {
		t.Errorf("small/hardlink = (ino=%d/%d links=%d uid=%d gid=%d)", smallIno, hardIno, smallRaw.links, smallRaw.uid, smallRaw.gid)
	}
	if got := ins.readFileData(t, smallRaw); !bytes.Equal(got, wantSmall) {
		t.Errorf("/small.txt content mismatch (len=%d, want=%d)", len(got), len(wantSmall))
	}
	if xattrs := parseInlineXattrs(smallRaw.inlineBody); string(xattrs["user.tag"]) != "inline-ok" {
		t.Errorf("/small.txt inline xattrs = %q, want user.tag=inline-ok", xattrs)
	}

	_, sparseRaw := ins.lookup(t, "/sparse_multi.bin")
	if got := ins.readFileData(t, sparseRaw); !bytes.Equal(got, wantSparse) {
		t.Errorf("/sparse_multi.bin content mismatch (len=%d, want=%d)", len(got), len(wantSparse))
	}
	if xattrs := ins.readExternalXattrs(t, sparseRaw.fileACLLo); string(xattrs["security.custom"]) != "cap-value" || len(xattrs["user.large"]) != 300 {
		t.Errorf("/sparse_multi.bin external xattrs = %v", xattrs)
	}

	_, subRaw := ins.lookup(t, "/subblock.bin")
	subData := ins.readFileData(t, subRaw)
	if string(subData[0:5]) != "partA" || string(subData[100:110]) != "partB-subb" || string(subData[2490:2500]) != "lock-data-" {
		t.Errorf("/subblock.bin segments mismatch: %q / %q / %q", subData[0:5], subData[100:110], subData[2490:2500])
	}

	_, fastRaw := ins.lookup(t, "/fast.lnk")
	if string(fastRaw.block[:fastRaw.size]) != "small.txt" {
		t.Errorf("/fast.lnk target = %q, want small.txt", string(fastRaw.block[:fastRaw.size]))
	}
	_, slowRaw := ins.lookup(t, "/slow.lnk")
	if got, want := string(ins.readFileData(t, slowRaw)), strings.Repeat("long-segment/", 10); got != want {
		t.Errorf("/slow.lnk target = %q, want %q", got, want)
	}

	_, chrRaw := ins.lookup(t, "/null.chr")
	if got := decodeRdev(chrRaw.block); got != encodeDev(1, 3) {
		t.Errorf("/null.chr rdev = 0x%x, want 0x%x", got, encodeDev(1, 3))
	}
	_, blkRaw := ins.lookup(t, "/disk.blk")
	if got := decodeRdev(blkRaw.block); got != encodeDev(259, 1024) {
		t.Errorf("/disk.blk rdev = 0x%x, want 0x%x", got, encodeDev(259, 1024))
	}
	_, fifoRaw := ins.lookup(t, "/pipe.fifo")
	_, sockRaw := ins.lookup(t, "/ipc.sock")
	if fifoRaw.mode&0xF000 != 0x1000 || sockRaw.mode&0xF000 != 0xC000 {
		t.Errorf("special modes = (fifo=0x%x sock=0x%x)", fifoRaw.mode, sockRaw.mode)
	}

	_, bigDirRaw := ins.lookup(t, "/bigdir")
	if entries := ins.readDirEntries(t, bigDirRaw); len(entries) != 222 {
		t.Errorf("/bigdir entry count = %d, want 222 (., .., + 220 files)", len(entries))
	}

	runFsckIfAvailable(t, imgPath)
}

func TestSynthesizeAutoExpand(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	const fileCount = 9000
	entries := make([]ext4meta.DirEntry, fileCount)
	inodes := make([]ext4meta.InputInode, 0, fileCount+1)
	for i := range fileCount {
		ino := ext4meta.Ino(i + 2)
		entries[i] = ext4meta.DirEntry{Name: fmt.Sprintf("f_%05d", i), Ino: ino, Kind: ext4meta.KindRegular}
	}
	inodes = append(inodes, ext4meta.InputInode{
		Ino: ext4meta.InputRootIno, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindDir,
		Mode: 0o755, Nlink: 2, Atime: now, Mtime: now, Ctime: now, Entries: entries,
	})
	for i := range fileCount {
		inodes = append(inodes, ext4meta.InputInode{
			Ino: ext4meta.Ino(i + 2), ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o644, Nlink: 1, Atime: now, Mtime: now, Ctime: now,
		})
	}

	bundle, err := ext4meta.Synthesize(inodes, 0)
	if err != nil {
		t.Fatalf("Synthesize: %v", err)
	}
	if bundle.DiskSizeBytes < 256<<20 || bundle.DiskSizeBytes%testDiskAlignment != 0 {
		t.Errorf("DiskSizeBytes = %d, want >= %d and multiple of %d", bundle.DiskSizeBytes, 256<<20, testDiskAlignment)
	}

	imgPath := materializeImage(t, bundle, nil)
	f, err := os.Open(imgPath)
	if err != nil {
		t.Fatalf("open image: %v", err)
	}
	defer f.Close()
	ins := openExt4Inspector(t, f)
	if ins.inodesCount < fileCount+11 {
		t.Errorf("inodesCount = %d, want >= %d", ins.inodesCount, fileCount+11)
	}
	runFsckIfAvailable(t, imgPath)
}

func TestBundleCodec(t *testing.T) {
	inodes, _, _, _ := buildRichInodes()
	bundle, err := ext4meta.Synthesize(inodes, 128<<20)
	if err != nil {
		t.Fatalf("Synthesize: %v", err)
	}

	encoded, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	decoded, err := ext4meta.DecodeBundle(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if !reflect.DeepEqual(decoded, bundle) {
		t.Errorf("DecodeBundle round-trip diverged (metaBlocks=%d/%d dataRuns=%d/%d)",
			len(decoded.MetaBlocks), len(bundle.MetaBlocks),
			len(decoded.DataRuns), len(bundle.DataRuns))
	}
}

func TestExpand(t *testing.T) {
	inodes, objData, wantSmall, wantSparse := buildRichInodes()
	base, err := ext4meta.Synthesize(inodes, 128<<20)
	if err != nil {
		t.Fatalf("Synthesize: %v", err)
	}
	baseSBOrig := bytes.Clone(base.MetaBlocks[0].Data)

	const targetSize int64 = 20 << 30
	overlay, err := ext4meta.Expand(base, targetSize)
	if err != nil {
		t.Fatalf("Expand(20GiB): %v", err)
	}
	if overlay.DiskSizeBytes != targetSize {
		t.Fatalf("overlay.DiskSizeBytes = %d, want %d", overlay.DiskSizeBytes, targetSize)
	}
	if !bytes.Equal(base.MetaBlocks[0].Data, baseSBOrig) {
		t.Fatalf("Expand mutated base MetaBlocks")
	}

	r := &overlayReaderAt{base: base, overrides: overlay.MetaOverrides, objData: objData}
	ins := openExt4Inspector(t, r)
	wantGroups := uint32(targetSize / ext4meta.DiskSizeAlignment)
	if ins.inodesCount != wantGroups*8192 {
		t.Fatalf("inodesCount = %d, want %d", ins.inodesCount, wantGroups*8192)
	}

	sb := make([]byte, 1024)
	if _, err := r.ReadAt(sb, 1024); err != nil {
		t.Fatalf("read superblock: %v", err)
	}
	if got := binary.LittleEndian.Uint32(sb[0x04:0x08]); got != wantGroups*32768 {
		t.Fatalf("blocksCount = %d, want %d", got, wantGroups*32768)
	}
	if binary.LittleEndian.Uint32(sb[0x60:0x64])&0x0200 == 0 || sb[0x174] != 4 || binary.LittleEndian.Uint32(sb[0x64:0x68])&0x0010 == 0 {
		t.Fatalf("missing flex_bg/gdt_csum features: incompat=0x%x ro_compat=0x%x log_flex=%d",
			binary.LittleEndian.Uint32(sb[0x60:0x64]), binary.LittleEndian.Uint32(sb[0x64:0x68]), sb[0x174])
	}
	if binary.LittleEndian.Uint32(sb[0x5C:0x60])&0x1000 == 0 {
		t.Fatalf("missing orphan_file feature: compat=0x%x", binary.LittleEndian.Uint32(sb[0x5C:0x60]))
	}
	orphanIno := binary.LittleEndian.Uint32(sb[0x280:0x284])
	if orphanIno == 0 {
		t.Fatalf("s_orphan_file_inum = 0, want non-zero")
	}
	orphanGroup := (orphanIno - 1) / 8192
	sbFreeBlocks := binary.LittleEndian.Uint32(sb[0x0C:0x10])
	sbFreeInodes := binary.LittleEndian.Uint32(sb[0x10:0x14])

	gdt := make([]byte, int(wantGroups)*testGroupDescSize)
	if _, err := r.ReadAt(gdt, testBlockSize); err != nil {
		t.Fatalf("read gdt: %v", err)
	}
	var sumFreeBlocks, sumFreeInodes uint32
	for g := range wantGroups {
		off := int(g) * testGroupDescSize
		bbLBA := uint64(binary.LittleEndian.Uint32(gdt[off : off+4]))
		freeBlks := uint32(binary.LittleEndian.Uint16(gdt[off+12 : off+14]))
		freeInos := uint32(binary.LittleEndian.Uint16(gdt[off+14 : off+16]))
		flags := binary.LittleEndian.Uint16(gdt[off+18 : off+20])
		itableUnused := binary.LittleEndian.Uint16(gdt[off+28 : off+30])
		sumFreeBlocks += freeBlks
		sumFreeInodes += freeInos

		if g == orphanGroup {
			if flags != 0x0004 || itableUnused != 8191 || freeInos != 8191 {
				t.Fatalf("orphan group %d flags=0x%x itable_unused=%d free_inos=%d, want 0x4 / 8191 / 8191", g, flags, itableUnused, freeInos)
			}
		} else if g >= 1 && (flags&^0x0002 != 0x0005 || itableUnused != 8192) {
			t.Fatalf("expanded group %d flags=0x%x itable_unused=%d, want 0x5|0x7 / 8192", g, flags, itableUnused)
		}
		if flags&0x0002 == 0 {
			bb := ins.readBlock(t, bbLBA)
			var usedBits uint32
			for _, b := range bb {
				usedBits += uint32(bits.OnesCount8(b))
			}
			if 32768-usedBits != freeBlks {
				t.Fatalf("group %d bitmap free=%d != gdt free=%d", g, 32768-usedBits, freeBlks)
			}
		}
	}
	if sumFreeBlocks != sbFreeBlocks || sumFreeInodes != sbFreeInodes {
		t.Fatalf("free sums = (%d, %d), sb = (%d, %d)", sumFreeBlocks, sumFreeInodes, sbFreeBlocks, sbFreeInodes)
	}

	orphanRaw := ins.readInode(t, orphanIno)
	const wantOrphanBytes uint64 = 64 * testBlockSize
	if orphanRaw.mode != 0x8000|0o600 || orphanRaw.links != 1 || orphanRaw.size != wantOrphanBytes {
		t.Fatalf("orphan inode %d = (mode=0x%x links=%d size=%d), want (0x8180, 1, %d)", orphanIno, orphanRaw.mode, orphanRaw.links, orphanRaw.size, wantOrphanBytes)
	}
	orphanData := ins.readFileData(t, orphanRaw)
	for b := range 64 {
		tail := orphanData[(b+1)*testBlockSize-8 : (b+1)*testBlockSize]
		if magic := binary.LittleEndian.Uint32(tail[0:4]); magic != 0x0b10ca04 {
			t.Fatalf("orphan block %d magic = 0x%x, want 0x0b10ca04", b, magic)
		}
		if csum := binary.LittleEndian.Uint32(tail[4:8]); csum != 0 {
			t.Fatalf("orphan block %d csum = 0x%x, want 0", b, csum)
		}
	}

	for _, g := range []uint32{1, 3, 9, 125} {
		bkSB := ins.readBlock(t, uint64(g)*32768)[:1024]
		if got := binary.LittleEndian.Uint16(bkSB[0x5A:0x5C]); got != uint16(g) {
			t.Fatalf("backup sb group %d BlockGroupNr = %d", g, got)
		}
		if binary.LittleEndian.Uint32(bkSB[0x04:0x08]) != wantGroups*32768 {
			t.Fatalf("backup sb group %d blocksCount mismatch", g)
		}
		if binary.LittleEndian.Uint32(bkSB[0x5C:0x60])&0x1000 == 0 || binary.LittleEndian.Uint32(bkSB[0x280:0x284]) != orphanIno {
			t.Fatalf("backup sb group %d missing orphan_file", g)
		}
		bkGDT := make([]byte, len(gdt))
		if _, err := r.ReadAt(bkGDT, int64(uint64(g)*32768+1)*testBlockSize); err != nil {
			t.Fatalf("read backup gdt group %d: %v", g, err)
		}
		if !bytes.Equal(bkGDT, gdt) {
			t.Fatalf("backup gdt group %d differs from primary", g)
		}
	}

	_, smallRaw := ins.lookup(t, "/small.txt")
	if got := ins.readFileData(t, smallRaw); !bytes.Equal(got, wantSmall) {
		t.Fatalf("/small.txt mismatch after Expand")
	}
	_, sparseRaw := ins.lookup(t, "/sparse_multi.bin")
	if got := ins.readFileData(t, sparseRaw); !bytes.Equal(got, wantSparse) {
		t.Fatalf("/sparse_multi.bin mismatch after Expand")
	}

	expBundle := &ext4meta.Bundle{
		DiskSizeBytes: overlay.DiskSizeBytes,
		MetaBlocks:    slices.Clone(base.MetaBlocks),
		DataRuns:      base.DataRuns,
	}
	for lba, data := range overlay.MetaOverrides {
		expBundle.MetaBlocks = append(expBundle.MetaBlocks, ext4meta.MetaBlock{LBA: lba, Data: data})
	}
	runFsckIfAvailable(t, materializeImage(t, expBundle, objData))

	if _, err := ext4meta.Expand(base, 64<<20); !errors.Is(err, ext4meta.ErrInvalidFormat) {
		t.Fatalf("Expand(< base) = %v, want ErrInvalidFormat", err)
	}
	if _, err := ext4meta.Expand(base, ext4meta.MaxExpandableBytes+1); !errors.Is(err, ext4meta.ErrInvalidFormat) {
		t.Fatalf("Expand(> max) = %v, want ErrInvalidFormat", err)
	}
	legacy := &ext4meta.Bundle{
		DiskSizeBytes: base.DiskSizeBytes,
		BlockSize:     base.BlockSize,
		MetaBlocks:    slices.Clone(base.MetaBlocks),
	}
	gdtBlk := bytes.Clone(base.MetaBlocks[1].Data)
	binary.LittleEndian.PutUint32(gdtBlk[0:4], 2)
	legacy.MetaBlocks[1] = ext4meta.MetaBlock{LBA: 1, Data: gdtBlk}
	if _, err := ext4meta.Expand(legacy, targetSize); !errors.Is(err, ext4meta.ErrInvalidFormat) {
		t.Fatalf("Expand(legacy unreserved) = %v, want ErrInvalidFormat", err)
	}
}

func TestExpandJournalScaling64GiB(t *testing.T) {
	inodes, objData, _, _ := buildRichInodes()
	base, err := ext4meta.Synthesize(inodes, 128<<20)
	if err != nil {
		t.Fatalf("Synthesize: %v", err)
	}

	const (
		targetSize        int64  = 64 << 30
		wantJournalBlocks uint32 = 122880
		wantJournalBytes  uint64 = uint64(wantJournalBlocks) * testBlockSize
	)
	overlay, err := ext4meta.Expand(base, targetSize)
	if err != nil {
		t.Fatalf("Expand(64GiB): %v", err)
	}

	r := &overlayReaderAt{base: base, overrides: overlay.MetaOverrides, objData: objData}
	ins := openExt4Inspector(t, r)
	jIno := ins.readInode(t, 8)
	if jIno.size != wantJournalBytes {
		t.Fatalf("journal inode size = %d, want %d", jIno.size, wantJournalBytes)
	}

	sb := make([]byte, 1024)
	if _, err := r.ReadAt(sb, 1024); err != nil {
		t.Fatalf("read superblock: %v", err)
	}
	if !bytes.Equal(sb[0x10C:0x10C+60], jIno.block[:]) {
		t.Fatalf("s_jnl_blocks extent tree does not match inode 8")
	}
	if got := binary.LittleEndian.Uint32(sb[0x10C+64 : 0x10C+68]); uint64(got) != wantJournalBytes {
		t.Fatalf("s_jnl_blocks size = %d, want %d", got, wantJournalBytes)
	}

	firstJnlLBA := uint64(binary.LittleEndian.Uint32(jIno.block[20:24])) | (uint64(binary.LittleEndian.Uint16(jIno.block[18:20])) << 32)
	jSB := ins.readBlock(t, firstJnlLBA)
	if magic := binary.BigEndian.Uint32(jSB[0x00:0x04]); magic != 0xC03B3998 {
		t.Fatalf("jbd2 magic = 0x%x, want 0xC03B3998", magic)
	}
	if maxLen := binary.BigEndian.Uint32(jSB[0x10:0x14]); maxLen != wantJournalBlocks {
		t.Fatalf("jbd2 s_maxlen = %d, want %d", maxLen, wantJournalBlocks)
	}
	if !bytes.Equal(jSB[0x30:0x40], sb[0x68:0x78]) {
		t.Fatalf("jbd2 UUID does not match superblock UUID")
	}

	expBundle := &ext4meta.Bundle{
		DiskSizeBytes: overlay.DiskSizeBytes,
		MetaBlocks:    slices.Clone(base.MetaBlocks),
		DataRuns:      base.DataRuns,
	}
	for lba, data := range overlay.MetaOverrides {
		expBundle.MetaBlocks = append(expBundle.MetaBlocks, ext4meta.MetaBlock{LBA: lba, Data: data})
	}
	runFsckIfAvailable(t, materializeImage(t, expBundle, objData))
}

type overlayReaderAt struct {
	base      *ext4meta.Bundle
	overrides map[uint64][]byte
	objData   map[objectstore.ObjectKey][]byte
}

func (o *overlayReaderAt) ReadAt(p []byte, off int64) (int, error) {
	for done := 0; done < len(p); {
		cur := off + int64(done)
		lba := uint64(cur / testBlockSize)
		inBlk := cur % testBlockSize
		take := min(int64(len(p)-done), testBlockSize-inBlk)
		dst := p[done : done+int(take)]

		if blk, ok := o.overrides[lba]; ok {
			copy(dst, blk[inBlk:inBlk+take])
		} else if idx, ok := slices.BinarySearchFunc(o.base.MetaBlocks, lba, func(b ext4meta.MetaBlock, target uint64) int {
			return cmp.Compare(b.LBA, target)
		}); ok {
			copy(dst, o.base.MetaBlocks[idx].Data[inBlk:inBlk+take])
		} else {
			clear(dst)
			for _, dr := range o.base.DataRuns {
				if lba < dr.StartLBA || lba >= dr.StartLBA+dr.BlockCount {
					continue
				}
				diskStart := int64(dr.StartLBA)*testBlockSize + int64(dr.BlockOffset)
				diskEnd := diskStart + int64(dr.ValidBytes)
				ovStart := max(cur, diskStart)
				ovEnd := min(cur+take, diskEnd)
				if ovStart < ovEnd {
					src := o.objData[dr.Extent.Key]
					srcOff := dr.Extent.ObjectOffset + (ovStart - diskStart)
					copy(dst[ovStart-cur:ovEnd-cur], src[srcOff:srcOff+(ovEnd-ovStart)])
				}
			}
		}
		done += int(take)
	}
	return len(p), nil
}

func encodeDev(major, minor uint32) uint64 {
	return uint64(minor&0xff) | (uint64(major&0xfff) << 8) |
		(uint64(minor&^uint32(0xff)) << 12) | (uint64(major&^uint32(0xfff)) << 32)
}

func decodeRdev(block [60]byte) uint64 {
	if old := binary.LittleEndian.Uint32(block[0:4]); old != 0 {
		return encodeDev((old>>8)&0xff, old&0xff)
	}
	v := binary.LittleEndian.Uint32(block[4:8])
	return encodeDev((v>>8)&0xfff, (v&0xff)|((v>>12)&^uint32(0xff)))
}

func buildRichInodes() ([]ext4meta.InputInode, map[objectstore.ObjectKey][]byte, []byte, []byte) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 555666777, time.UTC)
	key1 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000001")
	key2 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000002")
	key3 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000003")

	payload1 := bytes.Repeat([]byte("hello-bowl-ext4!"), 1024)
	payload2 := make([]byte, 32*testBlockSize)
	for i := range payload2 {
		payload2[i] = byte((i*31 + 7) & 0xFF)
	}
	objData := map[objectstore.ObjectKey][]byte{
		key1: payload1,
		key2: payload2,
		key3: []byte("partA-and-partB-subblock-data-1234567890"),
	}

	var multiExtents []ext4meta.FileExtent
	wantSparse := make([]byte, 20*testBlockSize)
	for i := range 10 {
		off := int64(i*2) * testBlockSize
		objOff := int64(i) * testBlockSize
		multiExtents = append(multiExtents, ext4meta.FileExtent{
			FileOffset: off, Length: testBlockSize, Key: key2, ObjectOffset: objOff,
		})
		copy(wantSparse[off:off+testBlockSize], payload2[objOff:objOff+testBlockSize])
	}

	inodes := []ext4meta.InputInode{
		{
			Ino: ext4meta.InputRootIno, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindDir,
			Mode: 0o755, Nlink: 3, Atime: now, Mtime: now, Ctime: now,
			Entries: []ext4meta.DirEntry{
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
			},
		},
		{
			Ino: 2, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o644, UID: 1000, GID: 1000, Nlink: 1, Atime: now, Mtime: now, Ctime: now,
		},
		{
			Ino: 3, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o640, UID: 70000, GID: 70001, Nlink: 2, Size: int64(len(payload1)),
			Atime: now, Mtime: now, Ctime: now,
			Xattrs:  map[string][]byte{"user.tag": []byte("inline-ok"), "user.empty": {}},
			Extents: []ext4meta.FileExtent{{FileOffset: 0, Length: int64(len(payload1)), Key: key1}},
		},
		{
			Ino: 4, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o600, Nlink: 1, Size: int64(len(wantSparse)), Atime: now, Mtime: now, Ctime: now,
			Xattrs: map[string][]byte{
				"user.large":      bytes.Repeat([]byte("X"), 300),
				"security.custom": []byte("cap-value"),
				"trusted.overlay": []byte("yes"),
			},
			Extents: multiExtents,
		},
		{
			Ino: 5, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o644, Nlink: 1, Size: 2500, Atime: now, Mtime: now, Ctime: now,
			Extents: []ext4meta.FileExtent{
				{FileOffset: 0, Length: 5, Key: key3, ObjectOffset: 0},
				{FileOffset: 100, Length: 10, Key: key3, ObjectOffset: 10},
				{FileOffset: 2490, Length: 10, Key: key3, ObjectOffset: 20},
			},
		},
		{
			Ino: 6, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindSymlink,
			Mode: 0o777, Nlink: 1, Size: 9, SymlinkTarget: "small.txt", Atime: now, Mtime: now, Ctime: now,
		},
		{
			Ino: 7, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindSymlink,
			Mode: 0o777, Nlink: 1, Size: int64(len(strings.Repeat("long-segment/", 10))),
			SymlinkTarget: strings.Repeat("long-segment/", 10), Atime: now, Mtime: now, Ctime: now,
		},
		{
			Ino: 8, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindChar,
			Mode: 0o666, Nlink: 1, Rdev: encodeDev(1, 3), Atime: now, Mtime: now, Ctime: now,
		},
		{
			Ino: 9, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindBlock,
			Mode: 0o660, Nlink: 1, Rdev: encodeDev(259, 1024), Atime: now, Mtime: now, Ctime: now,
		},
		{
			Ino: 10, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindFIFO,
			Mode: 0o644, Nlink: 1, Atime: now, Mtime: now, Ctime: now,
		},
		{
			Ino: 11, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindSocket,
			Mode: 0o755, Nlink: 1, Atime: now, Mtime: now, Ctime: now,
		},
	}

	var bigEntries []ext4meta.DirEntry
	for i := range 220 {
		ino := ext4meta.Ino(100 + i)
		bigEntries = append(bigEntries, ext4meta.DirEntry{
			Name: fmt.Sprintf("entry_%04d_padding_name_for_multiblock_dir.txt", i),
			Ino:  ino,
			Kind: ext4meta.KindRegular,
		})
		inodes = append(inodes, ext4meta.InputInode{
			Ino: ino, ParentIno: 12, Kind: ext4meta.KindRegular,
			Mode: 0o644, Nlink: 1, Atime: now, Mtime: now, Ctime: now,
		})
	}
	inodes = append(inodes, ext4meta.InputInode{
		Ino: 12, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindDir,
		Mode: 0o755, Nlink: 2, Atime: now, Mtime: now, Ctime: now, Entries: bigEntries,
	})
	return inodes, objData, payload1, wantSparse
}

func materializeImage(t *testing.T, bundle *ext4meta.Bundle, objData map[objectstore.ObjectKey][]byte) string {
	t.Helper()
	imgPath := filepath.Join(t.TempDir(), "test.ext4")
	f, err := os.Create(imgPath)
	if err != nil {
		t.Fatalf("create image: %v", err)
	}
	defer f.Close()
	if err := f.Truncate(bundle.DiskSizeBytes); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	for _, mb := range bundle.MetaBlocks {
		if _, err := f.WriteAt(mb.Data, int64(mb.LBA)*testBlockSize); err != nil {
			t.Fatalf("write meta %d: %v", mb.LBA, err)
		}
	}
	for _, dr := range bundle.DataRuns {
		src := objData[dr.Extent.Key]
		chunk := src[dr.Extent.ObjectOffset : dr.Extent.ObjectOffset+dr.Extent.Length]
		if _, err := f.WriteAt(chunk, int64(dr.StartLBA)*testBlockSize+int64(dr.BlockOffset)); err != nil {
			t.Fatalf("write run %d: %v", dr.StartLBA, err)
		}
	}
	return imgPath
}

func runFsckIfAvailable(t *testing.T, imgPath string) {
	t.Helper()
	fsckBin, err := exec.LookPath("fsck.ext4")
	if err != nil {
		fsckBin, err = exec.LookPath("e2fsck")
	}
	if err != nil {
		return
	}
	out, err := exec.CommandContext(t.Context(), fsckBin, "-fn", imgPath).CombinedOutput()
	if err != nil {
		t.Fatalf("%s -fn failed (%v):\n%s", fsckBin, err, out)
	}
	t.Logf("%s -fn passed: %s", fsckBin, strings.TrimSpace(string(out)))
}

type ext4Inspector struct {
	r              io.ReaderAt
	inodesCount    uint32
	inodesPerGroup uint32
	featureCompat  uint32
	itableLBAs     []uint64
}

type testInode struct {
	mode       uint16
	uid, gid   uint32
	size       uint64
	links      uint16
	block      [60]byte
	fileACLLo  uint32
	inlineBody []byte
}

func openExt4Inspector(t *testing.T, r io.ReaderAt) *ext4Inspector {
	t.Helper()
	sb := make([]byte, 1024)
	if _, err := r.ReadAt(sb, 1024); err != nil {
		t.Fatalf("read superblock: %v", err)
	}
	if magic := binary.LittleEndian.Uint16(sb[0x38:0x3A]); magic != testSuperMagic {
		t.Fatalf("superblock magic = 0x%x, want 0x%x", magic, testSuperMagic)
	}
	blocksCount := binary.LittleEndian.Uint32(sb[0x04:0x08])
	blocksPerGroup := binary.LittleEndian.Uint32(sb[0x20:0x24])
	numGroups := (blocksCount + blocksPerGroup - 1) / blocksPerGroup
	gdt := make([]byte, numGroups*testGroupDescSize)
	if _, err := r.ReadAt(gdt, testBlockSize); err != nil {
		t.Fatalf("read gdt: %v", err)
	}
	itableLBAs := make([]uint64, numGroups)
	for i := range numGroups {
		off := i * testGroupDescSize
		itableLBAs[i] = uint64(binary.LittleEndian.Uint32(gdt[off+8 : off+12]))
	}
	return &ext4Inspector{
		r:              r,
		inodesCount:    binary.LittleEndian.Uint32(sb[0x00:0x04]),
		inodesPerGroup: binary.LittleEndian.Uint32(sb[0x28:0x2C]),
		featureCompat:  binary.LittleEndian.Uint32(sb[0x5C:0x60]),
		itableLBAs:     itableLBAs,
	}
}

func (ins *ext4Inspector) readBlock(t *testing.T, lba uint64) []byte {
	t.Helper()
	blk := make([]byte, testBlockSize)
	if _, err := ins.r.ReadAt(blk, int64(lba)*testBlockSize); err != nil {
		t.Fatalf("read block %d: %v", lba, err)
	}
	return blk
}

func (ins *ext4Inspector) readInode(t *testing.T, ino uint32) testInode {
	t.Helper()
	gIdx := (ino - 1) / ins.inodesPerGroup
	local := (ino - 1) % ins.inodesPerGroup
	off := int64(ins.itableLBAs[gIdx])*testBlockSize + int64(local)*testInodeSize
	buf := make([]byte, testInodeSize)
	if _, err := ins.r.ReadAt(buf, off); err != nil {
		t.Fatalf("read inode %d: %v", ino, err)
	}
	mode := binary.LittleEndian.Uint16(buf[0x00:0x02])
	size := uint64(binary.LittleEndian.Uint32(buf[0x04:0x08]))
	if mode&0xF000 == 0x8000 {
		size |= uint64(binary.LittleEndian.Uint32(buf[0x6C:0x70])) << 32
	}
	exSize := int(binary.LittleEndian.Uint16(buf[0x80:0x82]))
	var blk [60]byte
	copy(blk[:], buf[0x28:0x28+60])
	return testInode{
		mode:       mode,
		uid:        uint32(binary.LittleEndian.Uint16(buf[0x02:0x04])) | (uint32(binary.LittleEndian.Uint16(buf[0x78:0x7A])) << 16),
		gid:        uint32(binary.LittleEndian.Uint16(buf[0x18:0x1A])) | (uint32(binary.LittleEndian.Uint16(buf[0x7A:0x7C])) << 16),
		size:       size,
		links:      binary.LittleEndian.Uint16(buf[0x1A:0x1C]),
		block:      blk,
		fileACLLo:  binary.LittleEndian.Uint32(buf[0x68:0x6C]),
		inlineBody: buf[128+exSize:],
	}
}

func (ins *ext4Inspector) readFileData(t *testing.T, in testInode) []byte {
	t.Helper()
	out := make([]byte, in.size)
	var walk func(node []byte)
	walk = func(node []byte) {
		if magic := binary.LittleEndian.Uint16(node[0:2]); magic != testExtentMagic {
			t.Fatalf("bad extent magic 0x%x", magic)
		}
		entries := int(binary.LittleEndian.Uint16(node[2:4]))
		depth := binary.LittleEndian.Uint16(node[6:8])
		for i := range entries {
			e := node[12+i*12:]
			if depth == 0 {
				lBlk := uint64(binary.LittleEndian.Uint32(e[0:4]))
				length := uint64(binary.LittleEndian.Uint16(e[4:6]))
				pBlk := uint64(binary.LittleEndian.Uint32(e[8:12])) | (uint64(binary.LittleEndian.Uint16(e[6:8])) << 32)
				for b := range length {
					dstOff := (lBlk + b) * testBlockSize
					if dstOff >= in.size {
						break
					}
					copy(out[dstOff:], ins.readBlock(t, pBlk+b))
				}
			} else {
				leaf := uint64(binary.LittleEndian.Uint32(e[4:8])) | (uint64(binary.LittleEndian.Uint16(e[8:10])) << 32)
				walk(ins.readBlock(t, leaf))
			}
		}
	}
	walk(in.block[:])
	return out
}

func (ins *ext4Inspector) readDirEntries(t *testing.T, dir testInode) map[string]uint32 {
	t.Helper()
	raw := ins.readFileData(t, dir)
	out := make(map[string]uint32)
	for blkOff := 0; blkOff < len(raw); blkOff += testBlockSize {
		blk := raw[blkOff : blkOff+testBlockSize]
		for off := 0; off+8 <= len(blk); {
			ino := binary.LittleEndian.Uint32(blk[off : off+4])
			recLen := int(binary.LittleEndian.Uint16(blk[off+4 : off+6]))
			nameLen := int(blk[off+6])
			if ino != 0 {
				out[string(blk[off+8:off+8+nameLen])] = ino
			}
			off += recLen
		}
	}
	return out
}

func (ins *ext4Inspector) lookup(t *testing.T, path string) (uint32, testInode) {
	t.Helper()
	curIno := uint32(testRootIno)
	cur := ins.readInode(t, curIno)
	for part := range strings.SplitSeq(strings.TrimPrefix(path, "/"), "/") {
		if part == "" {
			continue
		}
		entries := ins.readDirEntries(t, cur)
		nextIno, ok := entries[part]
		if !ok {
			t.Fatalf("path %q missing component %q", path, part)
		}
		curIno = nextIno
		cur = ins.readInode(t, curIno)
	}
	return curIno, cur
}

func (ins *ext4Inspector) readExternalXattrs(t *testing.T, lba uint32) map[string][]byte {
	t.Helper()
	blk := ins.readBlock(t, uint64(lba))
	if binary.LittleEndian.Uint32(blk[0:4]) != testXattrMagic {
		t.Fatalf("bad external xattr magic at LBA %d", lba)
	}
	return parseXattrEntries(blk[32:], blk)
}

func parseInlineXattrs(body []byte) map[string][]byte {
	if len(body) < 4 || binary.LittleEndian.Uint32(body[0:4]) != testXattrMagic {
		return nil
	}
	return parseXattrEntries(body[4:], body[4:])
}

func parseXattrEntries(entries, base []byte) map[string][]byte {
	prefixes := map[uint8]string{1: "user.", 2: "system.posix_acl_access", 3: "system.posix_acl_default", 4: "trusted.", 6: "security.", 7: "system.", 8: "system.richacl"}
	out := make(map[string][]byte)
	for off := 0; off+4 <= len(entries) && binary.LittleEndian.Uint32(entries[off:off+4]) != 0; {
		nameLen := int(entries[off])
		prefix := prefixes[entries[off+1]]
		valOff := int(binary.LittleEndian.Uint16(entries[off+2 : off+4]))
		valSize := int(binary.LittleEndian.Uint32(entries[off+8 : off+12]))
		name := prefix + string(entries[off+16:off+16+nameLen])
		out[name] = append([]byte(nil), base[valOff:valOff+valSize]...)
		off += (16 + nameLen + 3) &^ 3
	}
	return out
}
