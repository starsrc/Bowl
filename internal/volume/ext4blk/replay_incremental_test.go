package ext4blk_test

import (
	"bytes"
	"encoding/binary"
	"slices"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestReplayIncrementalPartialOverwriteMultiMiB(t *testing.T) {
	const fileSize = 4 << 20
	const bs = ext4meta.BlockSize
	orig := makePattern(fileSize, 1)

	d := newExt4TestDisk(t, map[string][]byte{"big.bin": orig})
	entry := d.manifest.ByPath()["/big.bin"]
	if entry == nil || len(entry.Ext4Leaves) == 0 {
		t.Fatalf("missing /big.bin with populated Ext4Leaves")
	}

	const targetLBlk = 512
	var physLBA uint64
	found := false
	for _, lf := range entry.Ext4Leaves {
		if targetLBlk >= lf.LogicalBlock && targetLBlk < lf.LogicalBlock+uint32(lf.Length) {
			physLBA = lf.PhysicalBlock + uint64(targetLBlk-lf.LogicalBlock)
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("physical LBA for logical block %d not found", targetLBlk)
	}

	patch := bytes.Repeat([]byte{0xAB}, bs)
	if _, err := d.dev.WriteAt(patch, int64(physLBA)*bs); err != nil {
		t.Fatalf("WriteAt patch: %v", err)
	}
	in := d.readInode(t, entry.Ext4Ino)
	in.Mtime = in.Mtime.Add(time.Minute)
	d.writeInode(t, entry.Ext4Ino, in)

	d.commit(t)

	if d.upper.batchCalls != 1 {
		t.Errorf("batchCalls = %d, want 1", d.upper.batchCalls)
	}
	assertRecordedOps(t, "big.bin", d.upper.recordedOps, []recordedWriteOp{{
		Ino:       entry.LayerIno,
		Offset:    targetLBlk * bs,
		Size:      bs,
		BytesRead: bs,
	}})

	want := slices.Clone(orig)
	copy(want[targetLBlk*bs:(targetLBlk+1)*bs], patch)
	assertBytesEqual(t, "big.bin after 4KiB partial overwrite", d.upper.files[entry.LayerIno], want)
}

func TestReplayIncrementalAppendAlignedAndUnaligned(t *testing.T) {
	const bs = ext4meta.BlockSize
	alignedInit := makePattern(8*bs, 2)
	unalignedInit := makePattern(3*bs+777, 3)

	d := newExt4TestDisk(t, map[string][]byte{
		"aligned.bin":   alignedInit,
		"unaligned.bin": unalignedInit,
	})

	alignedEntry := d.manifest.ByPath()["/aligned.bin"]
	alignedAppendLBA := d.allocLBAs(2)
	alignedTail := makePattern(2*bs, 9)
	if _, err := d.dev.WriteAt(alignedTail, int64(alignedAppendLBA)*bs); err != nil {
		t.Fatalf("WriteAt aligned tail: %v", err)
	}
	inA := d.readInode(t, alignedEntry.Ext4Ino)
	leavesA := append(slices.Clone(alignedEntry.Ext4Leaves), ext4meta.ExtentLeaf{
		LogicalBlock:  8,
		Length:        2,
		PhysicalBlock: alignedAppendLBA,
	})
	setInlineExtents(t, &inA, leavesA)
	inA.Size = uint64(len(alignedInit) + len(alignedTail))
	d.writeInode(t, alignedEntry.Ext4Ino, inA)

	unalignedEntry := d.manifest.ByPath()["/unaligned.bin"]
	extra := makePattern(5000, 11)
	unalignedTailBlk3 := make([]byte, bs)

	var blk3Phys uint64
	for _, lf := range unalignedEntry.Ext4Leaves {
		if 3 >= lf.LogicalBlock && 3 < lf.LogicalBlock+uint32(lf.Length) {
			blk3Phys = lf.PhysicalBlock + uint64(3-lf.LogicalBlock)
		}
	}
	if _, err := d.dev.ReadAt(unalignedTailBlk3, int64(blk3Phys)*bs); err != nil {
		t.Fatalf("ReadAt blk3: %v", err)
	}
	copy(unalignedTailBlk3[777:], extra[:bs-777])
	if _, err := d.dev.WriteAt(unalignedTailBlk3, int64(blk3Phys)*bs); err != nil {
		t.Fatalf("WriteAt blk3: %v", err)
	}
	blk4Phys := d.allocLBAs(1)
	blk4Data := make([]byte, bs)
	copy(blk4Data, extra[bs-777:])
	if _, err := d.dev.WriteAt(blk4Data, int64(blk4Phys)*bs); err != nil {
		t.Fatalf("WriteAt blk4: %v", err)
	}
	inU := d.readInode(t, unalignedEntry.Ext4Ino)
	leavesU := append(slices.Clone(unalignedEntry.Ext4Leaves), ext4meta.ExtentLeaf{
		LogicalBlock:  4,
		Length:        1,
		PhysicalBlock: blk4Phys,
	})
	setInlineExtents(t, &inU, leavesU)
	inU.Size = uint64(len(unalignedInit) + len(extra))
	d.writeInode(t, unalignedEntry.Ext4Ino, inU)

	d.commit(t)

	opsByIno := make(map[layer.Ino][]recordedWriteOp)
	for _, op := range d.upper.recordedOps {
		opsByIno[op.Ino] = append(opsByIno[op.Ino], op)
	}

	t.Run("aligned-append", func(t *testing.T) {
		assertRecordedOps(t, "aligned.bin", opsByIno[alignedEntry.LayerIno], []recordedWriteOp{{
			Ino:       alignedEntry.LayerIno,
			Offset:    8 * bs,
			Size:      2 * bs,
			BytesRead: 2 * bs,
		}})
		assertBytesEqual(t, "aligned.bin", d.upper.files[alignedEntry.LayerIno], append(slices.Clone(alignedInit), alignedTail...))
	})

	t.Run("unaligned-append", func(t *testing.T) {
		wantUOff := int64(3 * bs)
		wantUSize := int64(len(unalignedInit)+len(extra)) - wantUOff
		assertRecordedOps(t, "unaligned.bin", opsByIno[unalignedEntry.LayerIno], []recordedWriteOp{{
			Ino:       unalignedEntry.LayerIno,
			Offset:    wantUOff,
			Size:      wantUSize,
			BytesRead: wantUSize,
		}})
		assertBytesEqual(t, "unaligned.bin", d.upper.files[unalignedEntry.LayerIno], append(slices.Clone(unalignedInit), extra...))
	})
}

func TestReplayIncrementalMetadataOnlyZeroBatchWrites(t *testing.T) {
	orig := makePattern(64*1024, 5)
	d := newExt4TestDisk(t, map[string][]byte{"meta.bin": orig})
	entry := d.manifest.ByPath()["/meta.bin"]

	in := d.readInode(t, entry.Ext4Ino)
	newMtime := in.Mtime.Add(2 * time.Hour)
	in.Mtime = newMtime
	in.Mode = (in.Mode & ext4meta.ModeTypeMask) | 0o600
	d.writeInode(t, entry.Ext4Ino, in)

	d.commit(t)

	if d.upper.batchCalls != 0 || len(d.upper.recordedOps) != 0 {
		t.Errorf("WriteFilesBatch calls = %d ops = %+v, want 0", d.upper.batchCalls, d.upper.recordedOps)
	}
	if d.upper.setAttrCalls == 0 {
		t.Errorf("setAttrCalls = 0, want > 0")
	}
	gotAttr := d.upper.attrs[entry.LayerIno]
	if gotAttr.Mode != 0o600 || !gotAttr.Mtime.Equal(newMtime) {
		t.Errorf("updated attr = (mode=%o mtime=%v), want (600, %v)", gotAttr.Mode, gotAttr.Mtime, newMtime)
	}
	assertBytesEqual(t, "meta.bin", d.upper.files[entry.LayerIno], orig)
}

func TestReplayIncrementalTruncateSparseHolePunchAndNewSparse(t *testing.T) {
	const bs = ext4meta.BlockSize
	shrinkOrig := makePattern(8*bs, 1)
	growOrig := makePattern(2*bs, 2)
	holeOrig := makePattern(6*bs, 3)

	d := newExt4TestDisk(t, map[string][]byte{
		"shrink.bin": shrinkOrig,
		"grow.bin":   growOrig,
		"hole.bin":   holeOrig,
	})

	shrinkEntry := d.manifest.ByPath()["/shrink.bin"]
	inS := d.readInode(t, shrinkEntry.Ext4Ino)
	inS.Size = 3*bs + 123
	setInlineExtents(t, &inS, []ext4meta.ExtentLeaf{{
		LogicalBlock:  0,
		Length:        4,
		PhysicalBlock: shrinkEntry.Ext4Leaves[0].PhysicalBlock,
	}})
	d.writeInode(t, shrinkEntry.Ext4Ino, inS)

	growEntry := d.manifest.ByPath()["/grow.bin"]
	inG := d.readInode(t, growEntry.Ext4Ino)
	inG.Size = 10 * bs
	d.writeInode(t, growEntry.Ext4Ino, inG)

	holeEntry := d.manifest.ByPath()["/hole.bin"]
	holeBasePhys := holeEntry.Ext4Leaves[0].PhysicalBlock
	inH := d.readInode(t, holeEntry.Ext4Ino)
	setInlineExtents(t, &inH, []ext4meta.ExtentLeaf{
		{LogicalBlock: 0, Length: 2, PhysicalBlock: holeBasePhys},
		{LogicalBlock: 3, Length: 1, PhysicalBlock: holeBasePhys + 3, Unwritten: true},
		{LogicalBlock: 4, Length: 2, PhysicalBlock: holeBasePhys + 4},
	})
	d.writeInode(t, holeEntry.Ext4Ino, inH)

	const newExt4Ino uint32 = 20
	newBlk2 := d.allocLBAs(1)
	newBlk5 := d.allocLBAs(1)
	newBlk6 := d.allocLBAs(1)
	p2 := makePattern(bs, 21)
	p5 := makePattern(bs, 22)
	if _, err := d.dev.WriteAt(p2, int64(newBlk2)*bs); err != nil {
		t.Fatalf("WriteAt newsparse blk2: %v", err)
	}
	if _, err := d.dev.WriteAt(p5, int64(newBlk5)*bs); err != nil {
		t.Fatalf("WriteAt newsparse blk5: %v", err)
	}
	if _, err := d.dev.WriteAt(bytes.Repeat([]byte{0xFF}, bs), int64(newBlk6)*bs); err != nil {
		t.Fatalf("WriteAt newsparse blk6: %v", err)
	}
	now := time.Unix(1700001234, 0).UTC()
	newIno := ext4meta.RawInode{
		Mode:       ext4meta.ModeRegular | 0o644,
		Size:       8 * bs,
		LinksCount: 1,
		Atime:      now,
		Mtime:      now,
		Ctime:      now,
	}
	setInlineExtents(t, &newIno, []ext4meta.ExtentLeaf{
		{LogicalBlock: 2, Length: 1, PhysicalBlock: newBlk2},
		{LogicalBlock: 5, Length: 1, PhysicalBlock: newBlk5},
		{LogicalBlock: 6, Length: 1, PhysicalBlock: newBlk6, Unwritten: true},
	})
	d.writeInode(t, newExt4Ino, newIno)

	rootIno := d.readInode(t, ext4meta.RootIno)
	rootLeaf, err := ext4meta.DecodeExtentLeaf(rootIno.Block[12:24])
	if err != nil {
		t.Fatalf("DecodeExtentLeaf root: %v", err)
	}
	dirBlk := make([]byte, bs)
	appendDirEntry := func(buf []byte, off int, ino uint32, ft uint8, name string, last bool) int {
		recLen := ((8 + len(name) + 3) / 4) * 4
		if last {
			recLen = len(buf) - off
		}
		binary.LittleEndian.PutUint32(buf[off:off+4], ino)
		binary.LittleEndian.PutUint16(buf[off+4:off+6], uint16(recLen))
		buf[off+6] = uint8(len(name))
		buf[off+7] = ft
		copy(buf[off+8:off+8+len(name)], name)
		return off + recLen
	}
	off := 0
	off = appendDirEntry(dirBlk, off, ext4meta.RootIno, ext4meta.FTDir, ".", false)
	off = appendDirEntry(dirBlk, off, ext4meta.RootIno, ext4meta.FTDir, "..", false)
	off = appendDirEntry(dirBlk, off, growEntry.Ext4Ino, ext4meta.FTRegFile, "grow.bin", false)
	off = appendDirEntry(dirBlk, off, holeEntry.Ext4Ino, ext4meta.FTRegFile, "hole.bin", false)
	off = appendDirEntry(dirBlk, off, shrinkEntry.Ext4Ino, ext4meta.FTRegFile, "shrink.bin", false)
	_ = appendDirEntry(dirBlk, off, newExt4Ino, ext4meta.FTRegFile, "newsparse.bin", true)
	if _, err := d.dev.WriteAt(dirBlk, int64(rootLeaf.PhysicalBlock)*bs); err != nil {
		t.Fatalf("WriteAt root dirBlk: %v", err)
	}

	d.commit(t)

	opsByIno := make(map[layer.Ino][]recordedWriteOp)
	for _, op := range d.upper.recordedOps {
		opsByIno[op.Ino] = append(opsByIno[op.Ino], op)
	}

	t.Run("shrink", func(t *testing.T) {
		assertRecordedOps(t, "shrink.bin", opsByIno[shrinkEntry.LayerIno], []recordedWriteOp{{
			Ino:      shrinkEntry.LayerIno,
			Offset:   3*bs + 123,
			Truncate: true,
		}})
		assertBytesEqual(t, "shrink.bin", d.upper.files[shrinkEntry.LayerIno], shrinkOrig[:3*bs+123])
	})

	t.Run("grow", func(t *testing.T) {
		assertRecordedOps(t, "grow.bin", opsByIno[growEntry.LayerIno], []recordedWriteOp{{
			Ino:      growEntry.LayerIno,
			Offset:   10 * bs,
			Truncate: true,
		}})
		wantGrow := make([]byte, 10*bs)
		copy(wantGrow, growOrig)
		assertBytesEqual(t, "grow.bin", d.upper.files[growEntry.LayerIno], wantGrow)
	})

	t.Run("hole-punch", func(t *testing.T) {
		assertRecordedOps(t, "hole.bin", opsByIno[holeEntry.LayerIno], []recordedWriteOp{{
			Ino:       holeEntry.LayerIno,
			Offset:    2 * bs,
			Size:      2 * bs,
			PunchHole: true,
		}})
		wantHole := slices.Clone(holeOrig)
		clear(wantHole[2*bs : 4*bs])
		assertBytesEqual(t, "hole.bin", d.upper.files[holeEntry.LayerIno], wantHole)
	})

	t.Run("new-sparse", func(t *testing.T) {
		newEntry := d.manifest.ByPath()["/newsparse.bin"]
		if newEntry == nil {
			t.Fatalf("missing /newsparse.bin in next manifest")
		}
		assertRecordedOps(t, "newsparse.bin", opsByIno[newEntry.LayerIno], []recordedWriteOp{
			{Ino: newEntry.LayerIno, Offset: 2 * bs, Size: bs, BytesRead: bs},
			{Ino: newEntry.LayerIno, Offset: 5 * bs, Size: bs, BytesRead: bs},
			{Ino: newEntry.LayerIno, Offset: 8 * bs, Truncate: true},
		})
		wantNew := make([]byte, 8*bs)
		copy(wantNew[2*bs:3*bs], p2)
		copy(wantNew[5*bs:6*bs], p5)
		assertBytesEqual(t, "newsparse.bin", d.upper.files[newEntry.LayerIno], wantNew)
	})
}

func TestReplayIncrementalConsecutiveHotCommitsAndRemappedBlock(t *testing.T) {
	const bs = ext4meta.BlockSize
	c0Data := makePattern(4*bs, 1)
	d := newExt4TestDisk(t, map[string][]byte{"chain.bin": c0Data})
	entry := d.manifest.ByPath()["/chain.bin"]
	c0Phys := entry.Ext4Leaves[0].PhysicalBlock

	c1AppendLBA := d.allocLBAs(4)
	c1Append := makePattern(4*bs, 2)
	if _, err := d.dev.WriteAt(c1Append, int64(c1AppendLBA)*bs); err != nil {
		t.Fatalf("WriteAt C1 append: %v", err)
	}
	in := d.readInode(t, entry.Ext4Ino)
	in.Size = 8 * bs
	setInlineExtents(t, &in, []ext4meta.ExtentLeaf{
		{LogicalBlock: 0, Length: 4, PhysicalBlock: c0Phys},
		{LogicalBlock: 4, Length: 4, PhysicalBlock: c1AppendLBA},
	})
	d.writeInode(t, entry.Ext4Ino, in)

	d.commit(t)
	assertRecordedOps(t, "C1 append", d.upper.recordedOps, []recordedWriteOp{{
		Ino:       entry.LayerIno,
		Offset:    4 * bs,
		Size:      4 * bs,
		BytesRead: 4 * bs,
	}})

	c2Patch := bytes.Repeat([]byte{0x7E}, bs)
	if _, err := d.dev.WriteAt(c2Patch, int64(c0Phys+1)*bs); err != nil {
		t.Fatalf("WriteAt C2 patch: %v", err)
	}
	d.commit(t)
	assertRecordedOps(t, "C2 overwrite", d.upper.recordedOps, []recordedWriteOp{{
		Ino:       entry.LayerIno,
		Offset:    bs,
		Size:      bs,
		BytesRead: bs,
	}})
	wantC2 := append(slices.Clone(c0Data), c1Append...)
	copy(wantC2[bs:2*bs], c2Patch)
	assertBytesEqual(t, "C2 content", d.upper.files[entry.LayerIno], wantC2)

	in = d.readInode(t, entry.Ext4Ino)
	setInlineExtents(t, &in, []ext4meta.ExtentLeaf{
		{LogicalBlock: 0, Length: 2, PhysicalBlock: c0Phys},
		{LogicalBlock: 2, Length: 1, PhysicalBlock: c1AppendLBA},
		{LogicalBlock: 3, Length: 1, PhysicalBlock: c0Phys + 3},
		{LogicalBlock: 4, Length: 4, PhysicalBlock: c1AppendLBA},
	})
	d.writeInode(t, entry.Ext4Ino, in)

	d.commit(t)
	assertRecordedOps(t, "C3 remap", d.upper.recordedOps, []recordedWriteOp{{
		Ino:       entry.LayerIno,
		Offset:    2 * bs,
		Size:      bs,
		BytesRead: bs,
	}})
	wantC3 := slices.Clone(wantC2)
	copy(wantC3[2*bs:3*bs], c1Append[0:bs])
	assertBytesEqual(t, "C3 content", d.upper.files[entry.LayerIno], wantC3)
}

func TestReplayIncrementalBoundaryCases(t *testing.T) {
	const bs = ext4meta.BlockSize
	orig := makePattern(2*bs+500, 7)
	d := newExt4TestDisk(t, map[string][]byte{"edge.bin": orig})
	entry := d.manifest.ByPath()["/edge.bin"]
	basePhys := entry.Ext4Leaves[0].PhysicalBlock

	t.Run("tail-shrink", func(t *testing.T) {
		in := d.readInode(t, entry.Ext4Ino)
		in.Size = 2*bs + 200
		d.writeInode(t, entry.Ext4Ino, in)
		d.commit(t)
		assertRecordedOps(t, "tail-shrink", d.upper.recordedOps, []recordedWriteOp{{
			Ino:      entry.LayerIno,
			Offset:   2*bs + 200,
			Truncate: true,
		}})
		assertBytesEqual(t, "tail-shrink", d.upper.files[entry.LayerIno], orig[:2*bs+200])
	})

	t.Run("tail-grow", func(t *testing.T) {
		in := d.readInode(t, entry.Ext4Ino)
		in.Size = 2*bs + 400
		d.writeInode(t, entry.Ext4Ino, in)
		d.commit(t)
		assertRecordedOps(t, "tail-grow", d.upper.recordedOps, []recordedWriteOp{{
			Ino:       entry.LayerIno,
			Offset:    2 * bs,
			Size:      400,
			BytesRead: 400,
		}})
		assertBytesEqual(t, "tail-grow", d.upper.files[entry.LayerIno], orig[:2*bs+400])
	})

	t.Run("full-overwrite-replace", func(t *testing.T) {
		fullNew := makePattern(2*bs, 13)
		if _, err := d.dev.WriteAt(fullNew, int64(basePhys)*bs); err != nil {
			t.Fatalf("WriteAt fullNew: %v", err)
		}
		in := d.readInode(t, entry.Ext4Ino)
		in.Size = 2 * bs
		setInlineExtents(t, &in, []ext4meta.ExtentLeaf{{LogicalBlock: 0, Length: 2, PhysicalBlock: basePhys}})
		d.writeInode(t, entry.Ext4Ino, in)
		d.commit(t)
		assertRecordedOps(t, "full-overwrite", d.upper.recordedOps, []recordedWriteOp{{
			Ino:       entry.LayerIno,
			Offset:    0,
			Size:      2 * bs,
			Replace:   true,
			BytesRead: 2 * bs,
		}})
		assertBytesEqual(t, "full-overwrite", d.upper.files[entry.LayerIno], fullNew)
	})

	t.Run("truncate-to-zero", func(t *testing.T) {
		in := d.readInode(t, entry.Ext4Ino)
		in.Size = 0
		setInlineExtents(t, &in, nil)
		d.writeInode(t, entry.Ext4Ino, in)
		d.commit(t)
		assertRecordedOps(t, "truncate-to-zero", d.upper.recordedOps, []recordedWriteOp{{
			Ino:     entry.LayerIno,
			Offset:  0,
			Size:    0,
			Replace: true,
		}})
		if got := len(d.upper.files[entry.LayerIno]); got != 0 {
			t.Errorf("len(file) after truncate-to-0 = %d, want 0", got)
		}
	})

	t.Run("unchanged-empty-file", func(t *testing.T) {
		in := d.readInode(t, entry.Ext4Ino)
		in.Mtime = in.Mtime.Add(time.Minute)
		d.writeInode(t, entry.Ext4Ino, in)
		d.commit(t)
		if d.upper.batchCalls != 0 || len(d.upper.recordedOps) != 0 {
			t.Errorf("WriteFilesBatch on unchanged empty file = (calls=%d ops=%+v), want 0", d.upper.batchCalls, d.upper.recordedOps)
		}
	})
}
