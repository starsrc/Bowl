package ext4blk

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"slices"
	"testing"

	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type trackingReaderAt struct {
	data  []byte
	reads []int64
}

func (t *trackingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	t.reads = append(t.reads, off)
	if off < 0 || off >= int64(len(t.data)) {
		return 0, io.EOF
	}
	n := copy(p, t.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func TestOpenFileRange(t *testing.T) {
	const bs = 4096
	disk := make([]byte, 32*bs)

	fillBlock := func(physLBA int, tag byte) {
		base := physLBA * bs
		for i := range bs {
			disk[base+i] = byte((int(tag)*31 + i) & 0xFF)
		}
	}
	fillBlock(2, 1)
	fillBlock(3, 2)
	fillBlock(10, 0xEE)
	fillBlock(20, 4)
	fillBlock(21, 5)

	ino := &ParsedInode{
		Size: 5*bs + 500,
		Leaves: []ext4meta.ExtentLeaf{
			{LogicalBlock: 0, Length: 2, PhysicalBlock: 2},
			{LogicalBlock: 3, Length: 1, PhysicalBlock: 10, Unwritten: true},
			{LogicalBlock: 4, Length: 2, PhysicalBlock: 20},
		},
	}

	fullExpected := make([]byte, ino.Size)
	copy(fullExpected[0:bs], disk[2*bs:3*bs])
	copy(fullExpected[bs:2*bs], disk[3*bs:4*bs])

	copy(fullExpected[4*bs:5*bs], disk[20*bs:21*bs])
	copy(fullExpected[5*bs:5*bs+500], disk[21*bs:21*bs+500])

	t.Run("full-open-file", func(t *testing.T) {
		tr := &trackingReaderAt{data: disk}
		fs := &ParsedFS{reader: tr, blockSize: bs}
		got, err := io.ReadAll(fs.OpenFile(ino))
		if err != nil {
			t.Fatalf("ReadAll(OpenFile): %v", err)
		}
		if !bytes.Equal(got, fullExpected) {
			t.Fatalf("OpenFile content mismatch")
		}
	})

	t.Run("middle-range-across-extents-holes-and-unwritten-no-prefix-read", func(t *testing.T) {
		tr := &trackingReaderAt{data: disk}
		fs := &ParsedFS{reader: tr, blockSize: bs}

		off := int64(bs + 1234)
		size := int64(3*bs + 100)
		got, err := io.ReadAll(fs.OpenFileRange(ino, off, size))
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		want := fullExpected[off : off+size]
		if !bytes.Equal(got, want) {
			t.Fatalf("middle range mismatch: got %d bytes, want %d", len(got), len(want))
		}

		for _, rOff := range tr.reads {
			physBlk := rOff / bs
			if physBlk == 2 || physBlk == 10 {
				t.Fatalf("unexpected read at phys block %d (offset %d)", physBlk, rOff)
			}
		}
		if len(tr.reads) == 0 {
			t.Fatalf("expected underlying reads for extents")
		}
	})

	t.Run("tail-only-skips-earlier-extents", func(t *testing.T) {
		tr := &trackingReaderAt{data: disk}
		fs := &ParsedFS{reader: tr, blockSize: bs}

		off := int64(5*bs + 100)
		got, err := io.ReadAll(fs.OpenFileRange(ino, off, 200))
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if !bytes.Equal(got, fullExpected[off:off+200]) {
			t.Fatalf("tail range mismatch")
		}
		for _, rOff := range tr.reads {
			if rOff/bs != 21 {
				t.Fatalf("expected reads only from phys block 21, got offset %d (blk %d)", rOff, rOff/bs)
			}
		}
	})

	t.Run("hole-and-unwritten-only", func(t *testing.T) {
		tr := &trackingReaderAt{data: disk}
		fs := &ParsedFS{reader: tr, blockSize: bs}

		off := int64(2*bs + 10)
		size := int64(2*bs - 20)
		got, err := io.ReadAll(fs.OpenFileRange(ino, off, size))
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if !bytes.Equal(got, make([]byte, size)) {
			t.Fatalf("expected all-zero hole/unwritten range")
		}
		if len(tr.reads) != 0 {
			t.Fatalf("expected zero disk reads for hole/unwritten range, got %v", tr.reads)
		}
	})

	t.Run("clamp-and-eof", func(t *testing.T) {
		tr := &trackingReaderAt{data: disk}
		fs := &ParsedFS{reader: tr, blockSize: bs}

		off := int64(5*bs + 250)
		got, err := io.ReadAll(fs.OpenFileRange(ino, off, math.MaxInt64))
		if err != nil {
			t.Fatalf("ReadAll past EOF: %v", err)
		}
		if !bytes.Equal(got, fullExpected[off:]) {
			t.Fatalf("past-EOF clamped content mismatch")
		}

		got, err = io.ReadAll(fs.OpenFileRange(ino, -50, 128))
		if err != nil {
			t.Fatalf("ReadAll negative off: %v", err)
		}
		if !bytes.Equal(got, fullExpected[:128]) {
			t.Fatalf("negative off clamp mismatch")
		}

		got, err = io.ReadAll(fs.OpenFileRange(ino, ino.Size, 100))
		if err != nil || len(got) != 0 {
			t.Fatalf("expected empty EOF at off==Size, got len=%d err=%v", len(got), err)
		}
		got, err = io.ReadAll(fs.OpenFileRange(ino, ino.Size+500, 100))
		if err != nil || len(got) != 0 {
			t.Fatalf("expected empty EOF at off>Size, got len=%d err=%v", len(got), err)
		}

		got, err = io.ReadAll(fs.OpenFileRange(ino, 10, 0))
		if err != nil || len(got) != 0 {
			t.Fatalf("expected empty EOF for size==0, got len=%d err=%v", len(got), err)
		}
		got, err = io.ReadAll(fs.OpenFileRange(ino, 10, -5))
		if err != nil || len(got) != 0 {
			t.Fatalf("expected empty EOF for size<0, got len=%d err=%v", len(got), err)
		}

		got, err = io.ReadAll(fs.OpenFileRange(nil, 0, 10))
		if err != nil || len(got) != 0 {
			t.Fatalf("expected empty EOF for nil inode, got len=%d err=%v", len(got), err)
		}
	})
}

func TestFrozenSnapshotDirty(t *testing.T) {
	ic, img := makeInternalBaseImage(t)
	defer ic.Close()
	defer img.Release()

	dev, err := NewCoWDevice(img, t.TempDir(), "snap-dirty", false)
	if err != nil {
		t.Fatalf("NewCoWDevice: %v", err)
	}
	defer dev.Close()

	const bs = 4096
	writeBlk := func(lba uint64, val byte) {
		t.Helper()
		if _, err := dev.WriteAt(bytes.Repeat([]byte{val}, bs), int64(lba*bs)); err != nil {
			t.Fatalf("WriteAt lba %d: %v", lba, err)
		}
	}

	writeBlk(10, 0x01)
	writeBlk(11, 0x02)
	writeBlk(20, 0x03)
	writeBlk(1000, 0x04)
	snap1, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 1: %v", err)
	}

	writeBlk(11, 0x12)
	writeBlk(12, 0x13)
	writeBlk(14, 0x14)
	if err := dev.Discard(15*bs, bs); err != nil {
		t.Fatalf("Discard lba 15: %v", err)
	}
	writeBlk(2500, 0x15)
	snap2, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 2: %v", err)
	}

	writeBlk(13, 0x99)

	if !snap1.IsBlockDirty(10) || !snap1.IsBlockDirty(20) || snap1.IsBlockDirty(12) || snap1.IsBlockDirty(13) {
		t.Fatalf("snap1 IsBlockDirty mismatch")
	}
	if !snap1.IsRangeDirty(15, 10) || snap1.IsRangeDirty(12, 8) {
		t.Fatalf("snap1 IsRangeDirty mismatch")
	}
	got1 := snap1.AppendDirtyRuns(nil, 0, 50)
	want1 := []LBARun{
		{StartLBA: 10, Count: 2},
		{StartLBA: 20, Count: 1},
	}
	if !slices.Equal(got1, want1) {
		t.Fatalf("snap1 AppendDirtyRuns(0, 50) = %+v, want %+v", got1, want1)
	}

	for _, dirtyLBA := range []uint64{10, 11, 12, 14, 15, 20, 1000, 2500} {
		if !snap2.IsBlockDirty(dirtyLBA) {
			t.Fatalf("snap2 expected IsBlockDirty(%d)=true", dirtyLBA)
		}
	}
	if snap2.IsBlockDirty(13) || snap2.IsBlockDirty(999) {
		t.Fatalf("snap2 reported clean/active LBA as dirty")
	}
	if !snap2.IsRangeDirty(10, 1) || !snap2.IsRangeDirty(18, 5) || snap2.IsRangeDirty(13, 1) || snap2.IsRangeDirty(500, 400) {
		t.Fatalf("snap2 IsRangeDirty mismatch")
	}

	gotScan := snap2.AppendDirtyRuns(nil, 10, 8)
	wantScan := []LBARun{
		{StartLBA: 10, Count: 3},
		{StartLBA: 14, Count: 2},
	}
	if !slices.Equal(gotScan, wantScan) {
		t.Fatalf("snap2 AppendDirtyRuns scan path = %+v, want %+v", gotScan, wantScan)
	}

	prefix := []LBARun{{StartLBA: 1, Count: 1}}
	gotLarge := snap2.AppendDirtyRuns(prefix, 0, 100000)
	wantLarge := []LBARun{
		{StartLBA: 1, Count: 1},
		{StartLBA: 10, Count: 3},
		{StartLBA: 14, Count: 2},
		{StartLBA: 20, Count: 1},
		{StartLBA: 1000, Count: 1},
		{StartLBA: 2500, Count: 1},
	}
	if !slices.Equal(gotLarge, wantLarge) {
		t.Fatalf("snap2 AppendDirtyRuns large range = %+v, want %+v", gotLarge, wantLarge)
	}

	if err := dev.CommitSnapshot(snap2); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
	if snap1.IsBlockDirty(10) || snap2.IsBlockDirty(10) {
		t.Fatalf("expected committed snapshots to report IsBlockDirty=false")
	}
	if snap2.IsRangeDirty(0, 3000) {
		t.Fatalf("expected committed snapshot to report IsRangeDirty=false")
	}
	if runs := snap2.AppendDirtyRuns(nil, 0, 3000); len(runs) != 0 {
		t.Fatalf("expected committed snapshot AppendDirtyRuns empty, got %+v", runs)
	}
}

func TestCommitSnapshotAdoptAndBatchMerge(t *testing.T) {
	ic, img := makeInternalBaseImage(t)
	defer ic.Close()
	defer img.Release()

	const bs = 4096
	workDir := t.TempDir()

	dev, err := NewCoWDevice(img, workDir, "adopt-merge", false)
	if err != nil {
		t.Fatalf("NewCoWDevice: %v", err)
	}
	defer dev.Close()

	makeBlock := func(tag byte, idx uint64) []byte {
		b := bytes.Repeat([]byte{tag}, bs)
		binary.LittleEndian.PutUint64(b[0:8], idx)
		return b
	}
	assertBlock := func(d *CoWDevice, lba uint64, want []byte) {
		t.Helper()
		got := make([]byte, bs)
		if _, err := d.ReadAt(got, int64(lba*bs)); err != nil {
			t.Fatalf("ReadAt lba %d: %v", lba, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("lba %d content mismatch: got[0..8]=%x want[0..8]=%x", lba, got[:8], want[:8])
		}
	}

	const baseLBA uint64 = 6000
	for i := uint64(0); i < 300; i++ {
		if _, err := dev.WriteAt(makeBlock(0x11, i), int64((baseLBA+i)*bs)); err != nil {
			t.Fatalf("WriteAt round1 %d: %v", i, err)
		}
	}
	snap1, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 1: %v", err)
	}
	origTarget := snap1.target
	if err := dev.CommitSnapshot(snap1); err != nil {
		t.Fatalf("CommitSnapshot 1: %v", err)
	}
	if dev.committed != origTarget {
		t.Fatalf("expected first commit to adopt frozen deltaStore directly")
	}

	for i := uint64(50); i < 120; i++ {
		if _, err := dev.WriteAt(makeBlock(0x22, i), int64((baseLBA+i)*bs)); err != nil {
			t.Fatalf("WriteAt round2 overwrite %d: %v", i, err)
		}
	}
	for i := uint64(300); i < 620; i++ {
		if _, err := dev.WriteAt(makeBlock(0x23, i), int64((baseLBA+i)*bs)); err != nil {
			t.Fatalf("WriteAt round2 new %d: %v", i, err)
		}
	}
	if err := dev.Discard(int64((baseLBA+10)*bs), 5*bs); err != nil {
		t.Fatalf("Discard round2: %v", err)
	}
	if _, err := dev.Snapshot(); err != nil {
		t.Fatalf("Snapshot 2: %v", err)
	}

	for i := uint64(100); i < 150; i++ {
		if _, err := dev.WriteAt(makeBlock(0x33, i), int64((baseLBA+i)*bs)); err != nil {
			t.Fatalf("WriteAt round3 %d: %v", i, err)
		}
	}
	if _, err := dev.WriteAt(makeBlock(0x34, 12), int64((baseLBA+12)*bs)); err != nil {
		t.Fatalf("WriteAt round3 re-write discarded: %v", err)
	}
	snap3, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 3: %v", err)
	}
	if err := dev.CommitSnapshot(snap3); err != nil {
		t.Fatalf("CommitSnapshot 3 (stacked): %v", err)
	}

	verifyAll := func(d *CoWDevice) {
		t.Helper()
		zeros := make([]byte, bs)
		for i := uint64(0); i < 620; i++ {
			switch {
			case i == 12:
				assertBlock(d, baseLBA+i, makeBlock(0x34, 12))
			case i >= 10 && i < 15:
				assertBlock(d, baseLBA+i, zeros)
			case i >= 100 && i < 150:
				assertBlock(d, baseLBA+i, makeBlock(0x33, i))
			case i >= 50 && i < 100:
				assertBlock(d, baseLBA+i, makeBlock(0x22, i))
			case i < 300:
				assertBlock(d, baseLBA+i, makeBlock(0x11, i))
			default:
				assertBlock(d, baseLBA+i, makeBlock(0x23, i))
			}
		}
	}
	verifyAll(dev)
}
