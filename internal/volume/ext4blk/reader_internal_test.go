package ext4blk

import (
	"bytes"
	"io"
	"math"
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
			t.Fatalf("io.ReadAll(OpenFile): %v", err)
		}
		if !bytes.Equal(got, fullExpected) {
			t.Errorf("OpenFile content mismatch: len(got) = %d, want %d", len(got), len(fullExpected))
		}
	})

	t.Run("middle-range-skips-prefix-and-unwritten", func(t *testing.T) {
		tr := &trackingReaderAt{data: disk}
		fs := &ParsedFS{reader: tr, blockSize: bs}

		off := int64(bs + 1234)
		size := int64(3*bs + 100)
		got, err := io.ReadAll(fs.OpenFileRange(ino, off, size))
		if err != nil {
			t.Fatalf("io.ReadAll: %v", err)
		}
		want := fullExpected[off : off+size]
		if !bytes.Equal(got, want) {
			t.Errorf("OpenFileRange(%d, %d) mismatch: len(got) = %d, want %d", off, size, len(got), len(want))
		}
		for _, rOff := range tr.reads {
			physBlk := rOff / bs
			if physBlk == 2 || physBlk == 10 {
				t.Errorf("unexpected read at phys block %d (offset %d)", physBlk, rOff)
			}
		}
		if len(tr.reads) == 0 {
			t.Errorf("len(tr.reads) = 0, want > 0")
		}
	})

	t.Run("tail-only-skips-earlier-extents", func(t *testing.T) {
		tr := &trackingReaderAt{data: disk}
		fs := &ParsedFS{reader: tr, blockSize: bs}

		off := int64(5*bs + 100)
		got, err := io.ReadAll(fs.OpenFileRange(ino, off, 200))
		if err != nil {
			t.Fatalf("io.ReadAll: %v", err)
		}
		if !bytes.Equal(got, fullExpected[off:off+200]) {
			t.Errorf("tail range content mismatch")
		}
		for _, rOff := range tr.reads {
			if rOff/bs != 21 {
				t.Errorf("read phys block = %d (offset %d), want 21", rOff/bs, rOff)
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
			t.Fatalf("io.ReadAll: %v", err)
		}
		if !bytes.Equal(got, make([]byte, size)) {
			t.Errorf("hole/unwritten range not all zeros")
		}
		if len(tr.reads) != 0 {
			t.Errorf("tr.reads = %v, want empty", tr.reads)
		}
	})

	t.Run("clamp-and-eof", func(t *testing.T) {
		tr := &trackingReaderAt{data: disk}
		fs := &ParsedFS{reader: tr, blockSize: bs}

		off := int64(5*bs + 250)
		got, err := io.ReadAll(fs.OpenFileRange(ino, off, math.MaxInt64))
		if err != nil {
			t.Fatalf("io.ReadAll past EOF: %v", err)
		}
		if !bytes.Equal(got, fullExpected[off:]) {
			t.Errorf("past-EOF clamped content mismatch")
		}

		got, err = io.ReadAll(fs.OpenFileRange(ino, -50, 128))
		if err != nil {
			t.Fatalf("io.ReadAll negative off: %v", err)
		}
		if !bytes.Equal(got, fullExpected[:128]) {
			t.Errorf("negative off clamped content mismatch")
		}

		emptyCases := []struct {
			name string
			node *ParsedInode
			off  int64
			size int64
		}{
			{name: "off-eq-size", node: ino, off: ino.Size, size: 100},
			{name: "off-gt-size", node: ino, off: ino.Size + 500, size: 100},
			{name: "size-zero", node: ino, off: 10, size: 0},
			{name: "size-negative", node: ino, off: 10, size: -5},
			{name: "nil-inode", node: nil, off: 0, size: 10},
		}
		for _, tc := range emptyCases {
			got, err := io.ReadAll(fs.OpenFileRange(tc.node, tc.off, tc.size))
			if err != nil || len(got) != 0 {
				t.Errorf("%s: (len=%d, err=%v), want (0, nil)", tc.name, len(got), err)
			}
		}
	})
}
