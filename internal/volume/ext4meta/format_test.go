package ext4meta_test

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestParseDirBlockHTree(t *testing.T) {
	t.Run("dx_root", func(t *testing.T) {
		dxRoot := make([]byte, ext4meta.BlockSize)
		binary.LittleEndian.PutUint32(dxRoot[0:4], 12)
		binary.LittleEndian.PutUint16(dxRoot[4:6], 12)
		dxRoot[6] = 1
		dxRoot[7] = ext4meta.FTDir
		dxRoot[8] = '.'
		binary.LittleEndian.PutUint32(dxRoot[12:16], ext4meta.RootIno)
		binary.LittleEndian.PutUint16(dxRoot[16:18], ext4meta.BlockSize-12)
		dxRoot[18] = 2
		dxRoot[19] = ext4meta.FTDir
		copy(dxRoot[20:22], "..")
		for i := 24; i < 128; i++ {
			dxRoot[i] = byte(i)
		}

		got, err := ext4meta.ParseDirBlock(dxRoot)
		if err != nil {
			t.Fatalf("ParseDirBlock(dxRoot) error = %v", err)
		}
		if len(got) != 2 || got[0].Name != "." || got[1].Name != ".." {
			t.Errorf("ParseDirBlock(dxRoot) = %+v, want [., ..]", got)
		}
	})

	t.Run("dx_node", func(t *testing.T) {
		dxNode := make([]byte, ext4meta.BlockSize)
		binary.LittleEndian.PutUint32(dxNode[0:4], 0)
		binary.LittleEndian.PutUint16(dxNode[4:6], ext4meta.BlockSize)
		for i := 8; i < 256; i++ {
			dxNode[i] = byte(0xA5 ^ i)
		}

		got, err := ext4meta.ParseDirBlock(dxNode)
		if err != nil {
			t.Fatalf("ParseDirBlock(dxNode) error = %v", err)
		}
		if len(got) != 0 {
			t.Errorf("ParseDirBlock(dxNode) = %+v, want empty", got)
		}
	})
}

func TestDecodeGroupDesc64Bit(t *testing.T) {
	buf := make([]byte, ext4meta.GroupDesc64Size)
	binary.LittleEndian.PutUint32(buf[0x00:0x04], 10)
	binary.LittleEndian.PutUint32(buf[0x04:0x08], 11)
	binary.LittleEndian.PutUint32(buf[0x08:0x0C], 0x12345678)
	binary.LittleEndian.PutUint32(buf[0x20:0x24], 1)
	binary.LittleEndian.PutUint32(buf[0x24:0x28], 2)
	binary.LittleEndian.PutUint32(buf[0x28:0x2C], 0x00000003)

	gd32, err := ext4meta.DecodeGroupDesc(buf[:ext4meta.GroupDescSize])
	if err != nil {
		t.Fatalf("DecodeGroupDesc(32B) error = %v", err)
	}
	if got, want := gd32.InodeTable(), uint64(0x12345678); got != want {
		t.Errorf("32-bit InodeTable() = 0x%x, want 0x%x", got, want)
	}

	gd64, err := ext4meta.DecodeGroupDesc(buf)
	if err != nil {
		t.Fatalf("DecodeGroupDesc(64B) error = %v", err)
	}
	if got, want := gd64.InodeTable(), uint64(0x0000000312345678); got != want {
		t.Errorf("64-bit InodeTable() = 0x%x, want 0x%x", got, want)
	}
	if gd64.BlockBitmapHi != 1 || gd64.InodeBitmapHi != 2 {
		t.Errorf("64-bit hi bitmaps = (%d, %d), want (1, 2)", gd64.BlockBitmapHi, gd64.InodeBitmapHi)
	}
}

func TestEncodeExtentBounds(t *testing.T) {
	short := make([]byte, ext4meta.ExtentEntrySize-1)
	if err := ext4meta.EncodeExtentHeader(short, ext4meta.ExtentHeader{Magic: ext4meta.ExtentMagic}); !errors.Is(err, ext4meta.ErrInvalidFormat) {
		t.Errorf("EncodeExtentHeader(short) = %v, want ErrInvalidFormat", err)
	}
	if err := ext4meta.EncodeExtentLeaf(short, ext4meta.ExtentLeaf{Length: 1}); !errors.Is(err, ext4meta.ErrInvalidFormat) {
		t.Errorf("EncodeExtentLeaf(short) = %v, want ErrInvalidFormat", err)
	}

	buf := make([]byte, ext4meta.ExtentEntrySize)
	if err := ext4meta.EncodeExtentLeaf(buf, ext4meta.ExtentLeaf{Length: uint16(ext4meta.ExtentMaxInitLen) + 1}); !errors.Is(err, ext4meta.ErrInvalidFormat) {
		t.Errorf("EncodeExtentLeaf(overflow init len) = %v, want ErrInvalidFormat", err)
	}
	if err := ext4meta.EncodeExtentLeaf(buf, ext4meta.ExtentLeaf{Length: uint16(ext4meta.ExtentMaxInitLen), Unwritten: true}); !errors.Is(err, ext4meta.ErrInvalidFormat) {
		t.Errorf("EncodeExtentLeaf(overflow unwritten len) = %v, want ErrInvalidFormat", err)
	}
	if err := ext4meta.EncodeExtentLeaf(buf, ext4meta.ExtentLeaf{Length: 0, Unwritten: true}); !errors.Is(err, ext4meta.ErrInvalidFormat) {
		t.Errorf("EncodeExtentLeaf(zero unwritten len) = %v, want ErrInvalidFormat", err)
	}
}

func TestModeToLayerKind(t *testing.T) {
	cases := []struct {
		mode uint16
		want fstree.Kind
	}{
		{ext4meta.ModeDir | 0o755, fstree.KindDir},
		{ext4meta.ModeRegular | 0o644, fstree.KindRegular},
		{ext4meta.ModeSymlink | 0o777, fstree.KindSymlink},
		{ext4meta.ModeFIFO | 0o600, fstree.KindFIFO},
		{ext4meta.ModeChar | 0o666, fstree.KindChar},
		{ext4meta.ModeBlock | 0o660, fstree.KindBlock},
		{ext4meta.ModeSocket | 0o755, fstree.KindSocket},
		{0, 0},
	}
	for _, tc := range cases {
		if got := ext4meta.ModeToLayerKind(tc.mode); got != tc.want {
			t.Errorf("ModeToLayerKind(0x%04x) = %v, want %v", tc.mode, got, tc.want)
		}
	}
}
