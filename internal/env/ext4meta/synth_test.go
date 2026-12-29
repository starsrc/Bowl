package ext4meta_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/objectstore"
)

func materializeImage(t *testing.T, bundle *ext4meta.Bundle, objData map[objectstore.ObjectKey][]byte) string {
	t.Helper()
	imgPath := filepath.Join(t.TempDir(), "test.ext4")
	f, err := os.Create(imgPath)
	if err != nil {
		t.Fatalf("create temp image: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = f.Close()
		}
	}()

	if err := f.Truncate(bundle.DiskSizeBytes); err != nil {
		t.Fatalf("truncate image to %d: %v", bundle.DiskSizeBytes, err)
	}
	for _, mb := range bundle.MetaBlocks {
		if _, err := f.WriteAt(mb.Data, int64(mb.LBA)*ext4meta.BlockSize); err != nil {
			t.Fatalf("write meta block %d: %v", mb.LBA, err)
		}
	}
	for _, dr := range bundle.DataRuns {
		src, ok := objData[dr.Extent.Key]
		if !ok {
			t.Fatalf("missing test object %s", dr.Extent.Key)
		}
		chunk := src[dr.Extent.ObjectOffset : dr.Extent.ObjectOffset+dr.Extent.Length]
		off := int64(dr.StartLBA)*ext4meta.BlockSize + int64(dr.BlockOffset)
		if _, err := f.WriteAt(chunk, off); err != nil {
			t.Fatalf("write data run LBA %d: %v", dr.StartLBA, err)
		}
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("sync image: %v", err)
	}
	closed = true
	if err := f.Close(); err != nil {
		t.Fatalf("close image: %v", err)
	}
	return imgPath
}

func runFsck(t *testing.T, imgPath string) {
	t.Helper()
	fsckBin, err := exec.LookPath("fsck.ext4")
	if err != nil {
		fsckBin, err = exec.LookPath("e2fsck")
	}
	if err != nil {
		t.Skip("fsck.ext4/e2fsck not installed")
	}
	out, err := exec.CommandContext(t.Context(), fsckBin, "-fn", imgPath).CombinedOutput()
	if err != nil {
		t.Fatalf("%s -fn failed (%v):\n%s", fsckBin, err, string(out))
	}
}

func TestSynthesizeRichImageAndDeterminism(t *testing.T) {
	inodes, objData := buildRichInodes()

	bundle, err := ext4meta.Synthesize(inodes, 512<<20)
	if err != nil {
		t.Fatalf("Synthesize: %v", err)
	}
	if bundle.DiskSizeBytes != 512<<20 {
		t.Errorf("DiskSizeBytes = %d, want %d", bundle.DiskSizeBytes, 512<<20)
	}
	if bundle.BlockSize != ext4meta.BlockSize {
		t.Errorf("BlockSize = %d, want %d", bundle.BlockSize, ext4meta.BlockSize)
	}
	if len(bundle.MetaBlocks) == 0 || len(bundle.DataRuns) == 0 {
		t.Errorf("MetaBlocks=%d DataRuns=%d, want both non-empty", len(bundle.MetaBlocks), len(bundle.DataRuns))
	}

	bundle2, err := ext4meta.Synthesize(inodes, 512<<20)
	if err != nil {
		t.Fatalf("Synthesize(2): %v", err)
	}
	if !reflect.DeepEqual(bundle, bundle2) {
		t.Errorf("Synthesize is not deterministic across identical inputs")
	}

	var blk0 []byte
	for _, mb := range bundle.MetaBlocks {
		if mb.LBA == 0 {
			blk0 = mb.Data
			break
		}
	}
	if len(blk0) < ext4meta.SuperblockOffset+ext4meta.SuperblockSize {
		t.Fatalf("missing superblock LBA 0 (len=%d)", len(blk0))
	}
	sb, err := ext4meta.DecodeSuperblock(blk0[ext4meta.SuperblockOffset : ext4meta.SuperblockOffset+ext4meta.SuperblockSize])
	if err != nil {
		t.Fatalf("DecodeSuperblock: %v", err)
	}
	if sb.FeatureCompat&ext4meta.FeatureCompatDirIndex == 0 {
		t.Errorf("superblock FeatureCompat = 0x%x, want FeatureCompatDirIndex (0x%x) set", sb.FeatureCompat, ext4meta.FeatureCompatDirIndex)
	}

	imgPath := materializeImage(t, bundle, objData)

	t.Run("fsck", func(t *testing.T) {
		runFsck(t, imgPath)
	})

	t.Run("debugfs", func(t *testing.T) {
		debugfsBin, err := exec.LookPath("debugfs")
		if err != nil {
			t.Skip("debugfs not installed")
		}
		out, err := exec.CommandContext(t.Context(), debugfsBin, "-R", "ea_list /small.txt", imgPath).CombinedOutput()
		if err != nil || !strings.Contains(string(out), "user.tag") {
			t.Errorf("debugfs inline xattr check failed (err=%v): %s", err, string(out))
		}
		out, err = exec.CommandContext(t.Context(), debugfsBin, "-R", "ea_list /sparse_multi.bin", imgPath).CombinedOutput()
		if err != nil || !strings.Contains(string(out), "user.large") || !strings.Contains(string(out), "security.custom") {
			t.Errorf("debugfs external xattr check failed (err=%v): %s", err, string(out))
		}
		out, err = exec.CommandContext(t.Context(), debugfsBin, "-R", "cat /small.txt", imgPath).CombinedOutput()
		if err != nil {
			t.Errorf("debugfs cat /small.txt failed: %v", err)
		} else {
			wantSmall := objData[richSmallObjectKey]
			if !bytes.Contains(out, wantSmall[:64]) {
				t.Errorf("debugfs cat /small.txt output missing expected prefix %q", string(wantSmall[:64]))
			}
		}
		out, err = exec.CommandContext(t.Context(), debugfsBin, "-R", "cat /subblock.bin", imgPath).CombinedOutput()
		if err != nil {
			t.Errorf("debugfs cat /subblock.bin failed: %v", err)
		} else if !bytes.Contains(out, []byte("partA")) || !bytes.Contains(out, []byte("partB")) {
			t.Errorf("debugfs cat /subblock.bin = %q, want substrings partA and partB", string(out))
		}
	})
}

func TestSynthesizeAutoExpand(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	const fileCount = 9000
	entries := make([]ext4meta.DirEntry, 0, fileCount)
	inodes := make([]ext4meta.InputInode, 0, fileCount+1)
	for i := range fileCount {
		ino := ext4meta.Ino(i + 2)
		entries = append(entries, ext4meta.DirEntry{
			Name: fmt.Sprintf("f_%05d", i),
			Ino:  ino,
			Kind: ext4meta.KindRegular,
		})
	}
	inodes = append(inodes, ext4meta.InputInode{
		Ino: ext4meta.InputRootIno, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindDir,
		Mode: 0o755, Nlink: 2, Atime: now, Mtime: now, Ctime: now,
		Entries: entries,
	})
	for i := range fileCount {
		ino := ext4meta.Ino(i + 2)
		inodes = append(inodes, ext4meta.InputInode{
			Ino: ino, ParentIno: ext4meta.InputRootIno, Kind: ext4meta.KindRegular,
			Mode: 0o644, Nlink: 1, Atime: now, Mtime: now, Ctime: now,
			Extents: []ext4meta.FileExtent{},
		})
	}

	bundle, err := ext4meta.Synthesize(inodes, 0)
	if err != nil {
		t.Fatalf("Synthesize with auto size failed: %v", err)
	}
	const minExpanded = int64(256 << 20)
	if bundle.DiskSizeBytes < minExpanded {
		t.Errorf("DiskSizeBytes = %d, want >= %d", bundle.DiskSizeBytes, minExpanded)
	}
	alignment := int64(ext4meta.BlocksPerGroup) * ext4meta.BlockSize
	if bundle.DiskSizeBytes%alignment != 0 {
		t.Errorf("DiskSizeBytes = %d, want multiple of %d", bundle.DiskSizeBytes, alignment)
	}

	imgPath := materializeImage(t, bundle, nil)
	t.Run("fsck", func(t *testing.T) {
		runFsck(t, imgPath)
	})
}
