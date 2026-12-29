package ext4meta_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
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

func TestSynthesizeRichImage(t *testing.T) {
	inodes, objData := buildRichInodes()

	bundle, err := ext4meta.SynthesizeBundle(inodes, 512<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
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

	byPath := bundle.BaseManifest.ByPath()
	smallEntry := byPath["/small.txt"]
	hardlinkEntry := byPath["/hardlink.txt"]
	if smallEntry == nil || hardlinkEntry != smallEntry {
		t.Errorf("/small.txt (%p) and /hardlink.txt (%p) do not share non-nil manifest entry", smallEntry, hardlinkEntry)
	}
	rootEntry := bundle.BaseManifest.ByExt4Ino()[ext4meta.RootIno]
	if rootEntry == nil || rootEntry.TreeIno != fstree.RootIno {
		t.Errorf("ByExt4Ino()[RootIno] = %+v, want TreeIno %d", rootEntry, fstree.RootIno)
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

func TestSynthesizeAutoExpandTightQuota(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	const fileCount = 9000
	entries := make([]fstree.DirEntry, 0, fileCount)
	inodes := make([]fstree.ExportedInode, 0, fileCount+1)
	for i := range fileCount {
		ino := fstree.Ino(i + 2)
		entries = append(entries, fstree.DirEntry{
			Name: fmt.Sprintf("f_%05d", i),
			Ino:  ino,
			Kind: fstree.KindRegular,
		})
	}
	inodes = append(inodes, fstree.ExportedInode{
		Attr: fstree.Attr{
			Ino: fstree.RootIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2,
			Atime: now, Mtime: now, Ctime: now,
		},
		ParentIno: fstree.RootIno,
		Entries:   entries,
	})
	for i := range fileCount {
		ino := fstree.Ino(i + 2)
		inodes = append(inodes, fstree.ExportedInode{
			Attr: fstree.Attr{
				Ino: ino, Kind: fstree.KindRegular, Mode: 0o644, Nlink: 1,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: fstree.RootIno,
			Extents:   []fstree.FileExtent{},
		})
	}

	bundle, err := ext4meta.SynthesizeBundle(inodes, 16<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle with tight quota failed: %v", err)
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

func TestSynthesizeManifestExt4Leaves(t *testing.T) {
	inodes, _ := buildRichInodes()
	bundle, err := ext4meta.SynthesizeBundle(inodes, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}

	byPath := bundle.BaseManifest.ByPath()

	if small := byPath["/small.txt"]; small == nil || len(small.Ext4Leaves) == 0 {
		t.Errorf("/small.txt entry = %+v, want non-empty Ext4Leaves", small)
	} else {
		var smallBlocks uint32
		for _, lf := range small.Ext4Leaves {
			if lf.PhysicalBlock == 0 || lf.Length == 0 || lf.Unwritten {
				t.Errorf("/small.txt leaf = %+v, want initialized non-empty leaf with phys>0", lf)
			}
			smallBlocks += uint32(lf.Length)
		}
		if smallBlocks != 4 || small.Ext4Leaves[0].LogicalBlock != 0 {
			t.Errorf("/small.txt Ext4Leaves = %+v (blocks=%d), want 4 blocks starting at logical 0", small.Ext4Leaves, smallBlocks)
		}
	}

	if bundle.BaseManifest.FormatVersion != ext4meta.ManifestFormatV2 {
		t.Errorf("BaseManifest.FormatVersion = %d, want %d", bundle.BaseManifest.FormatVersion, ext4meta.ManifestFormatV2)
	}

	if sparse := byPath["/sparse_multi.bin"]; sparse == nil || len(sparse.Ext4Leaves) != 10 {
		t.Errorf("/sparse_multi.bin entry = %+v, want 10 Ext4Leaves", sparse)
	} else {
		for i, lf := range sparse.Ext4Leaves {
			if lf.LogicalBlock != uint32(i*2) || lf.Length != 1 || lf.PhysicalBlock == 0 || lf.Unwritten {
				t.Errorf("/sparse_multi.bin leaf[%d] = %+v, want logical=%d len=1 phys>0 unwritten=false", i, lf, i*2)
			}
		}
		if len(sparse.MetaLBAs) != 2 {
			t.Errorf("/sparse_multi.bin MetaLBAs = %+v, want 2 (external xattr + depth=1 extent leaf block)", sparse.MetaLBAs)
		}
	}

	if subblock := byPath["/subblock.bin"]; subblock == nil || len(subblock.Ext4Leaves) != 1 {
		t.Errorf("/subblock.bin entry = %+v, want 1 Ext4Leaf", subblock)
	} else if lf := subblock.Ext4Leaves[0]; lf.LogicalBlock != 0 || lf.Length != 1 || lf.PhysicalBlock == 0 {
		t.Errorf("/subblock.bin leaf[0] = %+v, want logical=0 len=1 phys>0", lf)
	}

	for _, p := range []string{"/", "/bigdir", "/slow.lnk"} {
		e := byPath[p]
		if e == nil {
			t.Errorf("missing manifest entry for %s", p)
			continue
		}
		if len(e.Ext4Leaves) == 0 {
			t.Errorf("%s Ext4Leaves = empty, want non-empty", p)
		}
		for _, lf := range e.Ext4Leaves {
			if lf.PhysicalBlock == 0 || lf.Length == 0 || lf.Unwritten {
				t.Errorf("%s leaf = %+v, want initialized non-empty leaf with phys>0", p, lf)
			}
		}
	}

	for _, p := range []string{"/empty.txt", "/fast.lnk", "/null.chr", "/disk.blk", "/pipe.fifo", "/ipc.sock"} {
		e := byPath[p]
		if e == nil {
			t.Errorf("missing manifest entry for %s", p)
			continue
		}
		if len(e.Ext4Leaves) != 0 {
			t.Errorf("%s Ext4Leaves = %+v, want empty", p, e.Ext4Leaves)
		}
		if len(e.MetaLBAs) != 0 {
			t.Errorf("%s MetaLBAs = %+v, want empty", p, e.MetaLBAs)
		}
	}
}
