package volume

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestBlockMountIncrementalSubFileCommitStorage(t *testing.T) {
	const (
		diskSize = int64(128 << 20)
		bs       = int64(ext4meta.BlockSize)
		initSize = 16 << 20
	)
	env := newBlockTestEnv(t, diskSize)
	ctx := t.Context()

	objectsDiskBytes := func(t *testing.T) int64 {
		t.Helper()
		var total int64
		err := filepath.WalkDir(env.objectsDir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return err
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".data") {
				return nil
			}
			fi, err := d.Info()
			if err != nil {
				return err
			}
			total += fi.Size()
			return nil
		})
		if err != nil {
			t.Fatalf("WalkDir(%s) error = %v", env.objectsDir, err)
		}
		return total
	}

	layerDataObjects := func(t *testing.T, layerID layer.LayerID) map[objectstore.ObjectKey]int64 {
		t.Helper()
		tree, err := env.layers.ExportTree(ctx, layerID)
		if err != nil {
			t.Fatalf("ExportTree(%s) error = %v", layerID, err)
		}
		objs := make(map[objectstore.ObjectKey]int64)
		for _, node := range tree {
			if node.Attr.Kind != layer.KindRegular {
				continue
			}
			for _, ext := range node.Extents {
				if _, seen := objs[ext.Key]; seen {
					continue
				}
				rel, err := objectstore.LocalObjectRelPath(ext.Key)
				if err != nil {
					t.Fatalf("LocalObjectRelPath(%s) error = %v", ext.Key, err)
				}
				fi, err := os.Stat(filepath.Join(env.objectsDir, rel))
				if err != nil {
					t.Fatalf("os.Stat(%s) error = %v", ext.Key, err)
				}
				objs[ext.Key] = fi.Size()
			}
		}
		return objs
	}

	newObjectBytes := func(prev, cur map[objectstore.ObjectKey]int64) int64 {
		var delta int64
		for k, sz := range cur {
			if _, existed := prev[k]; !existed {
				delta += sz
			}
		}
		return delta
	}

	vol, _ := env.createVolume(t, CreateOptions{Name: "blk-inc-storage"})

	origData := make([]byte, initSize)
	for i := range origData {
		origData[i] = byte((i*31 + i/4096) & 0xFF)
	}
	c1 := env.mustWriteFile(t, vol.ID, "main", "/big.bin", origData, WritePathOptions{Mode: 0o644, Message: "c1-16MiB"})

	bm := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-inc",
		TTL:      60 * time.Second,
	})

	bundleC1, err := env.store.loadExt4Meta(ctx, c1.LayerID)
	if err != nil {
		t.Fatalf("loadExt4Meta(c1) error = %v", err)
	}
	var maxAllocatedLBA uint64
	for _, mb := range bundleC1.MetaBlocks {
		if mb.LBA > maxAllocatedLBA {
			maxAllocatedLBA = mb.LBA
		}
	}
	for _, dr := range bundleC1.DataRuns {
		if end := dr.StartLBA + dr.BlockCount - 1; end > maxAllocatedLBA {
			maxAllocatedLBA = end
		}
	}

	parsed1, err := ext4blk.ReadFS(bm)
	if err != nil {
		t.Fatalf("ReadFS(c1) error = %v", err)
	}
	bigParsed := parsed1.ByPath["/big.bin"]
	if bigParsed == nil || len(bigParsed.Leaves) != 1 || bigParsed.Leaves[0].Length != uint16(initSize/bs) {
		t.Fatalf("ReadFS(c1).ByPath[/big.bin] = %+v, want single leaf of %d blocks", bigParsed, initSize/bs)
	}
	baseLeaf := bigParsed.Leaves[0]

	sbBuf := make([]byte, ext4meta.SuperblockSize)
	if _, err := bm.ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("ReadAt(superblock) error = %v", err)
	}
	sb, err := ext4meta.DecodeSuperblock(sbBuf)
	if err != nil {
		t.Fatalf("DecodeSuperblock() error = %v", err)
	}
	group := (bigParsed.Ext4Ino - 1) / sb.InodesPerGroup
	local := (bigParsed.Ext4Ino - 1) % sb.InodesPerGroup
	descSize := max(int(sb.DescSize), ext4meta.GroupDescSize)
	gdBuf := make([]byte, ext4meta.GroupDescSize)
	gdOff := int64(uint64(sb.FirstDataBlock+1)*uint64(bs)) + int64(group)*int64(descSize)
	if _, err := bm.ReadAt(gdBuf, gdOff); err != nil {
		t.Fatalf("ReadAt(group desc) error = %v", err)
	}
	gd, err := ext4meta.DecodeGroupDesc(gdBuf)
	if err != nil {
		t.Fatalf("DecodeGroupDesc() error = %v", err)
	}
	inodeOff := int64(uint64(gd.InodeTableLo)*uint64(bs)) + int64(local)*int64(sb.InodeSize)

	mutateBigInode := func(t *testing.T, fn func(*ext4meta.RawInode)) {
		t.Helper()
		rawBuf := make([]byte, sb.InodeSize)
		if _, err := bm.ReadAt(rawBuf, inodeOff); err != nil {
			t.Fatalf("ReadAt(inode) error = %v", err)
		}
		raw, err := ext4meta.DecodeInode(rawBuf)
		if err != nil {
			t.Fatalf("DecodeInode() error = %v", err)
		}
		fn(&raw)
		encoded := make([]byte, sb.InodeSize)
		if err := ext4meta.EncodeInode(encoded, raw); err != nil {
			t.Fatalf("EncodeInode() error = %v", err)
		}
		if _, err := bm.WriteAt(encoded, inodeOff); err != nil {
			t.Fatalf("WriteAt(inode) error = %v", err)
		}
		if err := bm.Flush(); err != nil {
			t.Fatalf("Flush() error = %v", err)
		}
	}

	commitMount := func(t *testing.T, msg string) Commit {
		t.Helper()
		snap := mustBlockSnapshot(t, bm)
		c, err := bm.Commit(ctx, snap, CommitOptions{Message: msg})
		if err != nil {
			_ = bm.AbortSnapshot(snap)
			t.Fatalf("Commit(%s) error = %v", msg, err)
		}
		return c
	}

	assertBigFile := func(t *testing.T, label string, ref CommitID, want []byte) {
		t.Helper()
		got, err := env.store.ReadFile(ctx, vol.ID, string(ref), "/big.bin")
		if err != nil {
			t.Errorf("ReadFile(%s, /big.bin) error = %v", label, err)
			return
		}
		assertBytesEqual(t, label+" /big.bin", got, want)
	}

	c1Objs := layerDataObjects(t, c1.LayerID)
	diskC1 := objectsDiskBytes(t)
	model := slices.Clone(origData)

	const patchOff = 4 << 20
	patch4K := bytes.Repeat([]byte{0xA5, 0x5A, 0xC3, 0x3C}, int(bs/4))
	patchLBA := baseLeaf.PhysicalBlock + uint64(patchOff/bs)
	if _, err := bm.WriteAt(patch4K, int64(patchLBA)*bs); err != nil {
		t.Fatalf("WriteAt(4KiB patch) error = %v", err)
	}
	mutateBigInode(t, func(raw *ext4meta.RawInode) {
		raw.Mtime = raw.Mtime.Add(10 * time.Second)
		raw.Ctime = raw.Mtime
	})
	c2 := commitMount(t, "c2-4KiB-overwrite")
	copy(model[patchOff:patchOff+bs], patch4K)
	modelC2 := slices.Clone(model)

	c2Objs := layerDataObjects(t, c2.LayerID)
	diskC2 := objectsDiskBytes(t)
	if got := newObjectBytes(c1Objs, c2Objs); got != bs {
		t.Errorf("c2 newObjectBytes() = %d, want %d", got, bs)
	}
	if diskDelta := diskC2 - diskC1; diskDelta >= 1<<20 {
		t.Errorf("c2 objects disk delta = %d, want < %d", diskDelta, 1<<20)
	}
	assertBigFile(t, "c2", c2.ID, modelC2)

	const (
		appendSize   = 1 << 20
		appendBlocks = appendSize / bs
	)
	appendData := make([]byte, appendSize)
	for i := range appendData {
		appendData[i] = byte((i*17 + 99) & 0xFF)
	}
	appendLBA := maxAllocatedLBA + 1
	if _, err := bm.WriteAt(appendData, int64(appendLBA)*bs); err != nil {
		t.Fatalf("WriteAt(1MiB append) error = %v", err)
	}
	mutateBigInode(t, func(raw *ext4meta.RawInode) {
		raw.Size = uint64(initSize + appendSize)
		raw.Blocks512 = uint64((initSize/bs + appendBlocks) * 8)
		raw.Mtime = raw.Mtime.Add(10 * time.Second)
		raw.Ctime = raw.Mtime
		clear(raw.Block[:])
		if err := ext4meta.EncodeExtentHeader(raw.Block[0:ext4meta.ExtentHeaderSize], ext4meta.ExtentHeader{
			Magic:   ext4meta.ExtentMagic,
			Entries: 2,
			Max:     ext4meta.ExtentMaxEntriesInode,
			Depth:   0,
		}); err != nil {
			t.Fatalf("EncodeExtentHeader() error = %v", err)
		}
		if err := ext4meta.EncodeExtentLeaf(raw.Block[12:24], baseLeaf); err != nil {
			t.Fatalf("EncodeExtentLeaf(base) error = %v", err)
		}
		if err := ext4meta.EncodeExtentLeaf(raw.Block[24:36], ext4meta.ExtentLeaf{
			LogicalBlock:  uint32(initSize / bs),
			Length:        uint16(appendBlocks),
			PhysicalBlock: appendLBA,
		}); err != nil {
			t.Fatalf("EncodeExtentLeaf(append) error = %v", err)
		}
	})
	c3 := commitMount(t, "c3-1MiB-append")
	model = append(model, appendData...)
	modelC3 := slices.Clone(model)

	c3Objs := layerDataObjects(t, c3.LayerID)
	diskC3 := objectsDiskBytes(t)
	if got := newObjectBytes(c2Objs, c3Objs); got != appendSize {
		t.Errorf("c3 newObjectBytes() = %d, want %d", got, appendSize)
	}
	if diskDelta := diskC3 - diskC2; diskDelta < appendSize || diskDelta >= appendSize+(512<<10) {
		t.Errorf("c3 objects disk delta = %d, want in [%d, %d)", diskDelta, appendSize, appendSize+(512<<10))
	}
	assertBigFile(t, "c3", c3.ID, modelC3)

	mutateBigInode(t, func(raw *ext4meta.RawInode) {
		raw.Mtime = raw.Mtime.Add(10 * time.Second)
		raw.Ctime = raw.Mtime
	})
	c4 := commitMount(t, "c4-mtime-only")

	c4Objs := layerDataObjects(t, c4.LayerID)
	if got := newObjectBytes(c3Objs, c4Objs); got != 0 {
		t.Errorf("c4 mtime-only newObjectBytes() = %d, want 0", got)
	}
	assertBigFile(t, "c4", c4.ID, modelC3)

	const shrinkSize = 8 << 20
	mutateBigInode(t, func(raw *ext4meta.RawInode) {
		raw.Size = uint64(shrinkSize)
		raw.Blocks512 = uint64((shrinkSize / bs) * 8)
		raw.Mtime = raw.Mtime.Add(10 * time.Second)
		raw.Ctime = raw.Mtime
		clear(raw.Block[:])
		if err := ext4meta.EncodeExtentHeader(raw.Block[0:ext4meta.ExtentHeaderSize], ext4meta.ExtentHeader{
			Magic:   ext4meta.ExtentMagic,
			Entries: 1,
			Max:     ext4meta.ExtentMaxEntriesInode,
			Depth:   0,
		}); err != nil {
			t.Fatalf("EncodeExtentHeader() error = %v", err)
		}
		if err := ext4meta.EncodeExtentLeaf(raw.Block[12:24], ext4meta.ExtentLeaf{
			LogicalBlock:  0,
			Length:        uint16(shrinkSize / bs),
			PhysicalBlock: baseLeaf.PhysicalBlock,
		}); err != nil {
			t.Fatalf("EncodeExtentLeaf(shrink) error = %v", err)
		}
	})
	c5 := commitMount(t, "c5-truncate-shrink")
	modelC5 := model[:shrinkSize]

	c5Objs := layerDataObjects(t, c5.LayerID)
	if got := newObjectBytes(c4Objs, c5Objs); got != 0 {
		t.Errorf("c5 truncate-shrink newObjectBytes() = %d, want 0", got)
	}
	assertBigFile(t, "c5", c5.ID, modelC5)

	assertBigFile(t, "c1 historical", c1.ID, origData)
	assertBigFile(t, "c2 historical", c2.ID, modelC2)

	if err := bm.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}
