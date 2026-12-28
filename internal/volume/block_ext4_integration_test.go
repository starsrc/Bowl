package volume

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func applyDebugfsMutations(t *testing.T, debugfsPath string, dev *ext4blk.CoWDevice, cmds []string) {
	t.Helper()
	ctx := t.Context()

	tmpDir := t.TempDir()
	imgPath := filepath.Join(tmpDir, "disk.img")
	f, err := os.Create(imgPath)
	if err != nil {
		t.Fatalf("os.Create(%s) error = %v", imgPath, err)
	}
	if err := f.Truncate(dev.Size()); err != nil {
		_ = f.Close()
		t.Fatalf("Truncate(%d) error = %v", dev.Size(), err)
	}

	const bs = 4096
	totalBlocks := dev.Size() / bs
	origBlocks := make(map[int64][]byte)
	buf := make([]byte, bs)
	zeroBlk := make([]byte, bs)
	for blk := range totalBlocks {
		off := blk * bs
		if _, err := dev.ReadAt(buf, off); err != nil {
			_ = f.Close()
			t.Fatalf("dev.ReadAt(blk %d) error = %v", blk, err)
		}
		if !bytes.Equal(buf, zeroBlk) {
			cp := slices.Clone(buf)
			origBlocks[blk] = cp
			if _, err := f.WriteAt(cp, off); err != nil {
				_ = f.Close()
				t.Fatalf("WriteAt(blk %d) error = %v", blk, err)
			}
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close(%s) error = %v", imgPath, err)
	}

	cmdFile := filepath.Join(tmpDir, "cmds.txt")
	if err := os.WriteFile(cmdFile, []byte(strings.Join(cmds, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("WriteFile(%s) error = %v", cmdFile, err)
	}

	out, err := exec.CommandContext(ctx, debugfsPath, "-w", "-f", cmdFile, imgPath).CombinedOutput()
	if err != nil {
		t.Fatalf("debugfs error = %v\noutput:\n%s", err, string(out))
	}

	if fsckPath, err := exec.LookPath("fsck.ext4"); err == nil {
		fsckOut, fsckErr := exec.CommandContext(ctx, fsckPath, "-fn", imgPath).CombinedOutput()
		if fsckErr != nil {
			t.Fatalf("fsck.ext4 error = %v\noutput:\n%s", fsckErr, string(fsckOut))
		}
	}

	rf, err := os.Open(imgPath)
	if err != nil {
		t.Fatalf("os.Open(%s) error = %v", imgPath, err)
	}
	t.Cleanup(func() { _ = rf.Close() })

	for blk := range totalBlocks {
		off := blk * bs
		if _, err := rf.ReadAt(buf, off); err != nil {
			t.Fatalf("rf.ReadAt(blk %d) error = %v", blk, err)
		}
		orig, hadOrig := origBlocks[blk]
		if !hadOrig {
			if bytes.Equal(buf, zeroBlk) {
				continue
			}
		} else if bytes.Equal(buf, orig) {
			continue
		}
		if _, err := dev.WriteAt(buf, off); err != nil {
			t.Fatalf("dev.WriteAt(blk %d) error = %v", blk, err)
		}
	}
}

func TestEndToEndMultiRoundHotCommitReplayAndDiff(t *testing.T) {
	debugfsPath, err := exec.LookPath("debugfs")
	if err != nil {
		t.Skip("debugfs not installed")
	}

	env := newBlockTestEnv(t, 128<<20)
	ctx := t.Context()

	vol, initCommit := env.createVolume(t, CreateOptions{Name: "ext4blk-e2e", Kind: KindData})

	upper0 := env.openTempUpper(t, vol, initCommit)
	etcDir, err := upper0.Mkdir(ctx, layer.RootIno, "etc", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(etc) error = %v", err)
	}
	appFile, err := upper0.CreateFile(ctx, etcDir.Ino, "app.conf", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(app.conf) error = %v", err)
	}
	if _, err := upper0.writeFile(ctx, appFile.Ino, bytes.NewReader([]byte("version=1\n"))); err != nil {
		t.Fatalf("writeFile(app.conf) error = %v", err)
	}
	if err := upper0.SetXattr(ctx, appFile.Ino, "user.env", []byte("dev")); err != nil {
		t.Fatalf("SetXattr(app.conf) error = %v", err)
	}
	oldFile, err := upper0.CreateFile(ctx, etcDir.Ino, "obsolete.txt", layer.CreateMeta{Mode: 0o600})
	if err != nil {
		t.Fatalf("CreateFile(obsolete.txt) error = %v", err)
	}
	if _, err := upper0.writeFile(ctx, oldFile.Ino, bytes.NewReader([]byte("delete-me"))); err != nil {
		t.Fatalf("writeFile(obsolete.txt) error = %v", err)
	}
	keepFile, err := upper0.CreateFile(ctx, layer.RootIno, "untouched.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(untouched.bin) error = %v", err)
	}
	untouchedPayload := bytes.Repeat([]byte("UNT-"), 2048)
	if _, err := upper0.writeFile(ctx, keepFile.Ino, bytes.NewReader(untouchedPayload)); err != nil {
		t.Fatalf("writeFile(untouched.bin) error = %v", err)
	}

	c1, err := env.store.commitTempLayer(ctx, commitLayerParams{
		volumeID:       vol.ID,
		branch:         vol.DefaultBranch,
		upper:          upper0,
		expectedParent: initCommit.ID,
		message:        "c1 base",
	})
	if err != nil {
		t.Fatalf("commitTempLayer(c1) error = %v", err)
	}

	ic, err := ext4blk.NewImageCache(filepath.Join(t.TempDir(), "imgcache"), 4)
	if err != nil {
		t.Fatalf("NewImageCache() error = %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	sharedImg, err := ic.Acquire(ctx, c1.LayerID, func(ctx context.Context) (*ext4meta.Bundle, error) {
		return env.store.loadExt4Meta(ctx, c1.LayerID)
	}, env.store)
	if err != nil {
		t.Fatalf("ImageCache.Acquire(c1) error = %v", err)
	}
	t.Cleanup(func() { _ = sharedImg.Release() })

	dev, err := ext4blk.NewCoWDevice(sharedImg, filepath.Join(t.TempDir(), "cow"), "test-e2e", false, ext4blk.CoWDeviceOptions{})
	if err != nil {
		t.Fatalf("NewCoWDevice() error = %v", err)
	}
	t.Cleanup(func() { _ = dev.Close() })

	payloadDir := t.TempDir()
	v2Path := filepath.Join(payloadDir, "app_v2.conf")
	v2Content := []byte("version=2\nfeature=hot-commit\n")
	if err := os.WriteFile(v2Path, v2Content, 0o644); err != nil {
		t.Fatalf("WriteFile(v2) error = %v", err)
	}
	bigPath := filepath.Join(payloadDir, "big.bin")
	bigContent := bytes.Repeat([]byte{0x5A, 0xA5, 0x11, 0x22}, 8192)
	if err := os.WriteFile(bigPath, bigContent, 0o644); err != nil {
		t.Fatalf("WriteFile(big) error = %v", err)
	}

	longSymTarget := "/very/long/symlink/target/" + strings.Repeat("segment/", 10) + "leaf.txt"

	applyDebugfsMutations(t, debugfsPath, dev, []string{
		"rm /etc/obsolete.txt",
		"rm /etc/app.conf",
		fmt.Sprintf("write %s /etc/app.conf", v2Path),
		"ea_set /etc/app.conf user.env prod",
		"ea_set /etc/app.conf user.owner sandbox",
		"mkdir /data",
		fmt.Sprintf("write %s /data/big.bin", bigPath),
		"ln /data/big.bin /data/big_hardlink.bin",
		"set_inode_field /data/big.bin links_count 2",
		"symlink /etc/app.link /etc/app.conf",
		fmt.Sprintf("symlink /data/long.link %s", longSymTarget),
	})

	snapC2, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot(c2) error = %v", err)
	}
	upperC2 := env.openTempUpper(t, vol, c1)
	baseManifestC1, err := sharedImg.LoadBaseManifest()
	if err != nil {
		_ = dev.AbortSnapshot(snapC2)
		t.Fatalf("LoadBaseManifest(c1) error = %v", err)
	}
	manifestC2, _, err := ext4blk.ReplayDiffToUpper(ctx, upperC2, baseManifestC1, snapC2)
	if err != nil {
		_ = dev.AbortSnapshot(snapC2)
		t.Fatalf("ReplayDiffToUpper(c2) error = %v", err)
	}
	c2, err := env.store.commitTempLayer(ctx, commitLayerParams{
		volumeID:       vol.ID,
		branch:         vol.DefaultBranch,
		upper:          upperC2,
		expectedParent: c1.ID,
		message:        "c2 hot commit",
	})
	if err != nil {
		_ = dev.AbortSnapshot(snapC2)
		t.Fatalf("commitTempLayer(c2) error = %v", err)
	}
	if err := dev.CommitSnapshot(snapC2); err != nil {
		t.Fatalf("CommitSnapshot(c2) error = %v", err)
	}

	v3Path := filepath.Join(payloadDir, "app_v3.conf")
	v3Content := []byte("version=3\n")
	if err := os.WriteFile(v3Path, v3Content, 0o644); err != nil {
		t.Fatalf("WriteFile(v3) error = %v", err)
	}
	applyDebugfsMutations(t, debugfsPath, dev, []string{
		"rm /etc/app.conf",
		fmt.Sprintf("write %s /etc/app.conf", v3Path),
		"ea_set /etc/app.conf user.env staging",
		"ln /data/big.bin /moved_big.bin",
		"set_inode_field /data/big.bin links_count 3",
		"rm /data/big.bin",
	})

	snapC3, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot(c3) error = %v", err)
	}
	upperC3 := env.openTempUpper(t, vol, c2)
	if _, _, err := ext4blk.ReplayDiffToUpper(ctx, upperC3, manifestC2, snapC3); err != nil {
		_ = dev.AbortSnapshot(snapC3)
		t.Fatalf("ReplayDiffToUpper(c3) error = %v", err)
	}
	c3, err := env.store.commitTempLayer(ctx, commitLayerParams{
		volumeID:       vol.ID,
		branch:         vol.DefaultBranch,
		upper:          upperC3,
		expectedParent: c2.ID,
		message:        "c3 consecutive hot commit",
	})
	if err != nil {
		_ = dev.AbortSnapshot(snapC3)
		t.Fatalf("commitTempLayer(c3) error = %v", err)
	}
	if err := dev.CommitSnapshot(snapC3); err != nil {
		t.Fatalf("CommitSnapshot(c3) error = %v", err)
	}

	readChecks := []struct {
		ref  CommitID
		path string
		want []byte
	}{
		{c2.ID, "/etc/app.conf", v2Content},
		{c3.ID, "/etc/app.conf", v3Content},
		{c3.ID, "/untouched.bin", untouchedPayload},
		{c3.ID, "/data/big_hardlink.bin", bigContent},
		{c3.ID, "/moved_big.bin", bigContent},
	}
	for _, tc := range readChecks {
		got, err := env.store.ReadFile(ctx, vol.ID, string(tc.ref), tc.path)
		if err != nil {
			t.Errorf("ReadFile(%s, %s) error = %v", tc.ref, tc.path, err)
			continue
		}
		assertBytesEqual(t, fmt.Sprintf("%s:%s", tc.ref, tc.path), got, tc.want)
	}

	h1Attr, err := env.store.StatPath(ctx, vol.ID, string(c3.ID), "/data/big_hardlink.bin")
	if err != nil {
		t.Fatalf("StatPath(/data/big_hardlink.bin) error = %v", err)
	}
	h2Attr, err := env.store.StatPath(ctx, vol.ID, string(c3.ID), "/moved_big.bin")
	if err != nil {
		t.Fatalf("StatPath(/moved_big.bin) error = %v", err)
	}
	if h1Attr.Ino != h2Attr.Ino || h1Attr.Nlink != 2 {
		t.Errorf("hardlink attrs = (ino1=%d, ino2=%d, nlink=%d), want shared ino and nlink=2", h1Attr.Ino, h2Attr.Ino, h1Attr.Nlink)
	}

	longLinkAttr, err := env.layers.ResolvePath(ctx, c3.LayerID, "/data/long.link", false)
	if err != nil {
		t.Fatalf("ResolvePath(/data/long.link) error = %v", err)
	}
	if got, err := env.layers.ReadLink(ctx, c3.LayerID, longLinkAttr.Ino); err != nil || got != longSymTarget {
		t.Errorf("ReadLink(/data/long.link) = (%q, %v), want (%q, nil)", got, err, longSymTarget)
	}

	appC2Attr, err := env.layers.ResolvePath(ctx, c2.LayerID, "/etc/app.conf", true)
	if err != nil {
		t.Fatalf("ResolvePath(c2, /etc/app.conf) error = %v", err)
	}
	for _, x := range []struct{ key, want string }{
		{"user.env", "prod"},
		{"user.owner", "sandbox"},
	} {
		if got, err := env.layers.GetXattr(ctx, c2.LayerID, appC2Attr.Ino, x.key); err != nil || string(got) != x.want {
			t.Errorf("GetXattr(c2, /etc/app.conf, %q) = (%q, %v), want (%q, nil)", x.key, got, err, x.want)
		}
	}

	diffs, err := env.store.Diff(ctx, vol.ID, string(c1.ID), string(c3.ID), "/")
	if err != nil {
		t.Fatalf("Diff(c1, c3) error = %v", err)
	}
	diffMap := make(map[string]layer.DiffKind, len(diffs))
	for _, d := range diffs {
		diffMap[d.Path] = d.Kind
	}
	for _, want := range []struct {
		path string
		kind layer.DiffKind
	}{
		{"/etc/obsolete.txt", layer.DiffDeleted},
		{"/etc/app.conf", layer.DiffModified},
		{"/data/big_hardlink.bin", layer.DiffAdded},
		{"/moved_big.bin", layer.DiffAdded},
	} {
		if got := diffMap[want.path]; got != want.kind {
			t.Errorf("Diff[%s] = %v, want %v", want.path, got, want.kind)
		}
	}
	if kind, touched := diffMap["/untouched.bin"]; touched {
		t.Errorf("Diff[/untouched.bin] = %v, want absent", kind)
	}

	sharedImgC3, err := ic.Acquire(ctx, c3.LayerID, func(ctx context.Context) (*ext4meta.Bundle, error) {
		return env.store.loadExt4Meta(ctx, c3.LayerID)
	}, env.store)
	if err != nil {
		t.Fatalf("ImageCache.Acquire(c3) error = %v", err)
	}
	t.Cleanup(func() { _ = sharedImgC3.Release() })

	parsedC3, err := ext4blk.ReadFS(sharedImgC3)
	if err != nil {
		t.Fatalf("ReadFS(c3) error = %v", err)
	}
	c3Bytes, err := parsedC3.ReadFile(parsedC3.ByPath["/moved_big.bin"])
	if err != nil {
		t.Fatalf("parsedC3.ReadFile(/moved_big.bin) error = %v", err)
	}
	assertBytesEqual(t, "c3 ext4 /moved_big.bin", c3Bytes, bigContent)
}

type countingExtentReader struct {
	inner      *Store
	singleCnt  atomic.Int64
	batchCnt   atomic.Int64
	batchItems atomic.Int64
}

func (c *countingExtentReader) ReadExtent(ctx context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error) {
	c.singleCnt.Add(1)
	return c.inner.ReadExtent(ctx, ext, dst, relOff)
}

func (c *countingExtentReader) ReadExtentBatch(ctx context.Context, reqs []layer.ExtentReadRequest) ([]layer.ExtentReadResult, error) {
	c.batchCnt.Add(1)
	c.batchItems.Add(int64(len(reqs)))
	return c.inner.ReadExtentBatch(ctx, reqs)
}

func TestCoWAndSharedImageReadCoalescing(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := t.Context()

	vol, initCommit := env.createVolume(t, CreateOptions{Name: "coalesce-img-vol", Kind: KindData})

	upper := env.openTempUpper(t, vol, initCommit)
	bigPayload := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	bigAttr, err := upper.CreateFile(ctx, layer.RootIno, "big.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(big.bin) error = %v", err)
	}
	if _, err := upper.writeFile(ctx, bigAttr.Ino, bytes.NewReader(bigPayload)); err != nil {
		t.Fatalf("writeFile(big.bin) error = %v", err)
	}
	for i := range 4 {
		name := fmt.Sprintf("small_%d.txt", i)
		attr, err := upper.CreateFile(ctx, layer.RootIno, name, layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(%s) error = %v", name, err)
		}
		content := bytes.Repeat([]byte{byte('a' + i)}, 2048)
		if _, err := upper.writeFile(ctx, attr.Ino, bytes.NewReader(content)); err != nil {
			t.Fatalf("writeFile(%s) error = %v", name, err)
		}
	}

	commit, err := env.store.commitTempLayer(ctx, commitLayerParams{
		volumeID:       vol.ID,
		branch:         "main",
		upper:          upper,
		expectedParent: initCommit.ID,
		message:        "seed",
	})
	if err != nil {
		t.Fatalf("commitTempLayer() error = %v", err)
	}

	bundle, err := env.store.loadExt4Meta(ctx, commit.LayerID)
	if err != nil {
		t.Fatalf("loadExt4Meta() error = %v", err)
	}
	if len(bundle.DataRuns) < 2 {
		t.Fatalf("len(bundle.DataRuns) = %d, want >= 2", len(bundle.DataRuns))
	}

	ic, err := ext4blk.NewImageCache(filepath.Join(t.TempDir(), "imgcache"), 4)
	if err != nil {
		t.Fatalf("NewImageCache() error = %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	counter := &countingExtentReader{inner: env.store}
	img, err := ic.Acquire(ctx, commit.LayerID, func(ctx context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, counter)
	if err != nil {
		t.Fatalf("Acquire() error = %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })

	dev, err := ext4blk.NewCoWDevice(img, t.TempDir(), "coalesce-cow", false, ext4blk.CoWDeviceOptions{})
	if err != nil {
		t.Fatalf("NewCoWDevice() error = %v", err)
	}
	t.Cleanup(func() { _ = dev.Close() })

	bs := int64(bundle.BlockSize)
	var bigRun ext4meta.DataRun
	foundBig := false
	for _, r := range bundle.DataRuns {
		if r.BlockCount >= 8 {
			bigRun = r
			foundBig = true
			break
		}
	}
	if !foundBig {
		t.Fatalf("no multi-block DataRun found for big.bin")
	}

	bigBuf := make([]byte, int(bigRun.BlockCount)*int(bs))
	if n, err := dev.ReadAt(bigBuf, int64(bigRun.StartLBA)*bs); err != nil || n != len(bigBuf) {
		t.Fatalf("CoWDevice.ReadAt(bigRun) = (%d, %v), want (%d, nil)", n, err, len(bigBuf))
	}
	if gotSingle, gotBatch := counter.singleCnt.Load(), counter.batchCnt.Load(); gotSingle != 1 || gotBatch != 0 {
		t.Errorf("CoWDevice clean bigRun calls = (single=%d, batch=%d), want (1, 0)", gotSingle, gotBatch)
	}
	assertBytesEqual(t, "bigRun coalesced payload", bigBuf[:bigRun.ValidBytes], bigPayload[:bigRun.ValidBytes])

	dirtyBlk := bytes.Repeat([]byte{0xee}, int(bs))
	dirtyOff := int64(bigRun.StartLBA+4) * bs
	if _, err := dev.WriteAt(dirtyBlk, dirtyOff); err != nil {
		t.Fatalf("WriteAt(middle dirty block) error = %v", err)
	}
	counter.singleCnt.Store(0)
	counter.batchCnt.Store(0)

	mixedBuf := make([]byte, len(bigBuf))
	if n, err := dev.ReadAt(mixedBuf, int64(bigRun.StartLBA)*bs); err != nil || n != len(mixedBuf) {
		t.Fatalf("CoWDevice.ReadAt(mixed bigRun) = (%d, %v), want (%d, nil)", n, err, len(mixedBuf))
	}
	if gotSingle, gotBatch := counter.singleCnt.Load(), counter.batchCnt.Load(); gotSingle != 2 || gotBatch != 0 {
		t.Errorf("CoWDevice mixed bigRun calls = (single=%d, batch=%d), want (2, 0)", gotSingle, gotBatch)
	}
	wantMixed := slices.Clone(bigBuf)
	copy(wantMixed[4*bs:5*bs], dirtyBlk)
	assertBytesEqual(t, "CoWDevice mixed bigRun", mixedBuf, wantMixed)

	counter.singleCnt.Store(0)
	counter.batchCnt.Store(0)
	counter.batchItems.Store(0)

	firstRun := bundle.DataRuns[0]
	lastRun := bundle.DataRuns[len(bundle.DataRuns)-1]
	spanStart := int64(firstRun.StartLBA) * bs
	spanEnd := int64(lastRun.StartLBA+lastRun.BlockCount) * bs
	spanBuf := make([]byte, spanEnd-spanStart)
	if n, err := img.ReadAt(spanBuf, spanStart); err != nil || n != len(spanBuf) {
		t.Fatalf("SharedImage.ReadAt(multi-run span) = (%d, %v), want (%d, nil)", n, err, len(spanBuf))
	}
	if gotBatch := counter.batchCnt.Load(); gotBatch != 1 {
		t.Errorf("multi-run span batchCnt = %d, want 1", gotBatch)
	}
	if gotItems := counter.batchItems.Load(); gotItems < 2 {
		t.Errorf("multi-run span batchItems = %d, want >= 2", gotItems)
	}
	for _, r := range bundle.DataRuns {
		runOff := int64(r.StartLBA)*bs - spanStart + int64(r.BlockOffset)
		wantRun := make([]byte, r.ValidBytes)
		if n, err := env.store.ReadExtent(ctx, r.Extent, wantRun, 0); err != nil || uint64(n) != r.ValidBytes {
			t.Fatalf("ReadExtent(StartLBA=%d) = (%d, %v), want (%d, nil)", r.StartLBA, n, err, r.ValidBytes)
		}
		assertBytesEqual(t, fmt.Sprintf("multi-run span StartLBA=%d", r.StartLBA), spanBuf[runOff:runOff+int64(r.ValidBytes)], wantRun)
	}
}
