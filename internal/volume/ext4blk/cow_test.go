package ext4blk_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

func TestCoWDeviceReadOnlyRejectsMutations(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img := makeEmptyBaseImage(t, ic)
	roDev := newTestCoWDevice(t, img, "", "ro-dev", true)

	cases := []struct {
		name string
		op   func() error
	}{
		{
			name: "WriteAt",
			op: func() error {
				_, err := roDev.WriteAt([]byte("x"), 0)
				return err
			},
		},
		{
			name: "Discard",
			op: func() error {
				return roDev.Discard(0, 4096)
			},
		},
		{
			name: "Snapshot",
			op: func() error {
				_, err := roDev.Snapshot()
				return err
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.op(); !errors.Is(err, ext4blk.ErrReadOnly) {
				t.Errorf("%s err = %v, want %v", tc.name, err, ext4blk.ErrReadOnly)
			}
		})
	}
}

func TestCoWDeviceWriteDiscardSnapshotCommitAbort(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img := makeEmptyBaseImage(t, ic)
	workDir := filepath.Join(t.TempDir(), "cow")
	dev := newTestCoWDevice(t, img, workDir, "rw-dev", false)

	blk10 := bytes.Repeat([]byte{0xAA}, 4096)
	blk11 := bytes.Repeat([]byte{0xBB}, 4096)
	if _, err := dev.WriteAt(blk10, 10*4096); err != nil {
		t.Fatalf("WriteAt blk10: %v", err)
	}
	if _, err := dev.WriteAt(blk11, 11*4096); err != nil {
		t.Fatalf("WriteAt blk11: %v", err)
	}
	if _, err := dev.WriteAt([]byte("hello"), 10*4096+17); err != nil {
		t.Fatalf("partial WriteAt: %v", err)
	}
	if err := dev.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	snap1, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 1: %v", err)
	}

	if _, err := dev.WriteAt(bytes.Repeat([]byte{0xCC}, 4096), 10*4096); err != nil {
		t.Fatalf("post-snapshot WriteAt: %v", err)
	}
	if err := dev.Discard(11*4096, 4096); err != nil {
		t.Fatalf("Discard blk11: %v", err)
	}

	wantSnap10 := slices.Clone(blk10)
	copy(wantSnap10[17:], "hello")
	gotSnap10 := make([]byte, 4096)
	if _, err := snap1.ReadAt(gotSnap10, 10*4096); err != nil {
		t.Fatalf("snap1.ReadAt blk10: %v", err)
	}
	assertBytesEqual(t, "snap1 blk10", gotSnap10, wantSnap10)

	gotSnap11 := make([]byte, 4096)
	if _, err := snap1.ReadAt(gotSnap11, 11*4096); err != nil {
		t.Fatalf("snap1.ReadAt blk11: %v", err)
	}
	assertBytesEqual(t, "snap1 blk11", gotSnap11, blk11)

	if err := dev.CommitSnapshot(snap1); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}

	gotLive11 := make([]byte, 4096)
	if _, err := dev.ReadAt(gotLive11, 11*4096); err != nil {
		t.Fatalf("dev.ReadAt blk11: %v", err)
	}
	assertBytesEqual(t, "discarded blk11", gotLive11, make([]byte, 4096))

	if _, err := dev.WriteAt(bytes.Repeat([]byte{0xDD}, 4096), 12*4096); err != nil {
		t.Fatalf("WriteAt blk12: %v", err)
	}
	snap2, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 2: %v", err)
	}
	if _, err := dev.WriteAt(bytes.Repeat([]byte{0xEE}, 4096), 10*4096); err != nil {
		t.Fatalf("WriteAt blk10 after snap2: %v", err)
	}
	if err := dev.AbortSnapshot(snap2); err != nil {
		t.Fatalf("AbortSnapshot: %v", err)
	}

	gotLive10 := make([]byte, 4096)
	if _, err := dev.ReadAt(gotLive10, 10*4096); err != nil {
		t.Fatalf("dev.ReadAt blk10: %v", err)
	}
	gotLive12 := make([]byte, 4096)
	if _, err := dev.ReadAt(gotLive12, 12*4096); err != nil {
		t.Fatalf("dev.ReadAt blk12: %v", err)
	}
	if gotLive10[0] != 0xEE {
		t.Errorf("blk10[0] after AbortSnapshot = 0x%02x, want 0xee", gotLive10[0])
	}
	if gotLive12[0] != 0xDD {
		t.Errorf("blk12[0] after AbortSnapshot = 0x%02x, want 0xdd", gotLive12[0])
	}

	if err := dev.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	remFiles, err := os.ReadDir(workDir)
	if err != nil {
		t.Fatalf("os.ReadDir(%q): %v", workDir, err)
	}
	if len(remFiles) != 0 {
		t.Errorf("len(workDir entries) after Close = %d, want 0", len(remFiles))
	}
}

func TestCoWDeviceConcurrent64StripesRace(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img := makeEmptyBaseImage(t, ic)
	dev := newTestCoWDevice(t, img, t.TempDir(), "race-dev", false)

	const (
		numWorkers   = 16
		rmwSlotBytes = 64
		rmwSharedLBA = 50
		stripeBlocks = 64
		stripeBytes  = stripeBlocks * 4096
		iters        = 40
	)

	var (
		wg      sync.WaitGroup
		errOnce sync.Once
		first   error
		stopCh  = make(chan struct{})
	)
	recordErr := func(err error) {
		if err != nil {
			errOnce.Do(func() { first = err })
		}
	}

	for w := range numWorkers {
		wg.Go(func() {
			sliceOff := int64(rmwSharedLBA*4096 + w*rmwSlotBytes)
			for it := range iters {
				tag := byte((w*17 + it + 1) & 0xFF)
				if tag == 0 {
					tag = 1
				}
				buf := bytes.Repeat([]byte{tag}, rmwSlotBytes)
				if _, err := dev.WriteAt(buf, sliceOff); err != nil {
					recordErr(fmt.Errorf("rmw worker %d iter %d write: %w", w, it, err))
					return
				}
				got := make([]byte, rmwSlotBytes)
				if _, err := dev.ReadAt(got, sliceOff); err != nil {
					recordErr(fmt.Errorf("rmw worker %d iter %d read: %w", w, it, err))
					return
				}
				if !bytes.Equal(got, buf) {
					recordErr(fmt.Errorf("rmw worker %d iter %d lost update: got[0]=0x%02x want=0x%02x", w, it, got[0], tag))
					return
				}
			}
		})
	}

	for w := range numWorkers {
		wg.Go(func() {
			baseOff := int64(4+w*3) * stripeBytes
			spanLen := 2*stripeBytes + 4096
			writeBuf := make([]byte, spanLen)
			readBuf := make([]byte, spanLen)
			for it := range iters {
				tag := byte((w*13 + it*7 + 3) & 0xFF)
				for i := range writeBuf {
					writeBuf[i] = tag ^ byte(i/4096)
				}
				if _, err := dev.WriteAt(writeBuf, baseOff); err != nil {
					recordErr(fmt.Errorf("stripe worker %d write: %w", w, err))
					return
				}
				if _, err := dev.ReadAt(readBuf, baseOff); err != nil {
					recordErr(fmt.Errorf("stripe worker %d read: %w", w, err))
					return
				}
				if !bytes.Equal(readBuf, writeBuf) {
					for i := range readBuf {
						if readBuf[i] != writeBuf[i] {
							recordErr(fmt.Errorf("stripe worker %d iter %d read diff at %d: got 0x%02x want 0x%02x", w, it, i, readBuf[i], writeBuf[i]))
							return
						}
					}
				}
				if err := dev.Discard(baseOff+100, 512); err != nil {
					recordErr(fmt.Errorf("stripe worker %d partial discard: %w", w, err))
					return
				}
				if err := dev.Discard(baseOff+int64(spanLen)-4096, 4096); err != nil {
					recordErr(fmt.Errorf("stripe worker %d full discard: %w", w, err))
					return
				}
			}
		})
	}

	var bgWG sync.WaitGroup
	bgWG.Go(func() {
		for {
			select {
			case <-stopCh:
				return
			default:
				if err := dev.Flush(); err != nil {
					recordErr(fmt.Errorf("flush: %w", err))
					return
				}
				time.Sleep(time.Millisecond)
			}
		}
	})

	bgWG.Go(func() {
		snapBuf := make([]byte, 8192)
		for i := 0; ; i++ {
			select {
			case <-stopCh:
				return
			default:
				snap, err := dev.Snapshot()
				if err != nil {
					recordErr(fmt.Errorf("snapshot: %w", err))
					return
				}
				if _, err := snap.ReadAt(snapBuf, int64(rmwSharedLBA)*4096); err != nil {
					recordErr(fmt.Errorf("snap read: %w", err))
					_ = dev.AbortSnapshot(snap)
					return
				}
				_ = snap.IsRangeDirty(rmwSharedLBA, 4)
				if err := dev.Flush(); err != nil {
					recordErr(fmt.Errorf("flush with frozen: %w", err))
					_ = dev.AbortSnapshot(snap)
					return
				}
				if i%2 == 0 {
					if err := dev.CommitSnapshot(snap); err != nil {
						recordErr(fmt.Errorf("commit snapshot: %w", err))
						return
					}
				} else {
					if err := dev.AbortSnapshot(snap); err != nil {
						recordErr(fmt.Errorf("abort snapshot: %w", err))
						return
					}
				}
				time.Sleep(2 * time.Millisecond)
			}
		}
	})

	wg.Wait()
	close(stopCh)
	bgWG.Wait()

	if first != nil {
		t.Fatalf("concurrent stress failed: %v", first)
	}

	finalBlk := make([]byte, 4096)
	if _, err := dev.ReadAt(finalBlk, int64(rmwSharedLBA)*4096); err != nil {
		t.Fatalf("final ReadAt rmwSharedLBA: %v", err)
	}
	for w := range numWorkers {
		wantTag := byte((w*17 + (iters - 1) + 1) & 0xFF)
		if wantTag == 0 {
			wantTag = 1
		}
		gotSlice := finalBlk[w*rmwSlotBytes : (w+1)*rmwSlotBytes]
		assertBytesEqual(t, fmt.Sprintf("worker %d final RMW slice", w), gotSlice, bytes.Repeat([]byte{wantTag}, rmwSlotBytes))
	}
}

func TestCoWDeviceDirectIOOptionsAndBounce(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img := makeEmptyBaseImage(t, ic)
	workDir := filepath.Join(t.TempDir(), "cow-dio")
	dev, err := ext4blk.NewCoWDeviceWithOptions(img, workDir, "dio-dev", false, ext4blk.CoWDeviceOptions{DirectIO: true})
	if err != nil {
		t.Fatalf("NewCoWDeviceWithOptions: %v", err)
	}
	t.Cleanup(func() { _ = dev.Close() })

	const bigSize = (1 << 20) + 16384
	rawWrite := make([]byte, bigSize+31)
	unalignedWrite := rawWrite[13 : 13+bigSize]
	for i := range unalignedWrite {
		unalignedWrite[i] = byte((i*29 + 5) & 0xFF)
	}
	if _, err := dev.WriteAt(unalignedWrite, 64*4096); err != nil {
		t.Fatalf("WriteAt directIO unaligned >1MiB: %v", err)
	}

	if _, err := dev.WriteAt([]byte("directio-rmw"), 64*4096+77); err != nil {
		t.Fatalf("WriteAt directIO partial: %v", err)
	}
	copy(unalignedWrite[77:77+len("directio-rmw")], "directio-rmw")

	rawRead := make([]byte, bigSize+31)
	unalignedRead := rawRead[7 : 7+bigSize]
	if _, err := dev.ReadAt(unalignedRead, 64*4096); err != nil {
		t.Fatalf("ReadAt directIO unaligned >1MiB: %v", err)
	}
	assertBytesEqual(t, "directIO unaligned read", unalignedRead, unalignedWrite)

	snap, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := dev.Flush(); err != nil {
		_ = dev.AbortSnapshot(snap)
		t.Fatalf("Flush: %v", err)
	}
	if err := dev.CommitSnapshot(snap); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}

	checkBuf := make([]byte, bigSize)
	if _, err := dev.ReadAt(checkBuf, 64*4096); err != nil {
		t.Fatalf("post-commit ReadAt: %v", err)
	}
	assertBytesEqual(t, "post-commit directIO content", checkBuf, unalignedWrite)
}

func TestCoWDeviceMixedSpanRead(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img := makeEmptyBaseImage(t, ic)
	dev := newTestCoWDevice(t, img, t.TempDir(), "mixed-span-dev", false)

	blk200 := bytes.Repeat([]byte{0xA0}, 4096)
	blk201 := bytes.Repeat([]byte{0xA1}, 4096)
	blk202 := bytes.Repeat([]byte{0xA2}, 4096)
	if _, err := dev.WriteAt(blk202, 202*4096); err != nil {
		t.Fatalf("WriteAt 202: %v", err)
	}
	if _, err := dev.WriteAt(blk200, 200*4096); err != nil {
		t.Fatalf("WriteAt 200: %v", err)
	}
	if _, err := dev.WriteAt(blk201, 201*4096); err != nil {
		t.Fatalf("WriteAt 201: %v", err)
	}
	if err := dev.Discard(203*4096, 4096); err != nil {
		t.Fatalf("Discard 203: %v", err)
	}

	blk200New := bytes.Repeat([]byte{0xB0}, 4096)
	blk201New := bytes.Repeat([]byte{0xB1}, 4096)
	blk202New := bytes.Repeat([]byte{0xB2}, 4096)
	combinedWrite := append(append(slices.Clone(blk200New), blk201New...), blk202New...)
	if _, err := dev.WriteAt(combinedWrite, 200*4096); err != nil {
		t.Fatalf("WriteAt non-contiguous overwrite: %v", err)
	}

	spanRead := bytes.Repeat([]byte{0xEE}, 5*4096)
	if _, err := dev.ReadAt(spanRead, 200*4096); err != nil {
		t.Fatalf("ReadAt mixed span: %v", err)
	}
	assertBytesEqual(t, "lba 200", spanRead[0:4096], blk200New)
	assertBytesEqual(t, "lba 201", spanRead[4096:8192], blk201New)
	assertBytesEqual(t, "lba 202", spanRead[8192:12288], blk202New)
	assertBytesEqual(t, "lba 203 discarded", spanRead[12288:16384], make([]byte, 4096))
	assertBytesEqual(t, "lba 204 untouched", spanRead[16384:20480], make([]byte, 4096))
}

func TestFrozenSnapshotDirty(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	img := makeEmptyBaseImage(t, ic)
	dev := newTestCoWDevice(t, img, t.TempDir(), "snap-dirty", false)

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

	if !snap1.IsRangeDirty(15, 10) {
		t.Errorf("snap1.IsRangeDirty(15, 10) = false, want true")
	}
	if snap1.IsRangeDirty(12, 8) {
		t.Errorf("snap1.IsRangeDirty(12, 8) = true, want false")
	}
	got1 := snap1.AppendDirtyRuns(nil, 0, 50)
	want1 := []ext4blk.LBARun{
		{StartLBA: 10, Count: 2},
		{StartLBA: 20, Count: 1},
	}
	if !slices.Equal(got1, want1) {
		t.Errorf("snap1.AppendDirtyRuns(0, 50) = %+v, want %+v", got1, want1)
	}

	if !snap2.IsRangeDirty(10, 1) {
		t.Errorf("snap2.IsRangeDirty(10, 1) = false, want true")
	}
	if !snap2.IsRangeDirty(18, 5) {
		t.Errorf("snap2.IsRangeDirty(18, 5) = false, want true")
	}
	if snap2.IsRangeDirty(13, 1) {
		t.Errorf("snap2.IsRangeDirty(13, 1) = true, want false")
	}
	if snap2.IsRangeDirty(500, 400) {
		t.Errorf("snap2.IsRangeDirty(500, 400) = true, want false")
	}

	gotScan := snap2.AppendDirtyRuns(nil, 10, 8)
	wantScan := []ext4blk.LBARun{
		{StartLBA: 10, Count: 3},
		{StartLBA: 14, Count: 2},
	}
	if !slices.Equal(gotScan, wantScan) {
		t.Errorf("snap2.AppendDirtyRuns(10, 8) = %+v, want %+v", gotScan, wantScan)
	}

	prefix := []ext4blk.LBARun{{StartLBA: 1, Count: 1}}
	gotLarge := snap2.AppendDirtyRuns(prefix, 0, 100000)
	wantLarge := []ext4blk.LBARun{
		{StartLBA: 1, Count: 1},
		{StartLBA: 10, Count: 3},
		{StartLBA: 14, Count: 2},
		{StartLBA: 20, Count: 1},
		{StartLBA: 1000, Count: 1},
		{StartLBA: 2500, Count: 1},
	}
	if !slices.Equal(gotLarge, wantLarge) {
		t.Errorf("snap2.AppendDirtyRuns(0, 100000) = %+v, want %+v", gotLarge, wantLarge)
	}

	if err := dev.CommitSnapshot(snap2); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
	if snap2.IsRangeDirty(0, 3000) {
		t.Errorf("snap2.IsRangeDirty after commit = true, want false")
	}
	if runs := snap2.AppendDirtyRuns(nil, 0, 3000); len(runs) != 0 {
		t.Errorf("snap2.AppendDirtyRuns after commit = %+v, want empty", runs)
	}
}
