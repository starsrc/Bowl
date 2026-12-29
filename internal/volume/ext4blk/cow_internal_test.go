package ext4blk

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func collectStripes(sr stripeRange) []int {
	if sr.all {
		out := make([]int, cowStripeCount)
		for i := range cowStripeCount {
			out[i] = i
		}
		return out
	}
	var out []int
	for i := sr.a0; i < sr.a1; i++ {
		out = append(out, i)
	}
	for i := sr.b0; i < sr.b1; i++ {
		out = append(out, i)
	}
	return out
}

func makeInternalBaseImage(t *testing.T) (*ImageCache, *SharedImage) {
	t.Helper()
	ic, err := NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	now := time.Unix(1700000000, 0).UTC()
	bundle, err := ext4meta.SynthesizeBundle([]fstree.ExportedInode{
		{
			Attr: fstree.Attr{
				Ino:   fstree.RootIno,
				Kind:  fstree.KindDir,
				Mode:  0o755,
				Nlink: 2,
				Ctime: now,
				Mtime: now,
				Atime: now,
			},
			ParentIno: fstree.RootIno,
		},
	}, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	img, err := ic.Acquire(t.Context(), fstree.TreeID("cow-internal-test-layer"), func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })
	return ic, img
}

func newInternalCoWDevice(t *testing.T, base *SharedImage, workDir, id string, readOnly bool) *CoWDevice {
	t.Helper()
	dev, err := NewCoWDevice(base, workDir, id, readOnly, CoWDeviceOptions{})
	if err != nil {
		t.Fatalf("NewCoWDevice(%q): %v", id, err)
	}
	t.Cleanup(func() { _ = dev.Close() })
	return dev
}

func TestStripesForRangeOrderAndWrap(t *testing.T) {
	const bs int64 = 4096
	const stripeBytes = int64(1<<cowStripeShift) * bs

	cases := []struct {
		name string
		off  int64
		len  int64
		want []int
	}{
		{
			name: "single-4k-in-stripe-0",
			off:  0,
			len:  4096,
			want: []int{0},
		},
		{
			name: "single-unaligned-in-stripe-3",
			off:  3*stripeBytes + 17,
			len:  100,
			want: []int{3},
		},
		{
			name: "multi-stripe-ascending",
			off:  10*stripeBytes + 4096,
			len:  3 * stripeBytes,
			want: []int{10, 11, 12, 13},
		},
		{
			name: "wrap-around-63-to-0",
			off:  62 * stripeBytes,
			len:  4 * stripeBytes,
			want: []int{0, 1, 62, 63},
		},
		{
			name: "full-span-64-stripes",
			off:  5 * stripeBytes,
			len:  64 * stripeBytes,
			want: collectStripes(stripeRange{all: true}),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := collectStripes(stripesForRange(tc.off, tc.len, bs))
			if !slices.Equal(got, tc.want) {
				t.Errorf("stripesForRange(%d, %d) = %v, want %v", tc.off, tc.len, got, tc.want)
			}
			for i := 1; i < len(got); i++ {
				if got[i] <= got[i-1] {
					t.Errorf("stripes not strictly ascending at %d: %v", i, got)
				}
			}
		})
	}
}

func TestAligned4KAndDirectIOBounce(t *testing.T) {
	aligned := allocAligned4K(8192)
	if !isAligned4K(aligned) {
		t.Fatalf("allocAligned4K(8192) returned unaligned buffer")
	}
	unalignedBacking := make([]byte, directIOBounceSize+8192+17)
	unaligned := unalignedBacking[13 : 13+directIOBounceSize+8192]
	if isAligned4K(unaligned) {
		unaligned = unalignedBacking[14 : 14+directIOBounceSize+8192]
	}
	if isAligned4K(unaligned) {
		t.Fatalf("expected unaligned test slice")
	}
	for i := range unaligned {
		unaligned[i] = byte((i*37 + 11) & 0xFF)
	}

	tmpPath := filepath.Join(t.TempDir(), "bounce.delta")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatalf("os.OpenFile(%q): %v", tmpPath, err)
	}
	t.Cleanup(func() { _ = f.Close() })

	if err := writeDeltaRange(f, unaligned[:4096], 0, true); err != nil {
		t.Fatalf("writeDeltaRange 4K unaligned: %v", err)
	}
	got4KBacking := make([]byte, 4096+7)
	got4K := got4KBacking[3 : 3+4096]
	if err := readDeltaRange(f, got4K, 0, true); err != nil {
		t.Fatalf("readDeltaRange 4K unaligned: %v", err)
	}
	if !bytes.Equal(got4K, unaligned[:4096]) {
		t.Errorf("4K bounce round-trip content mismatch")
	}

	if err := writeDeltaRange(f, unaligned, 4096, true); err != nil {
		t.Fatalf("writeDeltaRange >1MiB unaligned: %v", err)
	}
	gotBigBacking := make([]byte, len(unaligned)+19)
	gotBig := gotBigBacking[5 : 5+len(unaligned)]
	if err := readDeltaRange(f, gotBig, 4096, true); err != nil {
		t.Fatalf("readDeltaRange >1MiB unaligned: %v", err)
	}
	if !bytes.Equal(gotBig, unaligned) {
		t.Errorf(">1MiB bounce round-trip content mismatch")
	}
}

func TestCoWDeviceSlotCoalescingAndFlushFrozen(t *testing.T) {
	_, img := makeInternalBaseImage(t)
	dev := newInternalCoWDevice(t, img, t.TempDir(), "coalesce-dev", false)

	const nBlocks = 16
	payload := allocAligned4K(nBlocks * 4096)
	for b := range nBlocks {
		for i := range 4096 {
			payload[b*4096+i] = byte(b + 1)
		}
	}
	if _, err := dev.WriteAt(payload, 100*4096); err != nil {
		t.Fatalf("WriteAt contiguous: %v", err)
	}
	for b := range nBlocks {
		gotSlot := dev.active.slots[uint64(100+b)]
		if gotSlot != int64(b) {
			t.Errorf("active.slots[%d] = %d, want %d", 100+b, gotSlot, b)
		}
	}

	got := allocAligned4K(nBlocks * 4096)
	if _, err := dev.ReadAt(got, 100*4096); err != nil {
		t.Fatalf("ReadAt contiguous: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("contiguous ReadAt content mismatch")
	}

	snap, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if _, err := dev.WriteAt(bytes.Repeat([]byte{0xC0}, 4096), 210*4096); err != nil {
		t.Fatalf("WriteAt active after snapshot: %v", err)
	}
	if len(dev.frozen) != 1 || dev.frozen[0].file == nil || dev.active.file == nil {
		t.Fatalf("frozen len = %d, expected non-nil frozen and active backing files", len(dev.frozen))
	}
	if err := dev.Flush(); err != nil {
		t.Fatalf("Flush with active + frozen: %v", err)
	}
	if err := dev.CommitSnapshot(snap); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
}

func TestCommitSnapshotAdoptAndBatchMerge(t *testing.T) {
	_, img := makeInternalBaseImage(t)
	const bs = 4096
	dev := newInternalCoWDevice(t, img, t.TempDir(), "adopt-merge", false)

	makeBlock := func(tag byte, idx uint64) []byte {
		b := bytes.Repeat([]byte{tag}, bs)
		binary.LittleEndian.PutUint64(b[0:8], idx)
		return b
	}
	assertBlock := func(lba uint64, want []byte) {
		t.Helper()
		got := make([]byte, bs)
		if _, err := dev.ReadAt(got, int64(lba*bs)); err != nil {
			t.Fatalf("ReadAt lba %d: %v", lba, err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("lba %d content mismatch: got[0..8]=%x, want %x", lba, got[:8], want[:8])
		}
	}

	const baseLBA uint64 = 6000
	for i := range uint64(300) {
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
	if len(dev.committed) != 1 || dev.committed[0] != origTarget {
		t.Errorf("dev.committed = %v, want single adopted %p", dev.committed, origTarget)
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
		t.Fatalf("CommitSnapshot 3: %v", err)
	}

	zeros := make([]byte, bs)
	for i := range uint64(620) {
		switch {
		case i == 12:
			assertBlock(baseLBA+i, makeBlock(0x34, 12))
		case i >= 10 && i < 15:
			assertBlock(baseLBA+i, zeros)
		case i >= 100 && i < 150:
			assertBlock(baseLBA+i, makeBlock(0x33, i))
		case i >= 50 && i < 100:
			assertBlock(baseLBA+i, makeBlock(0x22, i))
		case i < 300:
			assertBlock(baseLBA+i, makeBlock(0x11, i))
		default:
			assertBlock(baseLBA+i, makeBlock(0x23, i))
		}
	}

	for round := range maxCommittedSegments + 4 {
		lba := baseLBA + uint64(round%20)
		if _, err := dev.WriteAt(makeBlock(byte(0x40+round), uint64(round)), int64(lba*bs)); err != nil {
			t.Fatalf("WriteAt compact round %d: %v", round, err)
		}
		snap, err := dev.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot compact round %d: %v", round, err)
		}
		if err := dev.CommitSnapshot(snap); err != nil {
			t.Fatalf("CommitSnapshot compact round %d: %v", round, err)
		}
		if len(dev.committed) > maxCommittedSegments {
			t.Errorf("round %d: len(dev.committed) = %d, exceeds cap %d", round, len(dev.committed), maxCommittedSegments)
		}
	}
}

func TestIOStatsAccountingAndNilSafety(t *testing.T) {
	t.Run("nil-receiver", func(t *testing.T) {
		var nilStats *ioStats
		nilStats.addDeltaHit()
		nilStats.addMetaCacheHit()
		nilStats.addObjectStoreMiss(3)
		nilStats.addCoWFault()
		nilStats.addReadError()
		nilStats.recordRead(4096, nil, time.Millisecond)
		nilStats.recordWrite(4096, nil, time.Millisecond)
		if got := nilStats.snapshot(); got != (IOStats{}) {
			t.Errorf("nilStats.snapshot() = %+v, want zero value", got)
		}
		var nilCache *ImageCache
		if got := nilCache.IOStats(); got != (IOStats{}) {
			t.Errorf("nilCache.IOStats() = %+v, want zero value", got)
		}
	})

	t.Run("unit-recording", func(t *testing.T) {
		var s ioStats
		s.addDeltaHit()
		s.addMetaCacheHit()
		s.addObjectStoreMiss(2)
		s.addObjectStoreMiss(0)
		s.addCoWFault()
		s.addReadError()
		s.recordRead(100, nil, time.Millisecond)
		s.recordRead(50, io.EOF, time.Millisecond)
		s.recordRead(10, errors.New("boom"), time.Millisecond)
		s.recordWrite(200, nil, time.Millisecond)
		s.recordWrite(20, errors.New("boom"), time.Millisecond)

		got := s.snapshot()
		if got.ReadDeltaHitOps != 1 {
			t.Errorf("ReadDeltaHitOps = %d, want 1", got.ReadDeltaHitOps)
		}
		if got.ReadMetaCacheHitOps != 1 {
			t.Errorf("ReadMetaCacheHitOps = %d, want 1", got.ReadMetaCacheHitOps)
		}
		if got.ReadObjectStoreMissOps != 2 {
			t.Errorf("ReadObjectStoreMissOps = %d, want 2", got.ReadObjectStoreMissOps)
		}
		if got.ReadBytes != 160 {
			t.Errorf("ReadBytes = %d, want 160", got.ReadBytes)
		}
		if got.ReadErrors != 2 {
			t.Errorf("ReadErrors = %d, want 2", got.ReadErrors)
		}
		if got.ReadDuration.Count != 2 {
			t.Errorf("ReadDuration.Count = %d, want 2", got.ReadDuration.Count)
		}
		if got.WriteOps != 1 {
			t.Errorf("WriteOps = %d, want 1", got.WriteOps)
		}
		if got.WriteBytes != 220 {
			t.Errorf("WriteBytes = %d, want 220", got.WriteBytes)
		}
		if got.WriteErrors != 1 {
			t.Errorf("WriteErrors = %d, want 1", got.WriteErrors)
		}
		if got.CoWFaults != 1 {
			t.Errorf("CoWFaults = %d, want 1", got.CoWFaults)
		}
		if got.WriteDuration.Count != 1 {
			t.Errorf("WriteDuration.Count = %d, want 1", got.WriteDuration.Count)
		}
	})

	t.Run("cow-integration", func(t *testing.T) {
		ic, img := makeInternalBaseImage(t)
		dev := newInternalCoWDevice(t, img, t.TempDir(), "stats-dev", false)

		if _, err := dev.WriteAt(bytes.Repeat([]byte{0x55}, 4096), 40*4096); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		buf := make([]byte, 4096)
		if _, err := dev.ReadAt(buf, 40*4096); err != nil {
			t.Fatalf("ReadAt delta: %v", err)
		}
		if _, err := dev.ReadAt(buf, 0); err != nil {
			t.Fatalf("ReadAt meta: %v", err)
		}
		if _, err := dev.ReadAt(buf, -1); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("ReadAt(-1) err = %v, want %v", err, ErrOutOfRange)
		}

		got := ic.IOStats()
		if got.WriteOps != 1 || got.WriteBytes != 4096 || got.CoWFaults != 1 {
			t.Errorf("write stats = (ops=%d bytes=%d faults=%d), want (1, 4096, 1)", got.WriteOps, got.WriteBytes, got.CoWFaults)
		}
		if got.ReadDeltaHitOps != 1 || got.ReadMetaCacheHitOps != 1 || got.ReadErrors != 1 {
			t.Errorf("read stats = (delta=%d meta=%d errs=%d), want (1, 1, 1)", got.ReadDeltaHitOps, got.ReadMetaCacheHitOps, got.ReadErrors)
		}
	})
}
