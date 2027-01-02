package env

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sort"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
)

const (
	memPageSize      = 4096
	memFlushMaxBytes = 4 << 20
)

var zeroMemPage [memPageSize]byte

type SnapshotRequest struct {
	BaseImage *Image
	Platform  layer.Platform
	VCPU      int
	MemoryMB  int
	Runtime   layer.RuntimeConfig
}

type DiskDeltaRange struct {
	StartLBA   uint64
	BlockCount uint64
	Zeroed     bool
}

type SnapshotResult struct {
	KernelID      string
	VMStatePath   string
	MemPath       string
	DiskDeltaPath string
	DiskDeltaRuns []DiskDeltaRange
	Cleanup       func() error
}

type SnapshotCapturer interface {
	Capture(ctx context.Context, req SnapshotRequest) (SnapshotResult, error)
}

type PublishSnapshotRequest struct {
	SourceEnvName    string
	SourceEnvVersion string
	Platform         layer.Platform
	TargetEnvName    string
	TargetVersion    string
	Snapshot         SnapshotResult
}

type SnapshotExtent struct {
	Offset       int64                 `json:"offset"`
	Length       int64                 `json:"length"`
	Key          objectstore.ObjectKey `json:"key"`
	ObjectOffset int64                 `json:"object_offset"`
}

type DiskDeltaRun struct {
	StartLBA     uint64                `json:"start_lba"`
	BlockCount   uint64                `json:"block_count"`
	Zeroed       bool                  `json:"zeroed,omitempty"`
	Key          objectstore.ObjectKey `json:"key,omitempty"`
	ObjectOffset int64                 `json:"object_offset,omitempty"`
}

type GoldenSnapshotInfo struct {
	KernelID       string
	VMStateBytes   int64
	MemSizeBytes   int64
	MemStoredBytes int64
	DiskDeltaBytes int64
}

type GoldenSnapshot struct {
	Version        Version
	Image          *Image
	VMStateExtents []objectstore.Extent
	MemExtents     []SnapshotExtent
	objects        *objectstore.Store
}

func (g *GoldenSnapshot) ReadVMState(ctx context.Context) ([]byte, error) {
	return readObjectExtents(ctx, g.objects, g.VMStateExtents)
}

func (g *GoldenSnapshot) ReadMemPage(ctx context.Context, dst []byte, off int64) (bool, error) {
	end := off + int64(len(dst))
	idx := sort.Search(len(g.MemExtents), func(i int) bool {
		return g.MemExtents[i].Offset+g.MemExtents[i].Length > off
	})
	if idx >= len(g.MemExtents) || g.MemExtents[idx].Offset >= end {
		return false, nil
	}
	var covered int64
	for i := idx; i < len(g.MemExtents); i++ {
		ext := g.MemExtents[i]
		if ext.Offset >= end {
			break
		}
		ovStart := max(off, ext.Offset)
		ovEnd := min(end, ext.Offset+ext.Length)
		dstStart := ovStart - off
		dstEnd := ovEnd - off
		if dstStart > covered {
			clear(dst[covered:dstStart])
		}
		if _, err := objectstore.ReadExact(ctx, g.objects, ext.Key, dst[dstStart:dstEnd], ext.ObjectOffset+(ovStart-ext.Offset)); err != nil {
			return false, err
		}
		covered = dstEnd
	}
	if covered < int64(len(dst)) {
		clear(dst[covered:])
	}
	return true, nil
}

type persistedSnapshot struct {
	kernelID       string
	vmStateExtents []objectstore.Extent
	vmStateBytes   int64
	memExtents     []SnapshotExtent
	memSizeBytes   int64
	memStoredBytes int64
	diskDeltaRuns  []DiskDeltaRun
	diskDeltaBytes int64
}

func persistSnapshotArtifacts(
	ctx context.Context,
	objects *objectstore.Store,
	res SnapshotResult,
	blockSize uint32,
) (persistedSnapshot, []objectstore.Extent, error) {
	var putExtents []objectstore.Extent
	out := persistedSnapshot{kernelID: res.KernelID}

	vmFile, err := os.Open(res.VMStatePath)
	if err != nil {
		return persistedSnapshot{}, nil, fmt.Errorf("env: open vmstate: %w", err)
	}
	vmExts, err := objects.Put(ctx, vmFile)
	_ = vmFile.Close()
	if err != nil {
		return persistedSnapshot{}, putExtents, fmt.Errorf("env: put vmstate: %w", err)
	}
	putExtents = append(putExtents, vmExts...)
	out.vmStateExtents = vmExts
	for _, ext := range vmExts {
		out.vmStateBytes += ext.Length
	}

	memFile, err := os.Open(res.MemPath)
	if err != nil {
		return persistedSnapshot{}, putExtents, fmt.Errorf("env: open mem snapshot: %w", err)
	}
	memExts, memPut, memTotal, memStored, err := putSparseMem(ctx, objects, memFile)
	_ = memFile.Close()
	putExtents = append(putExtents, memPut...)
	if err != nil {
		return persistedSnapshot{}, putExtents, fmt.Errorf("env: put mem snapshot: %w", err)
	}
	out.memExtents = memExts
	out.memSizeBytes = memTotal
	out.memStoredBytes = memStored

	var expectedDirtyBytes int64
	for _, r := range res.DiskDeltaRuns {
		if !r.Zeroed {
			expectedDirtyBytes += int64(r.BlockCount) * int64(blockSize)
		}
	}
	var deltaPut []objectstore.Extent
	if expectedDirtyBytes > 0 {
		df, err := os.Open(res.DiskDeltaPath)
		if err != nil {
			return persistedSnapshot{}, putExtents, fmt.Errorf("env: open disk delta: %w", err)
		}
		deltaPut, err = objects.Put(ctx, df)
		_ = df.Close()
		if err != nil {
			return persistedSnapshot{}, putExtents, fmt.Errorf("env: put disk delta: %w", err)
		}
		putExtents = append(putExtents, deltaPut...)
	}

	deltaRuns, err := mapDiskDeltaRuns(res.DiskDeltaRuns, deltaPut, blockSize)
	if err != nil {
		return persistedSnapshot{}, putExtents, err
	}
	out.diskDeltaRuns = deltaRuns
	out.diskDeltaBytes = expectedDirtyBytes
	return out, putExtents, nil
}

func putSparseMem(
	ctx context.Context,
	objects *objectstore.Store,
	r io.Reader,
) ([]SnapshotExtent, []objectstore.Extent, int64, int64, error) {
	memExtents := []SnapshotExtent{}
	var (
		putExtents []objectstore.Extent
		runBuf     bytes.Buffer
		runStart   int64
		total      int64
		stored     int64
		page       [memPageSize]byte
	)

	flush := func() error {
		if runBuf.Len() == 0 {
			return nil
		}
		exts, err := objects.Put(ctx, bytes.NewReader(runBuf.Bytes()))
		if err != nil {
			return err
		}
		putExtents = append(putExtents, exts...)
		off := runStart
		for _, ext := range exts {
			memExtents = append(memExtents, SnapshotExtent{
				Offset:       off,
				Length:       ext.Length,
				Key:          ext.Key,
				ObjectOffset: ext.Offset,
			})
			off += ext.Length
			stored += ext.Length
		}
		runBuf.Reset()
		return nil
	}

	for {
		n, err := io.ReadFull(r, page[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, putExtents, 0, 0, fmt.Errorf("%w: mem snapshot size %d not page-aligned", ErrInvalidInput, total+int64(n))
		}
		if err != nil {
			return nil, putExtents, 0, 0, err
		}
		if bytes.Equal(page[:], zeroMemPage[:]) {
			if err := flush(); err != nil {
				return nil, putExtents, 0, 0, err
			}
		} else {
			if runBuf.Len() == 0 {
				runStart = total
			}
			runBuf.Write(page[:])
			if runBuf.Len() >= memFlushMaxBytes {
				if err := flush(); err != nil {
					return nil, putExtents, 0, 0, err
				}
			}
		}
		total += int64(n)
	}
	if err := flush(); err != nil {
		return nil, putExtents, 0, 0, err
	}
	return memExtents, putExtents, total, stored, nil
}

func mapDiskDeltaRuns(ranges []DiskDeltaRange, rawExtents []objectstore.Extent, blockSize uint32) ([]DiskDeltaRun, error) {
	blkBytes := int64(blockSize)
	extIdx := 0
	var extConsumed int64
	out := make([]DiskDeltaRun, 0, len(ranges))

	for _, r := range ranges {
		if r.Zeroed {
			out = append(out, DiskDeltaRun{
				StartLBA:   r.StartLBA,
				BlockCount: r.BlockCount,
				Zeroed:     true,
			})
			continue
		}
		lba := r.StartLBA
		remBlocks := r.BlockCount
		for remBlocks > 0 {
			if extIdx >= len(rawExtents) {
				return nil, fmt.Errorf("%w: disk delta stream truncated", ErrIntegrityMismatch)
			}
			ext := rawExtents[extIdx]
			availBytes := ext.Length - extConsumed
			if availBytes%blkBytes != 0 {
				return nil, fmt.Errorf("%w: disk delta object size %d not block-aligned", ErrIntegrityMismatch, ext.Length)
			}
			takeBlocks := min(remBlocks, uint64(availBytes/blkBytes))
			out = append(out, DiskDeltaRun{
				StartLBA:     lba,
				BlockCount:   takeBlocks,
				Key:          ext.Key,
				ObjectOffset: ext.Offset + extConsumed,
			})
			lba += takeBlocks
			remBlocks -= takeBlocks
			extConsumed += int64(takeBlocks) * blkBytes
			if extConsumed == ext.Length {
				extIdx++
				extConsumed = 0
			}
		}
	}
	if extIdx != len(rawExtents) || extConsumed != 0 {
		return nil, fmt.Errorf("%w: disk delta stream has trailing bytes", ErrIntegrityMismatch)
	}
	return out, nil
}

func mergeDiskDeltaRuns(base, overlay []DiskDeltaRun) []DiskDeltaRun {
	out := make([]DiskDeltaRun, 0, len(base)+len(overlay))
	i, j := 0, 0
	var bOff uint64
	for i < len(base) && j < len(overlay) {
		bStart := base[i].StartLBA + bOff
		bEnd := base[i].StartLBA + base[i].BlockCount
		o := overlay[j]
		oStart, oEnd := o.StartLBA, o.StartLBA+o.BlockCount

		if bEnd <= oStart {
			out = append(out, sliceDiskDeltaRun(base[i], bOff, bEnd-bStart))
			i++
			bOff = 0
			continue
		}
		if oEnd <= bStart {
			out = append(out, o)
			j++
			continue
		}
		if bStart < oStart {
			out = append(out, sliceDiskDeltaRun(base[i], bOff, oStart-bStart))
		}
		if bEnd <= oEnd {
			i++
			bOff = 0
		} else {
			out = append(out, o)
			bOff = oEnd - base[i].StartLBA
			j++
		}
	}
	for ; i < len(base); i++ {
		out = append(out, sliceDiskDeltaRun(base[i], bOff, base[i].BlockCount-bOff))
		bOff = 0
	}
	return append(out, overlay[j:]...)
}

func sliceDiskDeltaRun(r DiskDeltaRun, skipBlocks, count uint64) DiskDeltaRun {
	out := DiskDeltaRun{
		StartLBA:   r.StartLBA + skipBlocks,
		BlockCount: count,
		Zeroed:     r.Zeroed,
		Key:        r.Key,
	}
	if !r.Zeroed {
		out.ObjectOffset = r.ObjectOffset + int64(skipBlocks)*int64(ext4meta.BlockSize)
	}
	return out
}

func unmarshalIntegrityJSON[T any](raw []byte, label string) (T, error) {
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, fmt.Errorf("%w: unmarshal %s: %w", ErrIntegrityMismatch, label, err)
	}
	return out, nil
}

func collectVersionObjectKeys(
	ext4Meta []objectstore.Extent,
	vmState []objectstore.Extent,
	mem []SnapshotExtent,
	delta []DiskDeltaRun,
) []string {
	seen := make(map[string]struct{}, len(ext4Meta)+len(vmState)+len(mem)+len(delta))
	add := func(key objectstore.ObjectKey) {
		if key == "" {
			return
		}
		seen[string(key)] = struct{}{}
	}
	for _, ext := range ext4Meta {
		add(ext.Key)
	}
	for _, ext := range vmState {
		add(ext.Key)
	}
	for _, ext := range mem {
		add(ext.Key)
	}
	for _, run := range delta {
		add(run.Key)
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
