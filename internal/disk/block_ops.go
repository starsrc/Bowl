package disk

import (
	"context"
	"fmt"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

func (d *DiskStore) Kind() DiskKind {
	return d.DiskMeta().Kind
}

func (d *DiskStore) VirtualSizeBytes() uint64 {
	return d.DiskMeta().VirtualSizeBytes
}

func (d *DiskStore) requireWorkspace(op string) error {
	if d.Kind() != KindWorkspace {
		return fmt.Errorf("%w: %w: %s is not supported on rootfs disks", ErrDiskKindMismatch, ErrNotSupported, op)
	}
	return nil
}

func (d *DiskStore) requireRootFS(op string) error {
	if d.Kind() != KindRootFS {
		return fmt.Errorf("%w: %w: %s is only supported on rootfs disks", ErrDiskKindMismatch, ErrNotSupported, op)
	}
	return nil
}

func rootFSShardObjID(byteOffset uint64) uint64 {
	return (byteOffset >> RootFSShardShift) + 1
}

func rootFSShardIntraOffset(byteOffset uint64) uint64 {
	return byteOffset & (RootFSShardSize - 1)
}

type rootFSShardSegment struct {
	objID      uint64
	intraStart uint64
	intraEnd   uint64
	data       []byte
}

func splitRootFSShardSegments(offset, length uint64, data []byte) []rootFSShardSegment {
	if length == 0 {
		return nil
	}
	end := offset + length
	segs := make([]rootFSShardSegment, 0, int((length+RootFSShardSize-1)/RootFSShardSize)+1)
	var dataOff uint64
	for pos := offset; pos < end; {
		objID := rootFSShardObjID(pos)
		intraStart := rootFSShardIntraOffset(pos)
		segLen := min(end-pos, RootFSShardSize-intraStart)
		var slice []byte
		if data != nil {
			slice = data[dataOff : dataOff+segLen]
		}
		segs = append(segs, rootFSShardSegment{
			objID:      objID,
			intraStart: intraStart,
			intraEnd:   intraStart + segLen,
			data:       slice,
		})
		pos += segLen
		dataOff += segLen
	}
	return segs
}

func (d *DiskStore) validateRootFSBlockRange(offset, length uint64) error {
	if offset%RootFSSectorSize != 0 || length%RootFSSectorSize != 0 {
		return ErrInvalid
	}
	virtSize := d.VirtualSizeBytes()
	if offset > virtSize || length > virtSize-offset {
		return ErrInvalid
	}
	return nil
}

func (d *DiskStore) ReadBlock(ctx context.Context, branch string, offset uint64, dst []byte) (int, error) {
	if d.closing.Load() {
		return 0, ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if err := d.requireRootFS("ReadBlock"); err != nil {
		return 0, err
	}
	if err := validateBranchName(branch); err != nil {
		return 0, err
	}
	if err := d.validateRootFSBlockRange(offset, uint64(len(dst))); err != nil {
		return 0, err
	}

	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	bm, err := readBranchMeta(snap, d.keys, branch)
	if err != nil {
		return 0, err
	}
	if len(dst) == 0 {
		return 0, nil
	}

	clear(dst)
	var cursor branchLayerCursor
	d.initBranchCursor(&cursor, snap, bm, snapGen)

	segs := splitRootFSShardSegments(offset, uint64(len(dst)), dst)
	for _, seg := range segs {
		gaps := []logicalGap{{start: seg.intraStart, end: seg.intraEnd}}
		for idx := 0; len(gaps) > 0; idx++ {
			layerID, ok, layerErr := cursor.nextLayerAt(idx)
			if layerErr != nil {
				return 0, layerErr
			}
			if !ok {
				break
			}
			gaps, err = readExtentsFromLayerInto(snap, d.keys, d.packs, layerID, seg.objID, seg.intraStart, seg.data, gaps)
			if err != nil {
				return 0, err
			}
		}
	}
	return len(dst), nil
}

func (d *DiskStore) WriteBlock(ctx context.Context, branch string, offset uint64, data []byte) (int, error) {
	if d.closing.Load() {
		return 0, ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if err := d.requireRootFS("WriteBlock"); err != nil {
		return 0, err
	}
	if err := validateBranchName(branch); err != nil {
		return 0, err
	}
	if err := d.validateRootFSBlockRange(offset, uint64(len(data))); err != nil {
		return 0, err
	}
	if len(data) == 0 {
		if err := d.execBranchWrite(ctx, branch, func(_ *pebble.Batch, _ *opQuotaTracker, _ BranchMeta, _ *branchLayerCursor) error {
			return nil
		}); err != nil {
			return 0, err
		}
		return 0, nil
	}

	maxChunk := d.packs.maxExtentChunkSize()
	segs := splitRootFSShardSegments(offset, uint64(len(data)), data)
	segChunkCounts := make([]int, len(segs))
	allChunks := make([][]byte, 0, len(segs))
	for i, seg := range segs {
		chunks := splitDataChunks(seg.data, maxChunk)
		segChunkCounts[i] = len(chunks)
		allChunks = append(allChunks, chunks...)
	}

	err := d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, _ *branchLayerCursor) error {
		dk := d.keys
		work := bm.WorkDeltaID

		var overwrittenWork uint64
		for _, seg := range segs {
			ov, ovErr := computeWorkLayerOverwriteBytes(batch, dk, work, seg.objID, seg.intraStart, seg.intraEnd)
			if ovErr != nil {
				return ovErr
			}
			overwrittenWork += ov
		}

		netDelta := int64(len(data)) - int64(overwrittenWork)
		if netDelta > 0 {
			if resErr := quota.reserve(uint64(netDelta)); resErr != nil {
				return resErr
			}
		}

		newVals, appErr := d.packs.AppendWork(ctx, work, allChunks)
		if appErr != nil {
			return appErr
		}

		var totalWorkOwnedDelta int64
		valIdx := 0
		for i, seg := range segs {
			cnt := segChunkCounts[i]
			segVals := newVals[valIdx : valIdx+cnt]
			valIdx += cnt
			delta, extErr := applyWorkExtents(batch, dk, work, seg.objID, seg.intraStart, segVals, maxChunk)
			if extErr != nil {
				return extErr
			}
			totalWorkOwnedDelta += delta
		}

		if totalWorkOwnedDelta != 0 {
			bm.WorkOwnedBytes = applySignedDelta(bm.WorkOwnedBytes, totalWorkOwnedDelta)
		}
		bm.UpdatedAt = d.now().UnixNano()
		if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
			return setErr
		}
		if totalWorkOwnedDelta < 0 {
			quota.release(uint64(-totalWorkOwnedDelta))
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return len(data), nil
}

func (d *DiskStore) punchRootFSBlockRange(ctx context.Context, op, branch string, offset, length uint64) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := d.requireRootFS(op); err != nil {
		return err
	}
	if err := validateBranchName(branch); err != nil {
		return err
	}
	if length == 0 || length > RootFSMaxDiscardBytes {
		return ErrInvalid
	}
	if err := d.validateRootFSBlockRange(offset, length); err != nil {
		return err
	}

	segs := splitRootFSShardSegments(offset, length, nil)
	return d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, _ *branchLayerCursor) error {
		dk := d.keys
		work := bm.WorkDeltaID

		var totalFreed uint64
		for _, seg := range segs {
			freed, punchErr := punchWorkRangeWithHole(batch, dk, work, seg.objID, seg.intraStart, seg.intraEnd)
			if punchErr != nil {
				return punchErr
			}
			totalFreed += freed
		}

		bm.WorkOwnedBytes = saturatingSub(bm.WorkOwnedBytes, totalFreed)
		bm.UpdatedAt = d.now().UnixNano()
		if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
			return setErr
		}
		if totalFreed > 0 {
			quota.release(totalFreed)
		}
		return nil
	})
}

func (d *DiskStore) DiscardBlock(ctx context.Context, branch string, offset, length uint64) error {
	return d.punchRootFSBlockRange(ctx, "DiscardBlock", branch, offset, length)
}

func (d *DiskStore) WriteZeroesBlock(ctx context.Context, branch string, offset, length uint64) error {
	return d.punchRootFSBlockRange(ctx, "WriteZeroesBlock", branch, offset, length)
}

func (d *DiskStore) FlushBlock(ctx context.Context, branch string) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := d.requireRootFS("FlushBlock"); err != nil {
		return err
	}
	if err := validateBranchName(branch); err != nil {
		return err
	}

	snap := d.db.NewSnapshot()
	bm, err := readBranchMeta(snap, d.keys, branch)
	closeErr := snap.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if epoch := writerEpochFromContext(ctx); epoch != 0 && epoch != bm.WriterEpoch {
		return ErrStaleEpoch
	}
	return d.Sync(ctx)
}

func (n *NodeStore) ReadBlock(ctx context.Context, diskID uuid.UUID, branch string, offset uint64, dst []byte) (int, error) {
	var readN int
	err := n.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		var rErr error
		readN, rErr = ds.ReadBlock(ctx, branch, offset, dst)
		return rErr
	})
	return readN, err
}

func (n *NodeStore) WriteBlock(ctx context.Context, diskID uuid.UUID, branch string, offset uint64, data []byte) (int, error) {
	var written int
	err := n.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		var wErr error
		written, wErr = ds.WriteBlock(ctx, branch, offset, data)
		return wErr
	})
	return written, err
}

func (n *NodeStore) DiscardBlock(ctx context.Context, diskID uuid.UUID, branch string, offset, length uint64) error {
	return n.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		return ds.DiscardBlock(ctx, branch, offset, length)
	})
}

func (n *NodeStore) WriteZeroesBlock(ctx context.Context, diskID uuid.UUID, branch string, offset, length uint64) error {
	return n.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		return ds.WriteZeroesBlock(ctx, branch, offset, length)
	})
}

func (n *NodeStore) FlushBlock(ctx context.Context, diskID uuid.UUID, branch string) error {
	return n.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		return ds.FlushBlock(ctx, branch)
	})
}
