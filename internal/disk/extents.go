package disk

import (
	"context"
	"errors"
	"math"
	"slices"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

const commitPurifyPromotePercent = 95

type logicalGap struct {
	start uint64
	end   uint64
}

func decodeExtentKV(dk diskKeys, rawKey, rawVal []byte) (Extent, error) {
	_, _, logicalEnd, keyErr := dk.DecodeLayerExtentKey(rawKey)
	if keyErr != nil {
		return Extent{}, keyErr
	}
	ev, valErr := DecodeExtentVal(rawVal)
	if valErr != nil {
		return Extent{}, valErr
	}
	if uint64(ev.Length) > logicalEnd {
		return Extent{}, ErrInvalidValue
	}
	return Extent{
		LogicalStart: logicalEnd - uint64(ev.Length),
		LogicalEnd:   logicalEnd,
		Val:          ev,
	}, nil
}

func readExtentsFromLayerInto(
	r pebbleReader,
	dk diskKeys,
	packs *PackStore,
	layerID uuid.UUID,
	ino uint64,
	readStart uint64,
	out []byte,
	gaps []logicalGap,
) ([]logicalGap, error) {
	if len(gaps) == 0 {
		return nil, nil
	}
	prefix := dk.LayerExtentPrefix(layerID, ino)
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	var nextGaps []logicalGap
	for _, g := range gaps {
		cur := g.start
		valid := iter.SeekPrefixGE(dk.LayerExtentKey(layerID, ino, cur+1))
		for valid {
			val, valErr := iter.ValueAndErr()
			if valErr != nil {
				return nil, valErr
			}
			ext, decErr := decodeExtentKV(dk, iter.Key(), val)
			if decErr != nil {
				return nil, decErr
			}
			if ext.LogicalStart >= g.end {
				break
			}
			if ext.LogicalStart > cur {
				nextGaps = append(nextGaps, logicalGap{start: cur, end: ext.LogicalStart})
			}
			ovStart := max(cur, ext.LogicalStart)
			ovEnd := min(g.end, ext.LogicalEnd)
			if ext.Val.Tag == TagData {
				physOff := ext.Val.PackOff + uint32(ovStart-ext.LogicalStart)
				dstSlice := out[ovStart-readStart : ovEnd-readStart]
				if readErr := packs.ReadAt(ext.Val.PackID, physOff, dstSlice); readErr != nil {
					return nil, readErr
				}
			}
			cur = ovEnd
			if cur >= g.end {
				break
			}
			valid = iter.Next()
		}
		if cur < g.end {
			nextGaps = append(nextGaps, logicalGap{start: cur, end: g.end})
		}
	}
	return nextGaps, nil
}

func resolveEffectiveExtents(r pebbleReader, dk diskKeys, layers []uuid.UUID, ino, fileSize uint64) ([]Extent, error) {
	if fileSize == 0 || len(layers) == 0 {
		return nil, nil
	}
	gaps := []logicalGap{{start: 0, end: fileSize}}
	var resolved []Extent

	for _, layerID := range layers {
		if len(gaps) == 0 {
			break
		}
		prefix := dk.LayerExtentPrefix(layerID, ino)
		iter, err := r.NewIter(&pebble.IterOptions{
			LowerBound: prefix,
			UpperBound: PrefixUpperBound(prefix),
		})
		if err != nil {
			return nil, err
		}

		var nextGaps []logicalGap
		for _, g := range gaps {
			cur := g.start
			valid := iter.SeekPrefixGE(dk.LayerExtentKey(layerID, ino, cur+1))
			for valid {
				val, valErr := iter.ValueAndErr()
				if valErr != nil {
					_ = iter.Close()
					return nil, valErr
				}
				ext, decErr := decodeExtentKV(dk, iter.Key(), val)
				if decErr != nil {
					_ = iter.Close()
					return nil, decErr
				}
				if ext.LogicalStart >= g.end {
					break
				}
				if ext.LogicalStart > cur {
					nextGaps = append(nextGaps, logicalGap{start: cur, end: ext.LogicalStart})
				}
				ovStart := max(cur, ext.LogicalStart)
				ovEnd := min(g.end, ext.LogicalEnd)
				if ext.Val.Tag == TagData {
					resolved = append(resolved, Extent{
						LogicalStart: ovStart,
						LogicalEnd:   ovEnd,
						Val: ExtentVal{
							Tag:     TagData,
							PackID:  ext.Val.PackID,
							PackOff: ext.Val.PackOff + uint32(ovStart-ext.LogicalStart),
							Length:  uint32(ovEnd - ovStart),
						},
					})
				}
				cur = ovEnd
				if cur >= g.end {
					break
				}
				valid = iter.Next()
			}
			if cur < g.end {
				nextGaps = append(nextGaps, logicalGap{start: cur, end: g.end})
			}
		}
		if closeErr := iter.Close(); closeErr != nil {
			return nil, closeErr
		}
		gaps = nextGaps
	}

	slices.SortFunc(resolved, func(a, b Extent) int {
		if a.LogicalStart < b.LogicalStart {
			return -1
		}
		if a.LogicalStart > b.LogicalStart {
			return 1
		}
		return 0
	})
	return resolved, nil
}

func collectOverlappingWorkExtents(r pebbleReader, dk diskKeys, workDeltaID uuid.UUID, ino, rangeStart, rangeEnd uint64) ([]Extent, error) {
	if rangeStart >= rangeEnd {
		return nil, nil
	}
	prefix := dk.LayerExtentPrefix(workDeltaID, ino)
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	var out []Extent
	for valid := iter.SeekPrefixGE(dk.LayerExtentKey(workDeltaID, ino, rangeStart+1)); valid; valid = iter.Next() {
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			return nil, valErr
		}
		ext, decErr := decodeExtentKV(dk, iter.Key(), val)
		if decErr != nil {
			return nil, decErr
		}
		if ext.LogicalStart >= rangeEnd {
			break
		}
		out = append(out, ext)
	}
	return out, nil
}

func computeWorkLayerOverwriteBytes(r pebbleReader, dk diskKeys, workDeltaID uuid.UUID, ino, rangeStart, rangeEnd uint64) (uint64, error) {
	overlapping, err := collectOverlappingWorkExtents(r, dk, workDeltaID, ino, rangeStart, rangeEnd)
	if err != nil {
		return 0, err
	}
	var overwritten uint64
	for _, ext := range overlapping {
		if ext.Val.Tag != TagData {
			continue
		}
		ovStart := max(ext.LogicalStart, rangeStart)
		ovEnd := min(ext.LogicalEnd, rangeEnd)
		if ovEnd > ovStart {
			overwritten += ovEnd - ovStart
		}
	}
	return overwritten, nil
}

func readWorkExtentAtEnd(r pebbleReader, dk diskKeys, workDeltaID uuid.UUID, ino, logicalEnd uint64) (Extent, bool, error) {
	val, closer, err := r.Get(dk.LayerExtentKey(workDeltaID, ino, logicalEnd))
	if errors.Is(err, pebble.ErrNotFound) {
		return Extent{}, false, nil
	}
	if err != nil {
		return Extent{}, false, err
	}
	ev, decErr := DecodeExtentVal(val)
	closeErr := closer.Close()
	if decErr != nil || closeErr != nil {
		return Extent{}, false, errors.Join(decErr, closeErr)
	}
	if uint64(ev.Length) > logicalEnd {
		return Extent{}, false, ErrInvalidValue
	}
	return Extent{
		LogicalStart: logicalEnd - uint64(ev.Length),
		LogicalEnd:   logicalEnd,
		Val:          ev,
	}, true, nil
}

func applyWorkExtents(
	batch *pebble.Batch,
	dk diskKeys,
	workDeltaID uuid.UUID,
	ino uint64,
	startOff uint64,
	newVals []ExtentVal,
	maxCoalesce uint32,
) (int64, error) {
	if len(newVals) == 0 {
		return 0, nil
	}
	var totalWritten uint64
	for _, v := range newVals {
		totalWritten += uint64(v.Length)
	}
	endOff := startOff + totalWritten

	overlapping, err := collectOverlappingWorkExtents(batch, dk, workDeltaID, ino, startOff, endOff)
	if err != nil {
		return 0, err
	}

	var workOwnedDelta int64
	for _, ext := range overlapping {
		if delErr := batch.Delete(dk.LayerExtentKey(workDeltaID, ino, ext.LogicalEnd), nil); delErr != nil {
			return 0, delErr
		}
		if ext.Val.Tag == TagData {
			workOwnedDelta -= int64(ext.Val.Length)
		}
		if ext.LogicalStart < startOff {
			leftLen := uint32(startOff - ext.LogicalStart)
			leftVal := ExtentVal{Tag: ext.Val.Tag, Length: leftLen}
			if ext.Val.Tag == TagData {
				leftVal.PackID = ext.Val.PackID
				leftVal.PackOff = ext.Val.PackOff
				workOwnedDelta += int64(leftLen)
			}
			enc, encErr := EncodeExtentVal(leftVal)
			if encErr != nil {
				return 0, encErr
			}
			if setErr := batch.Set(dk.LayerExtentKey(workDeltaID, ino, startOff), enc, nil); setErr != nil {
				return 0, setErr
			}
		}
		if ext.LogicalEnd > endOff {
			rightLen := uint32(ext.LogicalEnd - endOff)
			rightVal := ExtentVal{Tag: ext.Val.Tag, Length: rightLen}
			if ext.Val.Tag == TagData {
				rightVal.PackID = ext.Val.PackID
				rightVal.PackOff = ext.Val.PackOff + uint32(endOff-ext.LogicalStart)
				workOwnedDelta += int64(rightLen)
			}
			enc, encErr := EncodeExtentVal(rightVal)
			if encErr != nil {
				return 0, encErr
			}
			if setErr := batch.Set(dk.LayerExtentKey(workDeltaID, ino, ext.LogicalEnd), enc, nil); setErr != nil {
				return 0, setErr
			}
		}
	}

	valsToWrite := slices.Clone(newVals)
	if startOff > 0 {
		prev, found, prevErr := readWorkExtentAtEnd(batch, dk, workDeltaID, ino, startOff)
		if prevErr != nil {
			return 0, prevErr
		}
		if found && prev.Val.Tag == TagData &&
			prev.Val.PackID == valsToWrite[0].PackID &&
			prev.Val.PackOff+prev.Val.Length == valsToWrite[0].PackOff &&
			uint64(prev.Val.Length)+uint64(valsToWrite[0].Length) <= uint64(maxCoalesce) {
			if delErr := batch.Delete(dk.LayerExtentKey(workDeltaID, ino, startOff), nil); delErr != nil {
				return 0, delErr
			}
			valsToWrite[0].PackOff = prev.Val.PackOff
			valsToWrite[0].Length += prev.Val.Length
		}
	}

	curEnd := startOff
	for i, v := range valsToWrite {
		if i == 0 {
			curEnd = startOff + uint64(newVals[0].Length)
		} else {
			curEnd += uint64(v.Length)
		}
		enc, encErr := EncodeExtentVal(v)
		if encErr != nil {
			return 0, encErr
		}
		if setErr := batch.Set(dk.LayerExtentKey(workDeltaID, ino, curEnd), enc, nil); setErr != nil {
			return 0, setErr
		}
	}

	workOwnedDelta += int64(totalWritten)
	return workOwnedDelta, nil
}

func punchWorkRangeWithHole(
	batch *pebble.Batch,
	dk diskKeys,
	workDeltaID uuid.UUID,
	ino uint64,
	rangeStart uint64,
	rangeEnd uint64,
) (uint64, error) {
	if rangeStart >= rangeEnd {
		return 0, nil
	}
	overlapping, err := collectOverlappingWorkExtents(batch, dk, workDeltaID, ino, rangeStart, rangeEnd)
	if err != nil {
		return 0, err
	}

	var freedWork uint64
	holeStart := rangeStart
	holeEnd := rangeEnd

	for _, ext := range overlapping {
		if delErr := batch.Delete(dk.LayerExtentKey(workDeltaID, ino, ext.LogicalEnd), nil); delErr != nil {
			return 0, delErr
		}
		if ext.Val.Tag == TagHole {
			holeStart = min(holeStart, ext.LogicalStart)
			holeEnd = max(holeEnd, ext.LogicalEnd)
			continue
		}
		freedWork += uint64(ext.Val.Length)
		if ext.LogicalStart < rangeStart {
			leftLen := uint32(rangeStart - ext.LogicalStart)
			leftVal := ExtentVal{
				Tag:     TagData,
				PackID:  ext.Val.PackID,
				PackOff: ext.Val.PackOff,
				Length:  leftLen,
			}
			enc, encErr := EncodeExtentVal(leftVal)
			if encErr != nil {
				return 0, encErr
			}
			if setErr := batch.Set(dk.LayerExtentKey(workDeltaID, ino, rangeStart), enc, nil); setErr != nil {
				return 0, setErr
			}
			freedWork -= uint64(leftLen)
		}
		if ext.LogicalEnd > rangeEnd {
			rightLen := uint32(ext.LogicalEnd - rangeEnd)
			rightVal := ExtentVal{
				Tag:     TagData,
				PackID:  ext.Val.PackID,
				PackOff: ext.Val.PackOff + uint32(rangeEnd-ext.LogicalStart),
				Length:  rightLen,
			}
			enc, encErr := EncodeExtentVal(rightVal)
			if encErr != nil {
				return 0, encErr
			}
			if setErr := batch.Set(dk.LayerExtentKey(workDeltaID, ino, ext.LogicalEnd), enc, nil); setErr != nil {
				return 0, setErr
			}
			freedWork -= uint64(rightLen)
		}
	}

	for pos := holeStart; pos < holeEnd; {
		segLen := min(holeEnd-pos, uint64(math.MaxUint32))
		pos += segLen
		enc, encErr := EncodeExtentVal(ExtentVal{Tag: TagHole, Length: uint32(segLen)})
		if encErr != nil {
			return 0, encErr
		}
		if setErr := batch.Set(dk.LayerExtentKey(workDeltaID, ino, pos), enc, nil); setErr != nil {
			return 0, setErr
		}
	}
	return freedWork, nil
}

func sumLayerDataExtentBytes(r pebbleReader, dk diskKeys, layerID uuid.UUID, ino uint64) (uint64, error) {
	prefix := dk.LayerExtentPrefix(layerID, ino)
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return 0, err
	}
	defer func() { _ = iter.Close() }()

	var total uint64
	for iter.First(); iter.Valid(); iter.Next() {
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			return 0, valErr
		}
		ev, decErr := DecodeExtentVal(val)
		if decErr != nil {
			return 0, decErr
		}
		if ev.Tag == TagData {
			total += uint64(ev.Length)
		}
	}
	return total, nil
}

func deleteAllWorkExtents(batch *pebble.Batch, dk diskKeys, workDeltaID uuid.UUID, ino uint64) (uint64, error) {
	freed, err := sumLayerDataExtentBytes(batch, dk, workDeltaID, ino)
	if err != nil {
		return 0, err
	}
	if delErr := deletePrefixRange(batch, dk.LayerExtentPrefix(workDeltaID, ino)); delErr != nil {
		return 0, delErr
	}
	return freed, nil
}

func splitDataChunks(data []byte, maxChunk uint32) [][]byte {
	if len(data) == 0 {
		return nil
	}
	step := int(maxChunk)
	n := (len(data) + step - 1) / step
	chunks := make([][]byte, 0, n)
	for off := 0; off < len(data); off += step {
		end := min(off+step, len(data))
		chunks = append(chunks, data[off:end])
	}
	return chunks
}

type purifyExtentRecord struct {
	objID        uint64
	logicalStart uint64
	logicalEnd   uint64
	val          ExtentVal
}

type coalescedExtentRun struct {
	objID        uint64
	logicalStart uint64
	logicalEnd   uint64
	oldEnds      []uint64
	sources      []ExtentVal
	totalLen     uint32
}

func coalesceExtentRecords(records []purifyExtentRecord, maxChunk uint32) []coalescedExtentRun {
	if len(records) == 0 {
		return nil
	}
	var runs []coalescedExtentRun
	for _, rec := range records {
		if len(runs) > 0 {
			last := &runs[len(runs)-1]
			if last.objID == rec.objID &&
				last.logicalEnd == rec.logicalStart &&
				uint64(last.totalLen)+uint64(rec.val.Length) <= uint64(maxChunk) {
				last.logicalEnd = rec.logicalEnd
				last.oldEnds = append(last.oldEnds, rec.logicalEnd)
				last.sources = append(last.sources, rec.val)
				last.totalLen += rec.val.Length
				continue
			}
		}
		runs = append(runs, coalescedExtentRun{
			objID:        rec.objID,
			logicalStart: rec.logicalStart,
			logicalEnd:   rec.logicalEnd,
			oldEnds:      []uint64{rec.logicalEnd},
			sources:      []ExtentVal{rec.val},
			totalLen:     rec.val.Length,
		})
	}
	return runs
}

func (d *DiskStore) purifyWorkLayerForCommit(ctx context.Context, batch *pebble.Batch, workDeltaID uuid.UUID) (bool, error) {
	if d.packs == nil || workDeltaID == uuid.Nil {
		return false, nil
	}

	trackedPacks, sealErr := d.packs.SealWorkLayer(workDeltaID)
	if sealErr != nil {
		return false, sealErr
	}

	dk := d.keys
	prefix := dk.LayerExtentAllPrefix(workDeltaID)
	iter, err := batch.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return false, err
	}

	byPack := make(map[uuid.UUID][]purifyExtentRecord)
	for iter.First(); iter.Valid(); iter.Next() {
		_, objID, logicalEnd, keyErr := dk.DecodeLayerExtentKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return false, keyErr
		}
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return false, valErr
		}
		ev, decErr := DecodeExtentVal(val)
		if decErr != nil {
			_ = iter.Close()
			return false, decErr
		}
		if ev.Tag != TagData {
			continue
		}
		if uint64(ev.Length) > logicalEnd {
			_ = iter.Close()
			return false, ErrInvalidValue
		}
		_, isWork := d.packs.WorkPackSize(ev.PackID)
		_, isCommit := d.packs.CommitPackSize(ev.PackID)
		if !isWork && !isCommit {
			continue
		}
		byPack[ev.PackID] = append(byPack[ev.PackID], purifyExtentRecord{
			objID:        objID,
			logicalStart: logicalEnd - uint64(ev.Length),
			logicalEnd:   logicalEnd,
			val:          ev,
		})
	}
	if closeErr := iter.Close(); closeErr != nil {
		return false, closeErr
	}

	packIDs := make([]uuid.UUID, 0, len(byPack))
	for packID := range byPack {
		packIDs = append(packIDs, packID)
	}
	slices.SortFunc(packIDs, compareUUID)

	hasAbandoned := false
	for _, pid := range trackedPacks {
		if _, referenced := byPack[pid]; !referenced {
			hasAbandoned = true
			break
		}
	}

	maxChunk := d.packs.maxExtentChunkSize()
	var rewriteRecords []purifyExtentRecord
	for _, packID := range packIDs {
		recs := byPack[packID]
		gcRefs := make([]gcExtentRef, len(recs))
		for i, rec := range recs {
			gcRefs[i] = gcExtentRef{
				layerID:      workDeltaID,
				objID:        rec.objID,
				logicalStart: rec.logicalStart,
				logicalEnd:   rec.logicalEnd,
				val:          rec.val,
			}
		}
		liveBytes := computeUniquePhysicalLiveBytes(gcRefs)
		packSize, isWork := d.packs.WorkPackSize(packID)
		isCommit := false
		if !isWork {
			packSize, isCommit = d.packs.CommitPackSize(packID)
			if !isCommit {
				continue
			}
		}
		canPromote := packSize > 0 &&
			liveBytes*100 >= packSize*commitPurifyPromotePercent &&
			!packHasFragmentedExtents(gcRefs, maxChunk)
		if canPromote {
			if isWork {
				if promErr := d.packs.PromoteWorkPackToCommit(ctx, packID); promErr != nil {
					d.latchSyncErr("commit_promote", promErr)
					return false, promErr
				}
			}
			continue
		}
		hasAbandoned = true
		rewriteRecords = append(rewriteRecords, recs...)
	}

	if len(rewriteRecords) > 0 {
		slices.SortFunc(rewriteRecords, func(a, b purifyExtentRecord) int {
			if a.objID != b.objID {
				if a.objID < b.objID {
					return -1
				}
				return 1
			}
			if a.logicalStart < b.logicalStart {
				return -1
			}
			if a.logicalStart > b.logicalStart {
				return 1
			}
			return 0
		})
		runs := coalesceExtentRecords(rewriteRecords, d.packs.maxExtentChunkSize())
		payloads := make([][]byte, len(runs))
		for i, run := range runs {
			buf := make([]byte, run.totalLen)
			var off uint32
			for _, src := range run.sources {
				if readErr := d.packs.ReadAt(src.PackID, src.PackOff, buf[off:off+src.Length]); readErr != nil {
					return false, readErr
				}
				off += src.Length
			}
			payloads[i] = buf
		}

		newVals, _, writeErr := d.packs.WriteTierPacks(ctx, packTierCommit, payloads)
		if writeErr != nil {
			d.latchSyncErr("commit_purify", writeErr)
			return false, writeErr
		}

		for i, run := range runs {
			for _, oldEnd := range run.oldEnds {
				if oldEnd != run.logicalEnd {
					if delErr := batch.Delete(dk.LayerExtentKey(workDeltaID, run.objID, oldEnd), nil); delErr != nil {
						return false, delErr
					}
				}
			}
			enc, encErr := EncodeExtentVal(newVals[i])
			if encErr != nil {
				return false, encErr
			}
			if setErr := batch.Set(dk.LayerExtentKey(workDeltaID, run.objID, run.logicalEnd), enc, nil); setErr != nil {
				return false, setErr
			}
		}
	}

	return hasAbandoned, nil
}
