package vfs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/vfs/metadata/sqlcgen"
	"github.com/starsrc/bowl/pkg/pg"
)

type Stats struct {
	WriteBytes  int64
	ReadOps     int64
	ReadExtents int64
}

type storeStats struct {
	writeBytes  atomic.Int64
	readOps     atomic.Int64
	readExtents atomic.Int64
}

func (s *Store) Stats() Stats {
	return Stats{
		WriteBytes:  s.stats.writeBytes.Load(),
		ReadOps:     s.stats.readOps.Load(),
		ReadExtents: s.stats.readExtents.Load(),
	}
}

const ioBufSize = 64 << 10

var zeroBuf [ioBufSize]byte

func (s *Store) Read(ctx context.Context, ws WorkspaceID, ino Ino, offset, length int64, dst io.Writer) (int64, error) {
	if offset < 0 || length < 0 {
		return 0, fmt.Errorf("%w: offset and length must not be negative", ErrInvalidInput)
	}
	var size int64
	var exts []objectstore.Extent
	err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		row, err := sqlcgen.New(tx).GetInode(ctx, sqlcgen.GetInodeParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if Kind(row.Kind) == KindDir {
			return ErrIsDir
		}
		if Kind(row.Kind) != KindRegular {
			return fmt.Errorf("%w: inode %d is not a regular file", ErrInvalidInput, ino)
		}
		size = row.Size
		exts, err = unmarshalExtents(row.Extents)
		return err
	})
	if err != nil {
		return 0, err
	}
	if length == 0 || offset >= size {
		return 0, nil
	}

	end := min(offset+length, size)
	buf := make([]byte, ioBufSize)
	var pos, total, crossed int64
	for _, ext := range exts {
		extEnd := pos + ext.Length
		if extEnd <= offset {
			pos = extEnd
			continue
		}
		if pos >= end {
			break
		}
		crossed++
		lo := max(pos, offset)
		hi := min(extEnd, end)
		rem := hi - lo
		extOff := ext.Offset + (lo - pos)

		if ext.Key == "" {
			for rem > 0 {
				chunk := min(rem, int64(len(zeroBuf)))
				n, err := dst.Write(zeroBuf[:chunk])
				total += int64(n)
				if err != nil {
					return total, err
				}
				rem -= int64(n)
			}
		} else {
			for rem > 0 {
				chunk := min(rem, int64(len(buf)))
				if _, err := objectstore.ReadExact(ctx, s.objects, ext.Key, buf[:chunk], extOff); err != nil {
					return total, err
				}
				n, err := dst.Write(buf[:chunk])
				total += int64(n)
				if err != nil {
					return total, err
				}
				extOff += chunk
				rem -= chunk
			}
		}
		pos = extEnd
	}
	s.stats.readOps.Add(1)
	s.stats.readExtents.Add(crossed)
	return total, nil
}

func (s *Store) WriteAt(ctx context.Context, ws WorkspaceID, ino Ino, offset int64, data io.Reader) (Attr, error) {
	if offset < 0 {
		return Attr{}, fmt.Errorf("%w: offset must not be negative", ErrInvalidInput)
	}
	writtenExts, err := s.objects.Put(ctx, data)
	if err != nil {
		return Attr{}, err
	}
	var writeLen int64
	for _, ext := range writtenExts {
		writeLen += ext.Length
	}

	var attr Attr
	txErr := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		wsRow, err := q.GetWorkspaceForUpdate(ctx, string(ws))
		if err != nil {
			return mapNotFoundErr(err)
		}
		row, err := q.GetInodeForUpdate(ctx, sqlcgen.GetInodeForUpdateParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if Kind(row.Kind) == KindDir {
			return ErrIsDir
		}
		if Kind(row.Kind) != KindRegular {
			return fmt.Errorf("%w: inode %d is not a regular file", ErrInvalidInput, ino)
		}
		if writeLen == 0 {
			attr = inodeToAttr(row)
			return nil
		}

		oldExts, err := unmarshalExtents(row.Extents)
		if err != nil {
			return err
		}
		writeEnd := offset + writeLen
		merged := make([]objectstore.Extent, 0, len(oldExts)+len(writtenExts)+2)
		var pos int64
		for _, ext := range oldExts {
			extEnd := pos + ext.Length
			if extEnd <= offset {
				merged = appendExtent(merged, ext)
			} else if pos < offset {
				merged = appendExtent(merged, objectstore.Extent{Key: ext.Key, Offset: ext.Offset, Length: offset - pos})
			}
			pos = extEnd
			if pos >= offset {
				break
			}
		}
		if offset > row.Size {
			merged = appendExtent(merged, objectstore.Extent{Key: "", Offset: 0, Length: offset - row.Size})
		}
		for _, ext := range writtenExts {
			merged = appendExtent(merged, ext)
		}
		if writeEnd < row.Size {
			pos = 0
			for _, ext := range oldExts {
				extEnd := pos + ext.Length
				if extEnd <= writeEnd {
					pos = extEnd
					continue
				}
				if pos < writeEnd {
					trim := writeEnd - pos
					off := ext.Offset
					if ext.Key != "" {
						off += trim
					}
					merged = appendExtent(merged, objectstore.Extent{Key: ext.Key, Offset: off, Length: ext.Length - trim})
				} else {
					merged = appendExtent(merged, ext)
				}
				pos = extEnd
			}
		}
		newSize := max(row.Size, writeEnd)
		deltaBytes := newSize - row.Size
		if deltaBytes > 0 {
			if err := checkQuota(wsRow.MaxBytes, wsRow.MaxFiles, wsRow.UsedBytes+deltaBytes, wsRow.UsedFiles); err != nil {
				return err
			}
		}

		oldKeys := uniqueExtentKeys(oldExts)
		newKeys := uniqueExtentKeys(merged)
		putKeys := make([]string, len(writtenExts))
		putSizes := make([]int64, len(writtenExts))
		for i, ext := range writtenExts {
			putKeys[i] = string(ext.Key)
			putSizes[i] = ext.Length
		}
		if err := q.InsertObjectRefs(ctx, sqlcgen.InsertObjectRefsParams{
			ObjectKeys:  putKeys,
			ObjectSizes: putSizes,
		}); err != nil {
			return err
		}
		if err := s.DecObjectRefsTx(ctx, tx, diffKeys(oldKeys, newKeys)); err != nil {
			return err
		}

		rawMerged, err := marshalExtents(merged)
		if err != nil {
			return err
		}
		now := time.Now().UnixNano()
		updated, err := q.UpdateInodeWrite(ctx, sqlcgen.UpdateInodeWriteParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
			Size:        newSize,
			MtimeNs:     now,
			Extents:     rawMerged,
		})
		if err != nil {
			return err
		}
		if err := q.UpdateWorkspaceUsage(ctx, sqlcgen.UpdateWorkspaceUsageParams{
			ID:          string(ws),
			UsedBytes:   deltaBytes,
			UsedFiles:   0,
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		if err := q.MarkParentsDirty(ctx, sqlcgen.MarkParentsDirtyParams{
			WorkspaceID: string(ws),
			ChildIno:    int64(ino),
		}); err != nil {
			return err
		}
		attr = inodeToAttr(updated)
		return nil
	})
	if txErr != nil {
		for _, ext := range writtenExts {
			_ = s.objects.Delete(context.Background(), ext.Key)
		}
		return Attr{}, txErr
	}
	s.stats.writeBytes.Add(writeLen)
	return attr, nil
}

type WriteRange struct {
	Offset int64
	Data   []byte
}

func (s *Store) WriteRanges(ctx context.Context, ws WorkspaceID, ino Ino, ranges []WriteRange) (Attr, error) {
	if len(ranges) == 0 {
		return Attr{}, fmt.Errorf("%w: ranges must not be empty", ErrInvalidInput)
	}
	readers := make([]io.Reader, len(ranges))
	var prevEnd, writeBytes int64
	for i, r := range ranges {
		if r.Offset < 0 || len(r.Data) == 0 {
			return Attr{}, fmt.Errorf("%w: range %d must have non-negative offset and non-empty data", ErrInvalidInput, i)
		}
		if i > 0 && r.Offset < prevEnd {
			return Attr{}, fmt.Errorf("%w: ranges must be sorted and non-overlapping", ErrInvalidInput)
		}
		prevEnd = r.Offset + int64(len(r.Data))
		writeBytes += int64(len(r.Data))
		readers[i] = bytes.NewReader(r.Data)
	}

	putExts, err := s.objects.Put(ctx, io.MultiReader(readers...))
	if err != nil {
		return Attr{}, err
	}
	rangeExts := make([][]objectstore.Extent, len(ranges))
	peIdx := 0
	var peOff int64
	for i, r := range ranges {
		rem := int64(len(r.Data))
		for rem > 0 {
			pe := putExts[peIdx]
			take := min(rem, pe.Length-peOff)
			rangeExts[i] = append(rangeExts[i], objectstore.Extent{
				Key:    pe.Key,
				Offset: pe.Offset + peOff,
				Length: take,
			})
			peOff += take
			rem -= take
			if peOff == pe.Length {
				peIdx++
				peOff = 0
			}
		}
	}

	var attr Attr
	txErr := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		wsRow, err := q.GetWorkspaceForUpdate(ctx, string(ws))
		if err != nil {
			return mapNotFoundErr(err)
		}
		row, err := q.GetInodeForUpdate(ctx, sqlcgen.GetInodeForUpdateParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if Kind(row.Kind) == KindDir {
			return ErrIsDir
		}
		if Kind(row.Kind) != KindRegular {
			return fmt.Errorf("%w: inode %d is not a regular file", ErrInvalidInput, ino)
		}

		oldExts, err := unmarshalExtents(row.Extents)
		if err != nil {
			return err
		}
		merged := make([]objectstore.Extent, 0, len(oldExts)+len(putExts)+len(ranges))
		var cur, oldPos int64
		oi := 0
		for i := 0; i <= len(ranges); i++ {
			target := row.Size
			if i < len(ranges) {
				target = ranges[i].Offset
			}
			for oi < len(oldExts) && cur < target {
				ext := oldExts[oi]
				extEnd := oldPos + ext.Length
				if extEnd <= cur {
					oldPos = extEnd
					oi++
					continue
				}
				hi := min(extEnd, target)
				off := ext.Offset
				if ext.Key != "" {
					off += cur - oldPos
				}
				merged = appendExtent(merged, objectstore.Extent{Key: ext.Key, Offset: off, Length: hi - cur})
				cur = hi
				if extEnd <= target {
					oldPos = extEnd
					oi++
				}
			}
			if i == len(ranges) {
				break
			}
			if cur < target {
				merged = appendExtent(merged, objectstore.Extent{Key: "", Length: target - cur})
				cur = target
			}
			merged = append(merged, rangeExts[i]...)
			cur += int64(len(ranges[i].Data))
		}

		newSize := cur
		deltaBytes := newSize - row.Size
		if deltaBytes > 0 {
			if err := checkQuota(wsRow.MaxBytes, wsRow.MaxFiles, wsRow.UsedBytes+deltaBytes, wsRow.UsedFiles); err != nil {
				return err
			}
		}

		oldKeys := uniqueExtentKeys(oldExts)
		newKeys := uniqueExtentKeys(merged)
		putKeys := make([]string, len(putExts))
		putSizes := make([]int64, len(putExts))
		for i, ext := range putExts {
			putKeys[i] = string(ext.Key)
			putSizes[i] = ext.Length
		}
		if err := q.InsertObjectRefs(ctx, sqlcgen.InsertObjectRefsParams{
			ObjectKeys:  putKeys,
			ObjectSizes: putSizes,
		}); err != nil {
			return err
		}
		if err := s.DecObjectRefsTx(ctx, tx, diffKeys(oldKeys, newKeys)); err != nil {
			return err
		}

		rawMerged, err := marshalExtents(merged)
		if err != nil {
			return err
		}
		now := time.Now().UnixNano()
		updated, err := q.UpdateInodeWrite(ctx, sqlcgen.UpdateInodeWriteParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
			Size:        newSize,
			MtimeNs:     now,
			Extents:     rawMerged,
		})
		if err != nil {
			return err
		}
		if err := q.UpdateWorkspaceUsage(ctx, sqlcgen.UpdateWorkspaceUsageParams{
			ID:          string(ws),
			UsedBytes:   deltaBytes,
			UsedFiles:   0,
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		if err := q.MarkParentsDirty(ctx, sqlcgen.MarkParentsDirtyParams{
			WorkspaceID: string(ws),
			ChildIno:    int64(ino),
		}); err != nil {
			return err
		}
		attr = inodeToAttr(updated)
		return nil
	})
	if txErr != nil {
		objectstore.CleanupPutObjects(s.objects, putExts)
		return Attr{}, txErr
	}
	s.stats.writeBytes.Add(writeBytes)
	return attr, nil
}

func appendExtent(out []objectstore.Extent, ext objectstore.Extent) []objectstore.Extent {
	if ext.Key == "" && len(out) > 0 && out[len(out)-1].Key == "" {
		out[len(out)-1].Length += ext.Length
		return out
	}
	return append(out, ext)
}

func diffKeys(a, b []string) []string {
	var diff []string
	for _, k := range a {
		if _, ok := slices.BinarySearch(b, k); !ok {
			diff = append(diff, k)
		}
	}
	return diff
}
