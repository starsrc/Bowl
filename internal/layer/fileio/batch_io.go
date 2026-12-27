package fileio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/core"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

type exactSizeReader struct {
	idx      int
	ino      core.Ino
	r        io.Reader
	expected int64
	read     int64
	done     bool
}

func (r *exactSizeReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	rem := r.expected - r.read
	if int64(len(p)) > rem {
		p = p[:rem]
	}

	n, err := r.r.Read(p)
	r.read += int64(n)
	if err != nil {
		if errors.Is(err, io.EOF) {
			if r.read < r.expected {
				return n, fmt.Errorf(
					"%w: write %d for ino %d: %w (expected %d bytes, got %d)",
					core.ErrInvalidInput,
					r.idx,
					r.ino,
					io.ErrUnexpectedEOF,
					r.expected,
					r.read,
				)
			}
			r.done = true
			return n, io.EOF
		}
		return n, err
	}

	if r.read == r.expected {
		var extra [1]byte
		for range 100 {
			m, probeErr := r.r.Read(extra[:])
			if m > 0 {
				return n, fmt.Errorf(
					"%w: write %d for ino %d exceeds declared size %d",
					core.ErrInvalidInput,
					r.idx,
					r.ino,
					r.expected,
				)
			}
			if errors.Is(probeErr, io.EOF) {
				r.done = true
				return n, io.EOF
			}
			if probeErr != nil {
				return n, probeErr
			}
		}
		return n, io.ErrNoProgress
	}

	return n, nil
}

type batchInodeState struct {
	origRow    sqlcgen.LayerInode
	curSize    int64
	curExtents []core.FileExtent
	modified   bool
}

func fileExtentsToObjectExtents(exts []core.FileExtent) []objectstore.Extent {
	if len(exts) == 0 {
		return nil
	}
	out := make([]objectstore.Extent, len(exts))
	for i, e := range exts {
		out[i] = objectstore.Extent{
			Key:    e.Key,
			Offset: e.ObjectOffset,
			Length: e.Length,
		}
	}
	return out
}

func (s *Store) precheckWritableRegularBatch(ctx context.Context, id core.LayerID, uniqInos []core.Ino) error {
	return s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		if layerRow.State != string(core.StateWritable) {
			return core.ErrReadOnly
		}
		for _, ino := range uniqInos {
			inodeRow, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
			if err != nil {
				return err
			}
			if err := core.CheckRegular(core.Kind(inodeRow.Kind)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) WriteFilesBatch(ctx context.Context, id core.LayerID, writes []core.FileDataWrite) error {
	if ctx == nil {
		return core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	uniqInos := make([]core.Ino, 0, len(writes))
	var (
		segments []core.PackSegment
		readers  []io.Reader
		totalPut int64
	)
	for i, w := range writes {
		if err := core.ValidateIno(w.Ino); err != nil {
			return err
		}
		if w.Offset < 0 {
			return fmt.Errorf("%w: write %d negative offset %d", core.ErrOutOfRange, i, w.Offset)
		}
		if w.Size < 0 {
			return fmt.Errorf("%w: write %d negative size %d", core.ErrInvalidInput, i, w.Size)
		}
		if w.Offset > math.MaxInt64-w.Size {
			return fmt.Errorf("%w: write %d range overflows int64", core.ErrOutOfRange, i)
		}
		if w.PunchHole {
			if w.Replace || w.Truncate {
				return fmt.Errorf("%w: write %d PunchHole cannot be combined with Replace or Truncate", core.ErrInvalidInput, i)
			}
			if w.Size <= 0 {
				return fmt.Errorf("%w: write %d PunchHole requires positive size %d", core.ErrInvalidInput, i, w.Size)
			}
			if w.Reader != nil {
				return fmt.Errorf("%w: write %d PunchHole requires nil reader", core.ErrInvalidInput, i)
			}
		} else if w.Truncate {
			if w.Replace {
				return fmt.Errorf("%w: write %d Truncate cannot be combined with Replace", core.ErrInvalidInput, i)
			}
			if w.Size != 0 {
				return fmt.Errorf("%w: write %d Truncate requires zero size %d", core.ErrInvalidInput, i, w.Size)
			}
			if w.Reader != nil {
				return fmt.Errorf("%w: write %d Truncate requires nil reader", core.ErrInvalidInput, i)
			}
		} else if w.Size > 0 {
			if w.Reader == nil {
				return fmt.Errorf("%w: write %d reader must not be nil", core.ErrInvalidInput, i)
			}
			if totalPut > math.MaxInt64-w.Size {
				return fmt.Errorf("%w: total batch write size overflows int64", core.ErrInvalidInput)
			}
			totalPut += w.Size
			segments = append(segments, core.PackSegment{
				Ino:        core.Ino(i + 1),
				FileOffset: 0,
				Length:     w.Size,
			})
			readers = append(readers, &exactSizeReader{
				idx:      i,
				ino:      w.Ino,
				r:        w.Reader,
				expected: w.Size,
			})
		}
		uniqInos = append(uniqInos, w.Ino)
	}
	slices.Sort(uniqInos)
	uniqInos = slices.Compact(uniqInos)

	if err := s.precheckWritableRegularBatch(ctx, id, uniqInos); err != nil {
		return err
	}
	if len(writes) == 0 {
		return nil
	}

	var (
		putExtents []objectstore.Extent
		mapped     map[core.Ino][]core.FileExtent
	)
	if len(readers) > 0 {
		var err error
		putExtents, err = s.base.Objects.Put(ctx, io.MultiReader(readers...))
		if err != nil {
			objectstore.CleanupPutObjects(s.base.Objects, putExtents)
			return err
		}
		mapped, err = core.MapPackedSegments(segments, putExtents)
		if err != nil {
			objectstore.CleanupPutObjects(s.base.Objects, putExtents)
			return err
		}
	}

	nowNS := s.base.NowNS()
	var zeroedKeys []string
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := core.LoadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		for _, ino := range uniqInos {
			readInode, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
			if err != nil {
				return err
			}
			if err := core.CheckRegular(core.Kind(readInode.Kind)); err != nil {
				return err
			}
		}

		prepared, err := core.EnsureInodeTreePaths(ctx, q, &layerRow, uniqInos)
		if err != nil {
			return err
		}
		targetIDs := make([]int64, len(uniqInos))
		for i, ino := range uniqInos {
			targetIDs[i] = prepared.InodeID(ino)
		}

		lockedInodes, err := core.LockInodesOrdered(ctx, q, prepared, targetIDs)
		if err != nil {
			return err
		}

		states := make(map[core.Ino]*batchInodeState, len(uniqInos))
		for _, ino := range uniqInos {
			row := lockedInodes[prepared.InodeID(ino)]
			exts, err := core.UnmarshalExtents(row.Extents)
			if err != nil {
				return err
			}
			states[ino] = &batchInodeState{
				origRow:    row,
				curSize:    row.Size,
				curExtents: exts,
			}
		}

		for i, w := range writes {
			st := states[w.Ino]
			if w.PunchHole {
				newExts, err := core.ApplyPunchHoleExtents(st.curExtents, w.Offset, w.Size)
				if err != nil {
					return err
				}
				st.curExtents = newExts
				st.modified = true
				continue
			}
			if w.Truncate {
				newExts, err := core.ApplyTruncateExtents(st.curExtents, w.Offset)
				if err != nil {
					return err
				}
				st.curExtents = newExts
				st.curSize = w.Offset
				st.modified = true
				continue
			}
			if w.Replace {
				st.modified = true
				if w.Size == 0 {
					st.curExtents = []core.FileExtent{}
					st.curSize = w.Offset
				} else {
					writeObjExts := fileExtentsToObjectExtents(mapped[core.Ino(i+1)])
					newExts, writeEnd, err := core.ApplyWriteExtents(nil, w.Offset, writeObjExts)
					if err != nil {
						return err
					}
					st.curExtents = newExts
					st.curSize = writeEnd
				}
				continue
			}

			if w.Size == 0 {
				continue
			}
			writeObjExts := fileExtentsToObjectExtents(mapped[core.Ino(i+1)])
			newExts, writeEnd, err := core.ApplyWriteExtents(st.curExtents, w.Offset, writeObjExts)
			if err != nil {
				return err
			}
			st.curExtents = newExts
			st.curSize = max(st.curSize, writeEnd)
			st.modified = true
		}

		objDeltas := make(map[string]int64)
		referencedKeys := make(map[string]struct{})
		var (
			decInodeIDs    []int64
			decInodeDeltas []int64
		)

		for _, ino := range uniqInos {
			st := states[ino]
			if !st.modified {
				continue
			}

			newKeys := core.CollectObjectKeys(st.curExtents)
			for _, k := range newKeys {
				referencedKeys[k] = struct{}{}
			}
			rawExtents, err := core.MarshalExtents(st.curExtents)
			if err != nil {
				return err
			}

			cur := st.origRow
			if cur.RefCount > 1 {
				clone, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
					RefCount:      1,
					Ino:           cur.Ino,
					Kind:          cur.Kind,
					Mode:          cur.Mode,
					Uid:           cur.Uid,
					Gid:           cur.Gid,
					Nlink:         cur.Nlink,
					Size:          st.curSize,
					Rdev:          cur.Rdev,
					AtimeNs:       cur.AtimeNs,
					MtimeNs:       nowNS,
					CtimeNs:       nowNS,
					ParentIno:     cur.ParentIno,
					EntryCount:    cur.EntryCount,
					DirRootID:     cur.DirRootID,
					SymlinkTarget: cur.SymlinkTarget,
					Xattrs:        slices.Clone(cur.Xattrs),
					Extents:       rawExtents,
					ObjectKeys:    newKeys,
				})
				if err != nil {
					return err
				}
				if err := prepared.SetInodeID(ctx, q, ino, clone.ID); err != nil {
					return err
				}
				decInodeIDs = append(decInodeIDs, cur.ID)
				decInodeDeltas = append(decInodeDeltas, 1)
				for _, k := range newKeys {
					objDeltas[k]++
				}
			} else {
				added, removed := core.DiffObjectKeys(cur.ObjectKeys, newKeys)
				for _, k := range added {
					objDeltas[k]++
				}
				for _, k := range removed {
					objDeltas[k]--
				}
				cur.Size = st.curSize
				cur.MtimeNs = nowNS
				cur.CtimeNs = nowNS
				cur.Extents = rawExtents
				cur.ObjectKeys = newKeys
				if err := core.UpdateInodeRow(ctx, q, cur); err != nil {
					return err
				}
			}
		}

		if len(decInodeIDs) > 0 {
			deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
				Ids:    decInodeIDs,
				Deltas: decInodeDeltas,
			})
			if err != nil {
				return err
			}
			if len(deleted) > 0 {
				return fmt.Errorf("%w: unexpected deletion of shared inode during WriteFilesBatch", core.ErrIntegrityMismatch)
			}
		}

		zeroedKeys, err = core.ApplyObjectRefDeltas(ctx, q, objDeltas, nowNS)
		if err != nil {
			return err
		}

		var unreferencedPutKeys []string
		for _, ext := range putExtents {
			k := string(ext.Key)
			if _, ok := referencedKeys[k]; !ok {
				unreferencedPutKeys = append(unreferencedPutKeys, k)
			}
		}
		if len(unreferencedPutKeys) > 0 {
			slices.Sort(unreferencedPutKeys)
			unreferencedPutKeys = slices.Compact(unreferencedPutKeys)
			if err := q.InsertPendingObjectDeletes(ctx, sqlcgen.InsertPendingObjectDeletesParams{
				CreatedAtNs: nowNS,
				ObjectKeys:  unreferencedPutKeys,
			}); err != nil {
				return err
			}
			zeroedKeys = append(zeroedKeys, unreferencedPutKeys...)
		}

		if prepared.RootChanged() {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		objectstore.CleanupPutObjects(s.base.Objects, putExtents)
		return err
	}

	if len(zeroedKeys) > 0 {
		core.SweepPendingObjects(ctx, s.base.DB, s.base.Objects, zeroedKeys, false)
	}
	return nil
}
