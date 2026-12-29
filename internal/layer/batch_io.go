package layer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

const writeBatchPutConcurrency = 16

type exactSizeReader struct {
	idx      int
	ino      Ino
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
					ErrInvalidInput,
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
					ErrInvalidInput,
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
	curExtents []FileExtent
	modified   bool
}

type batchPutTask struct {
	writeIdx int
	reader   *exactSizeReader
}

func (s *Store) putBatchWrites(ctx context.Context, tasks []batchPutTask, totalWrites int) ([][]objectstore.Extent, error) {
	if len(tasks) == 0 {
		return nil, nil
	}
	results := make([][]objectstore.Extent, totalWrites)
	if len(tasks) == 1 {
		exts, err := s.objects.Put(ctx, tasks[0].reader)
		if err != nil {
			objectstore.CleanupPutObjects(s.objects, exts)
			return nil, err
		}
		results[tasks[0].writeIdx] = exts
		return results, nil
	}

	putCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		next         atomic.Int64
		firstErrOnce sync.Once
		firstErr     error
		wg           sync.WaitGroup
	)
	workers := min(len(tasks), writeBatchPutConcurrency)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				idx := int(next.Add(1) - 1)
				if idx >= len(tasks) {
					return
				}
				if putCtx.Err() != nil {
					return
				}
				t := tasks[idx]
				exts, err := s.objects.Put(putCtx, t.reader)
				if err != nil {
					objectstore.CleanupPutObjects(s.objects, exts)
					firstErrOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				results[t.writeIdx] = exts
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		objectstore.CleanupPutObjects(s.objects, results...)
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		objectstore.CleanupPutObjects(s.objects, results...)
		return nil, err
	}
	return results, nil
}

func (s *Store) precheckWritableRegularBatch(ctx context.Context, id LayerID, uniqInos []Ino) error {
	return s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if layerRow.State != string(StateWritable) {
			return ErrReadOnly
		}
		for _, ino := range uniqInos {
			inodeRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
			if err != nil {
				return err
			}
			if err := checkRegular(Kind(inodeRow.Kind)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) WriteFilesBatch(ctx context.Context, id LayerID, writes []FileDataWrite) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	uniqInos := make([]Ino, 0, len(writes))
	var tasks []batchPutTask
	for i, w := range writes {
		if err := validateIno(w.Ino); err != nil {
			return err
		}
		if w.Offset < 0 {
			return fmt.Errorf("%w: write %d negative offset %d", ErrOutOfRange, i, w.Offset)
		}
		if w.Size < 0 {
			return fmt.Errorf("%w: write %d negative size %d", ErrInvalidInput, i, w.Size)
		}
		if w.Offset > math.MaxInt64-w.Size {
			return fmt.Errorf("%w: write %d range overflows int64", ErrOutOfRange, i)
		}
		if w.PunchHole {
			if w.Replace || w.Truncate {
				return fmt.Errorf("%w: write %d PunchHole cannot be combined with Replace or Truncate", ErrInvalidInput, i)
			}
			if w.Size <= 0 {
				return fmt.Errorf("%w: write %d PunchHole requires positive size %d", ErrInvalidInput, i, w.Size)
			}
			if w.Reader != nil {
				return fmt.Errorf("%w: write %d PunchHole requires nil reader", ErrInvalidInput, i)
			}
		} else if w.Truncate {
			if w.Replace {
				return fmt.Errorf("%w: write %d Truncate cannot be combined with Replace", ErrInvalidInput, i)
			}
			if w.Size != 0 {
				return fmt.Errorf("%w: write %d Truncate requires zero size %d", ErrInvalidInput, i, w.Size)
			}
			if w.Reader != nil {
				return fmt.Errorf("%w: write %d Truncate requires nil reader", ErrInvalidInput, i)
			}
		} else if w.Size > 0 {
			if w.Reader == nil {
				return fmt.Errorf("%w: write %d reader must not be nil", ErrInvalidInput, i)
			}
			tasks = append(tasks, batchPutTask{
				writeIdx: i,
				reader: &exactSizeReader{
					idx:      i,
					ino:      w.Ino,
					r:        w.Reader,
					expected: w.Size,
				},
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

	putResults, err := s.putBatchWrites(ctx, tasks, len(writes))
	if err != nil {
		return err
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		for _, ino := range uniqInos {
			readInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
			if err != nil {
				return err
			}
			if err := checkRegular(Kind(readInode.Kind)); err != nil {
				return err
			}
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, uniqInos)
		if err != nil {
			return err
		}
		targetIDs := make([]int64, len(uniqInos))
		for i, ino := range uniqInos {
			targetIDs[i] = prepared.InodeID(ino)
		}

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared, targetIDs)
		if err != nil {
			return err
		}

		states := make(map[Ino]*batchInodeState, len(uniqInos))
		for _, ino := range uniqInos {
			row := lockedInodes[prepared.InodeID(ino)]
			exts, err := unmarshalExtents(row.Extents)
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
				newExts, err := applyPunchHoleExtents(st.curExtents, w.Offset, w.Size)
				if err != nil {
					return err
				}
				st.curExtents = newExts
				st.modified = true
				continue
			}
			if w.Truncate {
				newExts, err := applyTruncateExtents(st.curExtents, w.Offset)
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
					st.curExtents = []FileExtent{}
					st.curSize = w.Offset
				} else {
					newExts, writeEnd, err := applyWriteExtents(nil, w.Offset, putResults[i])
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
			newExts, writeEnd, err := applyWriteExtents(st.curExtents, w.Offset, putResults[i])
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

			newKeys := collectObjectKeys(st.curExtents)
			for _, k := range newKeys {
				referencedKeys[k] = struct{}{}
			}
			rawExtents, err := marshalExtents(st.curExtents)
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
				added, removed := diffObjectKeys(cur.ObjectKeys, newKeys)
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
				if err := updateInodeRow(ctx, q, cur); err != nil {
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
				return fmt.Errorf("%w: unexpected deletion of shared inode during WriteFilesBatch", ErrIntegrityMismatch)
			}
		}

		zeroedKeys, err = applyObjectRefDeltas(ctx, q, objDeltas, nowNS)
		if err != nil {
			return err
		}

		var unreferencedPutKeys []string
		for _, exts := range putResults {
			for _, ext := range exts {
				k := string(ext.Key)
				if _, ok := referencedKeys[k]; !ok {
					unreferencedPutKeys = append(unreferencedPutKeys, k)
				}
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
		objectstore.CleanupPutObjects(s.objects, putResults...)
		return err
	}

	if len(zeroedKeys) > 0 {
		s.sweepPendingObjects(ctx, zeroedKeys, false)
	}
	return nil
}
