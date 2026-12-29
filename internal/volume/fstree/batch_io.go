package fstree

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/fstree/metadata/sqlcgen"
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

func (s *Store) precheckWritableRegularBatch(ctx context.Context, id TreeID, uniqInos []Ino) error {
	return s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		treeRow, err := q.GetTree(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if treeRow.State != string(StateWritable) {
			return ErrReadOnly
		}
		for _, ino := range uniqInos {
			inodeRow, err := lookupInodeRead(ctx, q, treeRow.InodeTreeRoot, ino)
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

func (s *Store) WriteFilesBatch(ctx context.Context, id TreeID, writes []FileDataWrite) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateTreeID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	seen := make(map[Ino]int, len(writes))
	uniqInos := make([]Ino, 0, len(writes))
	var tasks []batchPutTask
	for i, w := range writes {
		if err := validateIno(w.Ino); err != nil {
			return err
		}
		if _, dup := seen[w.Ino]; dup {
			return fmt.Errorf("%w: write %d duplicate ino %d", ErrInvalidInput, i, w.Ino)
		}
		if w.Size < 0 {
			return fmt.Errorf("%w: write %d negative size %d", ErrInvalidInput, i, w.Size)
		}
		if w.Size > 0 {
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
		seen[w.Ino] = i
		uniqInos = append(uniqInos, w.Ino)
	}
	slices.Sort(uniqInos)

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
		treeRow, err := loadTreeWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		for _, ino := range uniqInos {
			readInode, err := lookupInodeRead(ctx, q, treeRow.InodeTreeRoot, ino)
			if err != nil {
				return err
			}
			if err := checkRegular(Kind(readInode.Kind)); err != nil {
				return err
			}
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &treeRow, uniqInos)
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

		objDeltas := make(map[string]int64)
		var (
			decInodeIDs    []int64
			decInodeDeltas []int64
		)

		for _, ino := range uniqInos {
			idx := seen[ino]
			w := writes[idx]

			var (
				newExtents []FileExtent
				newSize    int64
			)
			if w.Size > 0 {
				var err error
				newExtents, newSize, err = applyWriteExtents(nil, 0, putResults[idx])
				if err != nil {
					return err
				}
			} else {
				newExtents = []FileExtent{}
			}

			newKeys := collectObjectKeys(newExtents)
			rawExtents, err := marshalExtents(newExtents)
			if err != nil {
				return err
			}

			cur := lockedInodes[prepared.InodeID(ino)]
			if cur.RefCount > 1 {
				clone, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
					RefCount:      1,
					Ino:           cur.Ino,
					Kind:          cur.Kind,
					Mode:          cur.Mode,
					Uid:           cur.Uid,
					Gid:           cur.Gid,
					Nlink:         cur.Nlink,
					Size:          newSize,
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
				cur.Size = newSize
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

		if prepared.RootChanged() {
			if err := q.UpdateTreeRoot(ctx, sqlcgen.UpdateTreeRootParams{
				ID:            treeRow.ID,
				InodeTreeRoot: treeRow.InodeTreeRoot,
				NextIno:       treeRow.NextIno,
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
