package disk

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"slices"
	"strings"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

type pebbleReader interface {
	Get(key []byte) ([]byte, io.Closer, error)
	NewIter(opts *pebble.IterOptions) (*pebble.Iterator, error)
}

func readBranchMeta(r pebbleReader, dk diskKeys, branchName string) (BranchMeta, error) {
	if branchName == "" {
		return BranchMeta{}, ErrInvalid
	}
	val, closer, err := r.Get(dk.MetaBranchKey(branchName))
	if errors.Is(err, pebble.ErrNotFound) {
		return BranchMeta{}, ErrNotFound
	}
	if err != nil {
		return BranchMeta{}, err
	}
	meta, decErr := DecodeBranchMeta(val)
	closeErr := closer.Close()
	if decErr != nil || closeErr != nil {
		return BranchMeta{}, errors.Join(decErr, closeErr)
	}
	return meta, nil
}

func readCommitMeta(r pebbleReader, dk diskKeys, commitID uuid.UUID) (CommitMeta, error) {
	if commitID == uuid.Nil {
		return CommitMeta{}, ErrInvalid
	}
	val, closer, err := r.Get(dk.MetaCommitKey(commitID))
	if errors.Is(err, pebble.ErrNotFound) {
		return CommitMeta{}, ErrNotFound
	}
	if err != nil {
		return CommitMeta{}, err
	}
	meta, decErr := DecodeCommitMeta(val)
	closeErr := closer.Close()
	if decErr != nil || closeErr != nil {
		return CommitMeta{}, errors.Join(decErr, closeErr)
	}
	return meta, nil
}

func (d *DiskStore) invalidateCommitCache(commitIDs ...uuid.UUID) {
	d.commitCacheMu.Lock()
	d.commitCacheGen.Add(1)
	for _, id := range commitIDs {
		delete(d.commitCache, id)
	}
	d.commitCacheMu.Unlock()
}

func (d *DiskStore) lookupCommitLinkWithGen(r pebbleReader, commitID uuid.UUID, snapGen uint64) (commitCacheEntry, error) {
	if commitID == uuid.Nil {
		return commitCacheEntry{}, ErrInvalid
	}
	d.commitCacheMu.RLock()
	if entry, ok := d.commitCache[commitID]; ok {
		d.commitCacheMu.RUnlock()
		return entry, nil
	}
	d.commitCacheMu.RUnlock()

	cmt, err := readCommitMeta(r, d.keys, commitID)
	if err != nil {
		return commitCacheEntry{}, err
	}
	entry := commitCacheEntry{
		parentID: cmt.ParentID,
		layerID:  cmt.EffectiveLayerID(),
	}
	d.commitCacheMu.Lock()
	if d.commitCacheGen.Load() == snapGen {
		d.commitCache[commitID] = entry
	}
	d.commitCacheMu.Unlock()
	return entry, nil
}

func (d *DiskStore) resolveBranchLayersWithGen(r pebbleReader, branchName string, snapGen uint64) (BranchMeta, []uuid.UUID, error) {
	branch, err := readBranchMeta(r, d.keys, branchName)
	if err != nil {
		return BranchMeta{}, nil, err
	}
	layers := make([]uuid.UUID, 0, 8)
	if branch.WorkDeltaID != uuid.Nil {
		layers = append(layers, branch.WorkDeltaID)
	}
	commitID := branch.HeadCommitID
	for commitID != uuid.Nil {
		link, linkErr := d.lookupCommitLinkWithGen(r, commitID, snapGen)
		if linkErr != nil {
			return BranchMeta{}, nil, linkErr
		}
		layers = append(layers, link.layerID)
		commitID = link.parentID
	}
	return branch, layers, nil
}

func (d *DiskStore) resolveCommitLayers(r pebbleReader, commitID uuid.UUID) (CommitMeta, []uuid.UUID, error) {
	return d.resolveCommitLayersWithGen(r, commitID, d.commitCacheGen.Load())
}

func (d *DiskStore) resolveCommitLayersWithGen(r pebbleReader, commitID uuid.UUID, snapGen uint64) (CommitMeta, []uuid.UUID, error) {
	head, err := readCommitMeta(r, d.keys, commitID)
	if err != nil {
		return CommitMeta{}, nil, err
	}
	layers := make([]uuid.UUID, 0, 8)
	layers = append(layers, head.EffectiveLayerID())
	curID := head.ParentID
	for curID != uuid.Nil {
		link, linkErr := d.lookupCommitLinkWithGen(r, curID, snapGen)
		if linkErr != nil {
			return CommitMeta{}, nil, linkErr
		}
		layers = append(layers, link.layerID)
		curID = link.parentID
	}
	return head, layers, nil
}

type branchLayerCursor struct {
	r            pebbleReader
	disk         *DiskStore
	dk           diskKeys
	snapGen      uint64
	nextCommitID uuid.UUID
	inlineLayers [8]uuid.UUID
	layers       []uuid.UUID
}

func (d *DiskStore) initBranchCursor(c *branchLayerCursor, r pebbleReader, bm BranchMeta, snapGen uint64) {
	c.r = r
	c.disk = d
	c.dk = d.keys
	c.snapGen = snapGen
	c.nextCommitID = bm.HeadCommitID
	c.layers = c.inlineLayers[:0]
	if bm.WorkDeltaID != uuid.Nil {
		c.layers = append(c.layers, bm.WorkDeltaID)
	}
}

func readLayerEnvelope(r pebbleReader, key []byte) (tag byte, payload []byte, found bool, err error) {
	val, closer, getErr := r.Get(key)
	if errors.Is(getErr, pebble.ErrNotFound) {
		return 0, nil, false, nil
	}
	if getErr != nil {
		return 0, nil, false, getErr
	}
	decTag, decPayload, decErr := DecodeEnvelope(val)
	var payloadCopy []byte
	if decErr == nil && len(decPayload) > 0 {
		payloadCopy = append([]byte(nil), decPayload...)
	}
	closeErr := closer.Close()
	if decErr != nil || closeErr != nil {
		return 0, nil, false, errors.Join(decErr, closeErr)
	}
	return decTag, payloadCopy, true, nil
}

func (c *branchLayerCursor) getEnvelope(keyFn func(layerID uuid.UUID) []byte) (tag byte, payload []byte, found bool, err error) {
	for _, layerID := range c.layers {
		tag, payload, found, err = readLayerEnvelope(c.r, keyFn(layerID))
		if err != nil || found {
			return tag, payload, found, err
		}
	}
	for c.nextCommitID != uuid.Nil {
		curID := c.nextCommitID
		link, linkErr := c.disk.lookupCommitLinkWithGen(c.r, curID, c.snapGen)
		if linkErr != nil {
			return 0, nil, false, linkErr
		}
		c.nextCommitID = link.parentID
		c.layers = append(c.layers, link.layerID)
		tag, payload, found, err = readLayerEnvelope(c.r, keyFn(link.layerID))
		if err != nil || found {
			return tag, payload, found, err
		}
	}
	return 0, nil, false, nil
}

func (c *branchLayerCursor) allLayers() ([]uuid.UUID, error) {
	for c.nextCommitID != uuid.Nil {
		curID := c.nextCommitID
		link, linkErr := c.disk.lookupCommitLinkWithGen(c.r, curID, c.snapGen)
		if linkErr != nil {
			return nil, linkErr
		}
		c.nextCommitID = link.parentID
		c.layers = append(c.layers, link.layerID)
	}
	return c.layers, nil
}

func (c *branchLayerCursor) nextLayerAt(idx int) (layerID uuid.UUID, ok bool, err error) {
	if idx < len(c.layers) {
		return c.layers[idx], true, nil
	}
	for c.nextCommitID != uuid.Nil {
		curID := c.nextCommitID
		link, linkErr := c.disk.lookupCommitLinkWithGen(c.r, curID, c.snapGen)
		if linkErr != nil {
			return uuid.Nil, false, linkErr
		}
		c.nextCommitID = link.parentID
		c.layers = append(c.layers, link.layerID)
		if idx < len(c.layers) {
			return c.layers[idx], true, nil
		}
	}
	return uuid.Nil, false, nil
}

func (c *branchLayerCursor) getInode(ino uint64) (Inode, error) {
	if ino == 0 {
		return Inode{}, ErrInvalid
	}
	tag, payload, found, err := c.getEnvelope(func(layerID uuid.UUID) []byte {
		return c.dk.LayerInodeKey(layerID, ino)
	})
	if err != nil {
		return Inode{}, err
	}
	if !found || tag == TagTombstone {
		return Inode{}, ErrNotFound
	}
	return DecodeInode(payload)
}

func (c *branchLayerCursor) getEntry(parent uint64, name []byte) (Entry, error) {
	tag, payload, found, err := c.getEnvelope(func(layerID uuid.UUID) []byte {
		return c.dk.LayerEntryKey(layerID, parent, name)
	})
	if err != nil {
		return Entry{}, err
	}
	if !found || tag == TagTombstone {
		return Entry{}, ErrNotFound
	}
	return DecodeEntry(payload)
}

func (c *branchLayerCursor) getXattr(ino uint64, name []byte) ([]byte, error) {
	tag, payload, found, err := c.getEnvelope(func(layerID uuid.UUID) []byte {
		return c.dk.LayerXattrKey(layerID, ino, name)
	})
	if err != nil {
		return nil, err
	}
	if !found || tag == TagTombstone {
		return nil, ErrNoData
	}
	if payload == nil {
		return []byte{}, nil
	}
	return payload, nil
}

func overlayGetEnvelope(r pebbleReader, layers []uuid.UUID, keyFn func(layerID uuid.UUID) []byte) (tag byte, payload []byte, found bool, err error) {
	for _, layerID := range layers {
		tag, payload, found, err = readLayerEnvelope(r, keyFn(layerID))
		if err != nil || found {
			return tag, payload, found, err
		}
	}
	return 0, nil, false, nil
}

func overlayGetInode(r pebbleReader, dk diskKeys, layers []uuid.UUID, ino uint64) (Inode, error) {
	if ino == 0 {
		return Inode{}, ErrInvalid
	}
	tag, payload, found, err := overlayGetEnvelope(r, layers, func(layerID uuid.UUID) []byte {
		return dk.LayerInodeKey(layerID, ino)
	})
	if err != nil {
		return Inode{}, err
	}
	if !found || tag == TagTombstone {
		return Inode{}, ErrNotFound
	}
	return DecodeInode(payload)
}

func overlayGetEntry(r pebbleReader, dk diskKeys, layers []uuid.UUID, parent uint64, name []byte) (Entry, error) {
	tag, payload, found, err := overlayGetEnvelope(r, layers, func(layerID uuid.UUID) []byte {
		return dk.LayerEntryKey(layerID, parent, name)
	})
	if err != nil {
		return Entry{}, err
	}
	if !found || tag == TagTombstone {
		return Entry{}, ErrNotFound
	}
	return DecodeEntry(payload)
}

func overlayScanFirstWins[K comparable](
	r pebbleReader,
	layers []uuid.UUID,
	prefixFn func(layerID uuid.UUID) []byte,
	decodeKey func(rawKey []byte) (K, bool, error),
	visit func(layerIdx int, key K, rawVal []byte) error,
) error {
	seen := make(map[K]struct{})
	for i, layerID := range layers {
		prefix := prefixFn(layerID)
		iter, err := r.NewIter(&pebble.IterOptions{
			LowerBound: prefix,
			UpperBound: PrefixUpperBound(prefix),
		})
		if err != nil {
			return err
		}
		for iter.First(); iter.Valid(); iter.Next() {
			k, keep, keyErr := decodeKey(iter.Key())
			if keyErr != nil {
				_ = iter.Close()
				return keyErr
			}
			if !keep {
				continue
			}
			if _, exists := seen[k]; exists {
				continue
			}
			seen[k] = struct{}{}
			val, valErr := iter.ValueAndErr()
			if valErr != nil {
				_ = iter.Close()
				return valErr
			}
			if visitErr := visit(i, k, val); visitErr != nil {
				_ = iter.Close()
				return visitErr
			}
		}
		if closeErr := iter.Close(); closeErr != nil {
			return closeErr
		}
	}
	return nil
}

func overlayReadDir(r pebbleReader, dk diskKeys, layers []uuid.UUID, parent uint64) ([]DirEntry, error) {
	var entries []DirEntry
	err := overlayScanFirstWins(
		r,
		layers,
		func(layerID uuid.UUID) []byte { return dk.LayerEntryPrefix(layerID, parent) },
		func(rawKey []byte) (string, bool, error) {
			_, _, nameBytes, decKeyErr := dk.DecodeLayerEntryKey(rawKey)
			if decKeyErr != nil {
				return "", false, decKeyErr
			}
			return string(nameBytes), true, nil
		},
		func(_ int, name string, rawVal []byte) error {
			tag, payload, decErr := DecodeEnvelope(rawVal)
			if decErr != nil {
				return decErr
			}
			if tag == TagTombstone {
				return nil
			}
			ent, entErr := DecodeEntry(payload)
			if entErr != nil {
				return entErr
			}
			entries = append(entries, DirEntry{
				Name: name,
				Ino:  ent.Ino,
				Mode: ent.Mode,
			})
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(entries, func(a, b DirEntry) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return entries, nil
}

func overlayListXattr(r pebbleReader, dk diskKeys, layers []uuid.UUID, ino uint64) ([]string, error) {
	var names []string
	err := overlayScanFirstWins(
		r,
		layers,
		func(layerID uuid.UUID) []byte { return dk.LayerXattrPrefix(layerID, ino) },
		func(rawKey []byte) (string, bool, error) {
			_, _, nameBytes, decKeyErr := dk.DecodeLayerXattrKey(rawKey)
			if decKeyErr != nil {
				return "", false, decKeyErr
			}
			return string(nameBytes), true, nil
		},
		func(_ int, name string, rawVal []byte) error {
			tag, _, decErr := DecodeEnvelope(rawVal)
			if decErr != nil {
				return decErr
			}
			if tag == TagTombstone {
				return nil
			}
			names = append(names, name)
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	return names, nil
}

func saturatingSub(a, b uint64) uint64 {
	if a <= b {
		return 0
	}
	return a - b
}

func applySignedDelta(base uint64, delta int64) uint64 {
	if delta >= 0 {
		return base + uint64(delta)
	}
	return saturatingSub(base, uint64(-delta))
}

func layerHasAnyKey(r pebbleReader, dk diskKeys, layerID uuid.UUID) (bool, error) {
	start, end := dk.LayerRangeBounds(layerID)
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	})
	if err != nil {
		return false, err
	}
	has := iter.First()
	if closeErr := iter.Close(); closeErr != nil {
		return false, closeErr
	}
	return has, nil
}

func (d *DiskStore) readRegularExtentsCursor(
	snap *pebble.Snapshot,
	cursor *branchLayerCursor,
	inode Inode,
	offset int64,
	size int,
	dst []byte,
) ([]byte, error) {
	if size == 0 || uint64(offset) >= inode.Size {
		return []byte{}, nil
	}
	end := min(uint64(offset)+uint64(size), inode.Size)
	outLen := int(end - uint64(offset))
	var out []byte
	if cap(dst) >= outLen {
		out = dst[:outLen]
		clear(out)
	} else {
		out = make([]byte, outLen)
	}

	gaps := []logicalGap{{start: uint64(offset), end: end}}
	for idx := 0; len(gaps) > 0; idx++ {
		layerID, ok, err := cursor.nextLayerAt(idx)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		gaps, err = readExtentsFromLayerInto(snap, d.keys, d.packs, layerID, inode.Ino, uint64(offset), out, gaps)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (d *DiskStore) readRegularExtentsLayers(
	snap *pebble.Snapshot,
	layers []uuid.UUID,
	inode Inode,
	offset int64,
	size int,
	dst []byte,
) ([]byte, error) {
	if size == 0 || uint64(offset) >= inode.Size {
		return []byte{}, nil
	}
	end := min(uint64(offset)+uint64(size), inode.Size)
	outLen := int(end - uint64(offset))
	var out []byte
	if cap(dst) >= outLen {
		out = dst[:outLen]
		clear(out)
	} else {
		out = make([]byte, outLen)
	}

	gaps := []logicalGap{{start: uint64(offset), end: end}}
	for _, layerID := range layers {
		if len(gaps) == 0 {
			break
		}
		var err error
		gaps, err = readExtentsFromLayerInto(snap, d.keys, d.packs, layerID, inode.Ino, uint64(offset), out, gaps)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (d *DiskStore) readDataFromLayers(snap *pebble.Snapshot, layers []uuid.UUID, ino uint64, offset int64, size int) ([]byte, error) {
	if offset < 0 || size < 0 {
		return nil, ErrInvalid
	}
	inode, err := overlayGetInode(snap, d.keys, layers, ino)
	if err != nil {
		return nil, err
	}
	switch inode.Mode & ModeTypeMask {
	case ModeDir:
		return nil, ErrIsDir
	case ModeRegular:
	default:
		return nil, ErrInvalid
	}
	return d.readRegularExtentsLayers(snap, layers, inode, offset, size, nil)
}

func (d *DiskStore) GetAttr(_ context.Context, branch string, ino uint64) (Inode, error) {
	if d.closing.Load() {
		return Inode{}, ErrClosed
	}
	if err := d.requireWorkspace("GetAttr"); err != nil {
		return Inode{}, err
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	bm, err := readBranchMeta(snap, d.keys, branch)
	if err != nil {
		return Inode{}, err
	}
	var cursor branchLayerCursor
	d.initBranchCursor(&cursor, snap, bm, snapGen)
	return cursor.getInode(ino)
}

func (d *DiskStore) Lookup(_ context.Context, branch string, parentIno uint64, name string) (entry Entry, got Inode, lookupErr error) {
	if d.closing.Load() {
		return Entry{}, Inode{}, ErrClosed
	}
	if err := d.requireWorkspace("Lookup"); err != nil {
		return Entry{}, Inode{}, err
	}
	if parentIno == 0 || parentIno > math.MaxInt64 {
		return Entry{}, Inode{}, ErrInvalid
	}
	if len(name) > MaxFileNameBytes {
		return Entry{}, Inode{}, ErrNameTooLong
	}
	if strings.ContainsRune(name, '/') || strings.ContainsRune(name, '\x00') {
		return Entry{}, Inode{}, ErrInvalid
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	bm, err := readBranchMeta(snap, d.keys, branch)
	if err != nil {
		return Entry{}, Inode{}, err
	}
	var cursor branchLayerCursor
	d.initBranchCursor(&cursor, snap, bm, snapGen)

	parent, err := cursor.getInode(parentIno)
	if err != nil {
		return Entry{}, Inode{}, err
	}
	if parent.Mode&ModeTypeMask != ModeDir {
		return Entry{}, Inode{}, ErrNotDir
	}
	if parent.Nlink == 0 {
		return Entry{}, Inode{}, ErrNotFound
	}
	if name == "" {
		return Entry{}, Inode{}, ErrNotFound
	}
	if name == "." {
		return Entry{Ino: parent.Ino, Mode: parent.Mode}, parent, nil
	}
	if name == ".." {
		if parentIno == RootIno {
			return Entry{Ino: parent.Ino, Mode: parent.Mode}, parent, nil
		}
		if parent.ParentIno == 0 || parent.ParentIno == parentIno {
			return Entry{}, Inode{}, ErrNotFound
		}
		grandparent, gpErr := cursor.getInode(parent.ParentIno)
		if gpErr != nil {
			return Entry{}, Inode{}, gpErr
		}
		if grandparent.Nlink == 0 {
			return Entry{}, Inode{}, ErrNotFound
		}
		return Entry{Ino: grandparent.Ino, Mode: grandparent.Mode}, grandparent, nil
	}
	ent, err := cursor.getEntry(parentIno, []byte(name))
	if err != nil {
		return Entry{}, Inode{}, err
	}
	inode, err := cursor.getInode(ent.Ino)
	if err != nil {
		return Entry{}, Inode{}, err
	}
	if inode.Nlink == 0 {
		return Entry{}, Inode{}, ErrNotFound
	}
	return ent, inode, nil
}

func (d *DiskStore) ReadDir(_ context.Context, branch string, parentIno uint64) ([]DirEntry, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("ReadDir"); err != nil {
		return nil, err
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	dk := d.keys
	_, layers, err := d.resolveBranchLayersWithGen(snap, branch, snapGen)
	if err != nil {
		return nil, err
	}
	parent, err := overlayGetInode(snap, dk, layers, parentIno)
	if err != nil {
		return nil, err
	}
	if parent.Mode&ModeTypeMask != ModeDir {
		return nil, ErrNotDir
	}
	return overlayReadDir(snap, dk, layers, parentIno)
}

func (d *DiskStore) Readlink(_ context.Context, branch string, ino uint64) ([]byte, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("Readlink"); err != nil {
		return nil, err
	}
	if ino == 0 || ino > math.MaxInt64 {
		return nil, ErrInvalid
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	bm, err := readBranchMeta(snap, d.keys, branch)
	if err != nil {
		return nil, err
	}
	var cursor branchLayerCursor
	d.initBranchCursor(&cursor, snap, bm, snapGen)

	inode, err := cursor.getInode(ino)
	if err != nil {
		return nil, err
	}
	if inode.Mode&ModeTypeMask != ModeSymlink {
		return nil, ErrInvalid
	}
	return append([]byte(nil), inode.SymlinkTarget...), nil
}

func (d *DiskStore) ReadDirPage(_ context.Context, branch string, parentIno, offset uint64, limit uint32) ([]DirEntry, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("ReadDirPage"); err != nil {
		return nil, err
	}
	if parentIno == 0 || parentIno > math.MaxInt64 || limit == 0 || limit > MaxReadDirLimit || offset > math.MaxInt64 {
		return nil, ErrInvalid
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	dk := d.keys
	_, layers, err := d.resolveBranchLayersWithGen(snap, branch, snapGen)
	if err != nil {
		return nil, err
	}
	dir, err := overlayGetInode(snap, dk, layers, parentIno)
	if err != nil {
		return nil, err
	}
	if dir.Mode&ModeTypeMask != ModeDir {
		return nil, ErrNotDir
	}
	if dir.Nlink == 0 {
		return []DirEntry{}, nil
	}

	maxCount := int(limit)
	entries := make([]DirEntry, 0, min(maxCount, 16))
	if offset < 1 && len(entries) < maxCount {
		entries = append(entries, DirEntry{
			Name:       ".",
			Ino:        dir.Ino,
			Mode:       dir.Mode,
			NextOffset: 1,
		})
	}
	if offset < 2 && len(entries) < maxCount {
		dotDotIno := dir.Ino
		dotDotMode := dir.Mode
		if parentIno != RootIno && dir.ParentIno > 0 {
			parent, readErr := overlayGetInode(snap, dk, layers, dir.ParentIno)
			if readErr == nil {
				dotDotIno = parent.Ino
				dotDotMode = parent.Mode
			} else if !errors.Is(readErr, ErrNotFound) {
				return nil, readErr
			}
		}
		entries = append(entries, DirEntry{
			Name:       "..",
			Ino:        dotDotIno,
			Mode:       dotDotMode,
			NextOffset: 2,
		})
	}
	if len(entries) == maxCount {
		return entries, nil
	}

	children, err := overlayReadDir(snap, dk, layers, parentIno)
	if err != nil {
		return nil, err
	}
	var skip uint64
	if offset > 2 {
		skip = offset - 2
	}
	if skip >= uint64(len(children)) {
		return entries, nil
	}
	next := max(offset, uint64(2))
	for _, ch := range children[skip:] {
		if len(entries) >= maxCount {
			break
		}
		next++
		entries = append(entries, DirEntry{
			Name:       ch.Name,
			Ino:        ch.Ino,
			Mode:       ch.Mode,
			NextOffset: next,
		})
	}
	return entries, nil
}

func (d *DiskStore) ReadDirPlus(_ context.Context, branch string, parentIno, offset uint64, limit uint32) ([]DirEntryPlus, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("ReadDirPlus"); err != nil {
		return nil, err
	}
	if parentIno == 0 || parentIno > math.MaxInt64 || limit == 0 || limit > MaxReadDirLimit || offset > math.MaxInt64 {
		return nil, ErrInvalid
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	dk := d.keys
	_, layers, err := d.resolveBranchLayersWithGen(snap, branch, snapGen)
	if err != nil {
		return nil, err
	}
	dir, err := overlayGetInode(snap, dk, layers, parentIno)
	if err != nil {
		return nil, err
	}
	if dir.Mode&ModeTypeMask != ModeDir {
		return nil, ErrNotDir
	}
	if dir.Nlink == 0 {
		return []DirEntryPlus{}, nil
	}

	maxCount := int(limit)
	entries := make([]DirEntryPlus, 0, min(maxCount, 16))
	if offset < 1 && len(entries) < maxCount {
		entries = append(entries, DirEntryPlus{
			Name:       ".",
			Ino:        dir.Ino,
			Mode:       dir.Mode,
			NextOffset: 1,
			Inode:      dir,
		})
	}
	if offset < 2 && len(entries) < maxCount {
		dotDot := dir
		if parentIno != RootIno && dir.ParentIno > 0 {
			parent, readErr := overlayGetInode(snap, dk, layers, dir.ParentIno)
			if readErr == nil {
				dotDot = parent
			} else if !errors.Is(readErr, ErrNotFound) {
				return nil, readErr
			}
		}
		entries = append(entries, DirEntryPlus{
			Name:       "..",
			Ino:        dotDot.Ino,
			Mode:       dotDot.Mode,
			NextOffset: 2,
			Inode:      dotDot,
		})
	}
	if len(entries) == maxCount {
		return entries, nil
	}

	children, err := overlayReadDir(snap, dk, layers, parentIno)
	if err != nil {
		return nil, err
	}
	var skip uint64
	if offset > 2 {
		skip = offset - 2
	}
	if skip >= uint64(len(children)) {
		return entries, nil
	}
	next := max(offset, uint64(2))
	for _, ch := range children[skip:] {
		if len(entries) >= maxCount {
			break
		}
		next++
		childInode, getErr := overlayGetInode(snap, dk, layers, ch.Ino)
		if errors.Is(getErr, ErrNotFound) {
			continue
		}
		if getErr != nil {
			return nil, getErr
		}
		if childInode.Nlink == 0 {
			continue
		}
		entries = append(entries, DirEntryPlus{
			Name:       ch.Name,
			Ino:        childInode.Ino,
			Mode:       childInode.Mode,
			NextOffset: next,
			Inode:      childInode,
		})
	}
	return entries, nil
}

type dirMergeItem struct {
	layerIdx int
	iter     *pebble.Iterator
	name     []byte
}

type dirMergeHeap []*dirMergeItem

func (h dirMergeHeap) Len() int { return len(h) }

func (h dirMergeHeap) Less(i, j int) bool {
	if order := bytes.Compare(h[i].name, h[j].name); order != 0 {
		return order < 0
	}
	return h[i].layerIdx < h[j].layerIdx
}

func (h dirMergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *dirMergeHeap) Push(x any) {
	item, ok := x.(*dirMergeItem)
	if !ok {
		return
	}
	*h = append(*h, item)
}

func (h *dirMergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

func extractLayerEntryName(rawKey []byte) ([]byte, error) {
	if len(rawKey) < LayerEntryPrefixLen || rawKey[33] != ':' {
		return nil, ErrInvalidKey
	}
	return rawKey[LayerEntryPrefixLen:], nil
}

func advanceDirMergeHead(h *dirMergeHeap) error {
	head := (*h)[0]
	if head.iter.Next() {
		name, err := extractLayerEntryName(head.iter.Key())
		if err != nil {
			return err
		}
		head.name = name
		heap.Fix(h, 0)
		return nil
	}
	if err := head.iter.Error(); err != nil {
		return err
	}
	heap.Pop(h)
	return nil
}

func initLayerInodeKeyBuf(buf *[LayerInodeKeyLen]byte) {
	copy(buf[0:2], layerKeyPrefixBytes)
	copy(buf[18:25], layerInodeTagBytes)
}

func overlayGetInodeWithBuf(r pebbleReader, layers []uuid.UUID, ino uint64, keyBuf *[LayerInodeKeyLen]byte) (Inode, error) {
	if ino == 0 {
		return Inode{}, ErrInvalid
	}
	keyBuf[25] = byte(ino >> 56)
	keyBuf[26] = byte(ino >> 48)
	keyBuf[27] = byte(ino >> 40)
	keyBuf[28] = byte(ino >> 32)
	keyBuf[29] = byte(ino >> 24)
	keyBuf[30] = byte(ino >> 16)
	keyBuf[31] = byte(ino >> 8)
	keyBuf[32] = byte(ino)
	for _, layerID := range layers {
		copy(keyBuf[2:18], layerID[:])
		val, closer, getErr := r.Get(keyBuf[:])
		if errors.Is(getErr, pebble.ErrNotFound) {
			continue
		}
		if getErr != nil {
			return Inode{}, getErr
		}
		tag, payload, decErr := DecodeEnvelope(val)
		var inode Inode
		if decErr == nil && tag != TagTombstone {
			inode, decErr = DecodeInode(payload)
		}
		closeErr := closer.Close()
		if decErr != nil || closeErr != nil {
			return Inode{}, errors.Join(decErr, closeErr)
		}
		if tag == TagTombstone {
			return Inode{}, ErrNotFound
		}
		return inode, nil
	}
	return Inode{}, ErrNotFound
}

type pendingDirEntry struct {
	name     string
	ino      uint64
	resolved bool
	live     bool
	inode    Inode
}

func resolveDirBatchInodes(
	snap *pebble.Snapshot,
	layers []uuid.UUID,
	batch []pendingDirEntry,
) (retErr error) {
	if len(batch) == 0 {
		return nil
	}
	order := make([]int, len(batch))
	for i := range batch {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		if batch[a].ino < batch[b].ino {
			return -1
		}
		if batch[a].ino > batch[b].ino {
			return 1
		}
		return a - b
	})

	iter, err := snap.NewIter(nil)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := iter.Close(); closeErr != nil && retErr == nil {
			retErr = closeErr
		}
	}()

	var keyBuf [LayerInodeKeyLen]byte
	initLayerInodeKeyBuf(&keyBuf)
	remaining := len(batch)

	for _, layerID := range layers {
		if remaining == 0 {
			break
		}
		copy(keyBuf[2:18], layerID[:])
		layerPrefix := keyBuf[:25]

		var curKey []byte
		var curIno uint64
		valid := false

		for pos := 0; pos < len(order); pos++ {
			idx := order[pos]
			if batch[idx].resolved {
				continue
			}
			targetIno := batch[idx].ino
			if !valid || curIno < targetIno {
				if valid && curIno+1 == targetIno {
					valid = iter.Next()
				} else {
					binary.BigEndian.PutUint64(keyBuf[25:33], targetIno)
					valid = iter.SeekGE(keyBuf[:])
				}
				if !valid {
					if iterErr := iter.Error(); iterErr != nil {
						return iterErr
					}
					break
				}
				curKey = iter.Key()
				if len(curKey) != LayerInodeKeyLen || !bytes.Equal(curKey[:25], layerPrefix) {
					break
				}
				curIno = binary.BigEndian.Uint64(curKey[25:33])
				if curIno < targetIno {
					binary.BigEndian.PutUint64(keyBuf[25:33], targetIno)
					valid = iter.SeekGE(keyBuf[:])
					if !valid {
						if iterErr := iter.Error(); iterErr != nil {
							return iterErr
						}
						break
					}
					curKey = iter.Key()
					if len(curKey) != LayerInodeKeyLen || !bytes.Equal(curKey[:25], layerPrefix) {
						break
					}
					curIno = binary.BigEndian.Uint64(curKey[25:33])
				}
			}

			if curIno != targetIno {
				continue
			}

			val, valErr := iter.ValueAndErr()
			if valErr != nil {
				return valErr
			}
			tag, payload, decErr := DecodeEnvelope(val)
			if decErr != nil {
				return decErr
			}
			var decoded Inode
			live := false
			if tag != TagTombstone {
				decoded, decErr = DecodeInode(payload)
				if decErr != nil {
					return decErr
				}
				live = decoded.Nlink > 0
			}
			for ; pos < len(order) && batch[order[pos]].ino == targetIno; pos++ {
				j := order[pos]
				if batch[j].resolved {
					continue
				}
				batch[j].resolved = true
				batch[j].live = live
				batch[j].inode = decoded
				remaining--
			}
			pos--
		}
	}
	return nil
}

func openDirMergeHeap(
	snap *pebble.Snapshot,
	dk diskKeys,
	layers []uuid.UUID,
	parentIno uint64,
	startAfterName string,
) (h dirMergeHeap, iters []*pebble.Iterator, retErr error) {
	iters = make([]*pebble.Iterator, 0, len(layers))
	var seekSuffix []byte
	if startAfterName != "" {
		seekSuffix = make([]byte, len(startAfterName)+1)
		copy(seekSuffix, startAfterName)
	}

	h = make(dirMergeHeap, 0, len(layers))
	for i, layerID := range layers {
		prefix := dk.LayerEntryPrefix(layerID, parentIno)
		iter, iterErr := snap.NewIter(&pebble.IterOptions{
			LowerBound: prefix,
			UpperBound: PrefixUpperBound(prefix),
		})
		if iterErr != nil {
			for _, opened := range iters {
				_ = opened.Close()
			}
			return nil, nil, iterErr
		}
		iters = append(iters, iter)

		var valid bool
		if len(seekSuffix) == 0 {
			valid = iter.First()
		} else {
			valid = iter.SeekGE(dk.LayerEntryKey(layerID, parentIno, seekSuffix))
		}
		if !valid {
			if iterErr := iter.Error(); iterErr != nil {
				for _, opened := range iters {
					_ = opened.Close()
				}
				return nil, nil, iterErr
			}
			continue
		}
		name, keyErr := extractLayerEntryName(iter.Key())
		if keyErr != nil {
			for _, opened := range iters {
				_ = opened.Close()
			}
			return nil, nil, keyErr
		}
		h = append(h, &dirMergeItem{
			layerIdx: i,
			iter:     iter,
			name:     name,
		})
	}
	heap.Init(&h)
	return h, iters, nil
}

func (d *DiskStore) ReadDirAfter(ctx context.Context, branch string, parentIno uint64, startAfterName string, limit uint32) (entries []DirEntry, retErr error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("ReadDirAfter"); err != nil {
		return nil, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if parentIno == 0 || parentIno > math.MaxInt64 || limit == 0 {
		return nil, ErrInvalid
	}
	if limit > MaxReadDirAfterLimit {
		limit = MaxReadDirAfterLimit
	}

	snap, snapGen := d.newReadSnapshot()
	defer func() {
		if closeErr := snap.Close(); closeErr != nil && retErr == nil {
			retErr = closeErr
		}
	}()

	dk := d.keys
	_, layers, err := d.resolveBranchLayersWithGen(snap, branch, snapGen)
	if err != nil {
		return nil, err
	}
	var inodeKeyBuf [LayerInodeKeyLen]byte
	initLayerInodeKeyBuf(&inodeKeyBuf)
	dir, err := overlayGetInodeWithBuf(snap, layers, parentIno, &inodeKeyBuf)
	if err != nil {
		return nil, err
	}
	if dir.Mode&ModeTypeMask != ModeDir {
		return nil, ErrNotDir
	}
	if dir.Nlink == 0 {
		return []DirEntry{}, nil
	}

	h, iters, err := openDirMergeHeap(snap, dk, layers, parentIno, startAfterName)
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, it := range iters {
			if closeErr := it.Close(); closeErr != nil && retErr == nil {
				retErr = closeErr
			}
		}
	}()

	maxCount := int(limit)
	entries = make([]DirEntry, 0, min(maxCount, 64))
	for len(h) > 0 && len(entries) < maxCount {
		top := h[0]
		curName := string(top.name)
		val, valErr := top.iter.ValueAndErr()
		if valErr != nil {
			return nil, valErr
		}
		tag, payload, envErr := DecodeEnvelope(val)
		if envErr != nil {
			return nil, envErr
		}
		var ent Entry
		if tag != TagTombstone {
			ent, err = DecodeEntry(payload)
			if err != nil {
				return nil, err
			}
		}
		if advErr := advanceDirMergeHead(&h); advErr != nil {
			return nil, advErr
		}
		for len(h) > 0 && string(h[0].name) == curName {
			if advErr := advanceDirMergeHead(&h); advErr != nil {
				return nil, advErr
			}
		}
		if tag == TagTombstone {
			continue
		}
		entries = append(entries, DirEntry{
			Name: curName,
			Ino:  ent.Ino,
			Mode: ent.Mode,
		})
	}
	return entries, nil
}

func (d *DiskStore) ReadDirPlusAfter(ctx context.Context, branch string, parentIno uint64, startAfterName string, limit uint32) (entries []DirEntryPlus, retErr error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("ReadDirPlusAfter"); err != nil {
		return nil, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if parentIno == 0 || parentIno > math.MaxInt64 || limit == 0 {
		return nil, ErrInvalid
	}
	if limit > MaxReadDirAfterLimit {
		limit = MaxReadDirAfterLimit
	}

	snap, snapGen := d.newReadSnapshot()
	defer func() {
		if closeErr := snap.Close(); closeErr != nil && retErr == nil {
			retErr = closeErr
		}
	}()

	dk := d.keys
	_, layers, err := d.resolveBranchLayersWithGen(snap, branch, snapGen)
	if err != nil {
		return nil, err
	}
	var inodeKeyBuf [LayerInodeKeyLen]byte
	initLayerInodeKeyBuf(&inodeKeyBuf)
	dir, err := overlayGetInodeWithBuf(snap, layers, parentIno, &inodeKeyBuf)
	if err != nil {
		return nil, err
	}
	if dir.Mode&ModeTypeMask != ModeDir {
		return nil, ErrNotDir
	}
	if dir.Nlink == 0 {
		return []DirEntryPlus{}, nil
	}

	h, iters, err := openDirMergeHeap(snap, dk, layers, parentIno, startAfterName)
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, it := range iters {
			if closeErr := it.Close(); closeErr != nil && retErr == nil {
				retErr = closeErr
			}
		}
	}()

	maxCount := int(limit)
	entries = make([]DirEntryPlus, 0, min(maxCount, 64))
	pending := make([]pendingDirEntry, 0, maxCount)

	for len(h) > 0 && len(entries) < maxCount {
		need := maxCount - len(entries)
		pending = pending[:0]
		for len(h) > 0 && len(pending) < need {
			top := h[0]
			curName := string(top.name)
			val, valErr := top.iter.ValueAndErr()
			if valErr != nil {
				return nil, valErr
			}
			tag, payload, envErr := DecodeEnvelope(val)
			if envErr != nil {
				return nil, envErr
			}
			var ent Entry
			if tag != TagTombstone {
				ent, err = DecodeEntry(payload)
				if err != nil {
					return nil, err
				}
			}
			if advErr := advanceDirMergeHead(&h); advErr != nil {
				return nil, advErr
			}
			for len(h) > 0 && string(h[0].name) == curName {
				if advErr := advanceDirMergeHead(&h); advErr != nil {
					return nil, advErr
				}
			}
			if tag == TagTombstone {
				continue
			}
			pending = append(pending, pendingDirEntry{
				name: curName,
				ino:  ent.Ino,
			})
		}
		if len(pending) == 0 {
			break
		}
		if resErr := resolveDirBatchInodes(snap, layers, pending); resErr != nil {
			return nil, resErr
		}
		for i := range pending {
			item := &pending[i]
			if !item.resolved || !item.live {
				continue
			}
			entries = append(entries, DirEntryPlus{
				Name:  item.name,
				Ino:   item.inode.Ino,
				Mode:  item.inode.Mode,
				Inode: item.inode,
			})
		}
	}
	return entries, nil
}

func (d *DiskStore) GetXattr(_ context.Context, branch string, ino uint64, name string) ([]byte, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("GetXattr"); err != nil {
		return nil, err
	}
	if err := validateXattrName(name); err != nil {
		return nil, err
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	bm, err := readBranchMeta(snap, d.keys, branch)
	if err != nil {
		return nil, err
	}
	var cursor branchLayerCursor
	d.initBranchCursor(&cursor, snap, bm, snapGen)

	inode, err := cursor.getInode(ino)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(name, "user.") && !isAllowedUserXattrFileType(inode.Mode) {
		return nil, ErrNoData
	}
	return cursor.getXattr(ino, []byte(name))
}

func (d *DiskStore) ListXattr(_ context.Context, branch string, ino uint64) ([]string, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("ListXattr"); err != nil {
		return nil, err
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	dk := d.keys
	_, layers, err := d.resolveBranchLayersWithGen(snap, branch, snapGen)
	if err != nil {
		return nil, err
	}
	if _, err = overlayGetInode(snap, dk, layers, ino); err != nil {
		return nil, err
	}
	return overlayListXattr(snap, dk, layers, ino)
}

func (d *DiskStore) Read(ctx context.Context, branch string, ino uint64, offset int64, size int) ([]byte, error) {
	return d.ReadInto(ctx, branch, ino, offset, size, nil)
}

func (d *DiskStore) ReadInto(_ context.Context, branch string, ino uint64, offset int64, size int, dst []byte) ([]byte, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("Read"); err != nil {
		return nil, err
	}
	if offset < 0 || size < 0 {
		return nil, ErrInvalid
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	bm, err := readBranchMeta(snap, d.keys, branch)
	if err != nil {
		return nil, err
	}
	var cursor branchLayerCursor
	d.initBranchCursor(&cursor, snap, bm, snapGen)

	inode, err := cursor.getInode(ino)
	if err != nil {
		return nil, err
	}
	switch inode.Mode & ModeTypeMask {
	case ModeDir:
		return nil, ErrIsDir
	case ModeRegular:
	default:
		return nil, ErrInvalid
	}
	return d.readRegularExtentsCursor(snap, &cursor, inode, offset, size, dst)
}

func (d *DiskStore) GetAttrAtCommit(_ context.Context, commitID uuid.UUID, ino uint64) (Inode, error) {
	if d.closing.Load() {
		return Inode{}, ErrClosed
	}
	if err := d.requireWorkspace("GetAttrAtCommit"); err != nil {
		return Inode{}, err
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	dk := d.keys
	_, layers, err := d.resolveCommitLayersWithGen(snap, commitID, snapGen)
	if err != nil {
		return Inode{}, err
	}
	return overlayGetInode(snap, dk, layers, ino)
}

func (d *DiskStore) LookupAtCommit(_ context.Context, commitID uuid.UUID, parentIno uint64, name string) (entry Entry, got Inode, lookupErr error) {
	if d.closing.Load() {
		return Entry{}, Inode{}, ErrClosed
	}
	if err := d.requireWorkspace("LookupAtCommit"); err != nil {
		return Entry{}, Inode{}, err
	}
	if err := validateName(name); err != nil {
		return Entry{}, Inode{}, err
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	dk := d.keys
	_, layers, err := d.resolveCommitLayersWithGen(snap, commitID, snapGen)
	if err != nil {
		return Entry{}, Inode{}, err
	}
	ent, err := overlayGetEntry(snap, dk, layers, parentIno, []byte(name))
	if err != nil {
		return Entry{}, Inode{}, err
	}
	inode, err := overlayGetInode(snap, dk, layers, ent.Ino)
	if err != nil {
		return Entry{}, Inode{}, err
	}
	return ent, inode, nil
}

func (d *DiskStore) ReadDirAtCommit(_ context.Context, commitID uuid.UUID, parentIno uint64) ([]DirEntry, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("ReadDirAtCommit"); err != nil {
		return nil, err
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	dk := d.keys
	_, layers, err := d.resolveCommitLayersWithGen(snap, commitID, snapGen)
	if err != nil {
		return nil, err
	}
	return overlayReadDir(snap, dk, layers, parentIno)
}

func (d *DiskStore) ReadAtCommit(_ context.Context, commitID uuid.UUID, ino uint64, offset int64, size int) ([]byte, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if err := d.requireWorkspace("ReadAtCommit"); err != nil {
		return nil, err
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	_, layers, err := d.resolveCommitLayersWithGen(snap, commitID, snapGen)
	if err != nil {
		return nil, err
	}
	return d.readDataFromLayers(snap, layers, ino, offset, size)
}

func (d *DiskStore) ReadCommitNode(_ context.Context, commitID uuid.UUID, ino uint64, offset int64, size int) (CommitNodeResult, error) {
	if d.closing.Load() {
		return CommitNodeResult{}, ErrClosed
	}
	if err := d.requireWorkspace("ReadCommitNode"); err != nil {
		return CommitNodeResult{}, err
	}
	if commitID == uuid.Nil || ino == 0 || ino > math.MaxInt64 || offset < 0 || size < 0 {
		return CommitNodeResult{}, ErrInvalid
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	dk := d.keys
	_, layers, err := d.resolveCommitLayersWithGen(snap, commitID, snapGen)
	if err != nil {
		return CommitNodeResult{}, err
	}
	inode, err := overlayGetInode(snap, dk, layers, ino)
	if err != nil {
		return CommitNodeResult{}, err
	}

	switch inode.Mode & ModeTypeMask {
	case ModeDir:
		return CommitNodeResult{}, ErrIsDir
	case ModeSymlink:
		return CommitNodeResult{
			Mode:          inode.Mode,
			FileSize:      inode.Size,
			EOF:           true,
			SymlinkTarget: append([]byte(nil), inode.SymlinkTarget...),
		}, nil
	case ModeRegular:
		data, readErr := d.readRegularExtentsLayers(snap, layers, inode, offset, size, nil)
		if readErr != nil {
			return CommitNodeResult{}, readErr
		}
		eof := uint64(offset) >= inode.Size || uint64(offset)+uint64(len(data)) >= inode.Size
		return CommitNodeResult{
			Mode:     inode.Mode,
			FileSize: inode.Size,
			Data:     data,
			EOF:      eof,
		}, nil
	default:
		return CommitNodeResult{}, ErrInvalid
	}
}

func (d *DiskStore) ReadBranchNode(_ context.Context, branch string, ino uint64, offset int64, size int) (CommitNodeResult, error) {
	if d.closing.Load() {
		return CommitNodeResult{}, ErrClosed
	}
	if err := d.requireWorkspace("ReadBranchNode"); err != nil {
		return CommitNodeResult{}, err
	}
	if branch == "" || ino == 0 || ino > math.MaxInt64 || offset < 0 || size < 0 {
		return CommitNodeResult{}, ErrInvalid
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	bm, err := readBranchMeta(snap, d.keys, branch)
	if err != nil {
		return CommitNodeResult{}, err
	}
	var cursor branchLayerCursor
	d.initBranchCursor(&cursor, snap, bm, snapGen)

	inode, err := cursor.getInode(ino)
	if err != nil {
		return CommitNodeResult{}, err
	}

	switch inode.Mode & ModeTypeMask {
	case ModeDir:
		return CommitNodeResult{}, ErrIsDir
	case ModeSymlink:
		return CommitNodeResult{
			Mode:          inode.Mode,
			FileSize:      inode.Size,
			EOF:           true,
			SymlinkTarget: append([]byte(nil), inode.SymlinkTarget...),
		}, nil
	case ModeRegular:
		data, readErr := d.readRegularExtentsCursor(snap, &cursor, inode, offset, size, nil)
		if readErr != nil {
			return CommitNodeResult{}, readErr
		}
		eof := uint64(offset) >= inode.Size || uint64(offset)+uint64(len(data)) >= inode.Size
		return CommitNodeResult{
			Mode:     inode.Mode,
			FileSize: inode.Size,
			Data:     data,
			EOF:      eof,
		}, nil
	default:
		return CommitNodeResult{}, ErrInvalid
	}
}
