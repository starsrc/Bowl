package disk

import (
	"context"
	"errors"
	"io"
	"math"
	"sort"
	"strings"

	"github.com/cockroachdb/pebble/v2"
)

type pebbleReader interface {
	Get(key []byte) ([]byte, io.Closer, error)
	NewIter(opts *pebble.IterOptions) (*pebble.Iterator, error)
}

type commitLink struct {
	LayerID  uint64
	ParentID uint64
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

func readCommitMeta(r pebbleReader, dk diskKeys, commitID uint64) (CommitMeta, error) {
	if commitID == 0 {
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

func (d *DiskStore) invalidateCommitCache(commitIDs ...uint64) {
	d.commitCacheMu.Lock()
	d.commitCacheGen.Add(1)
	for _, id := range commitIDs {
		delete(d.commitCache, id)
	}
	d.commitCacheMu.Unlock()
}

func (d *DiskStore) lookupCommitLinkWithGen(r pebbleReader, commitID, snapGen uint64) (commitLink, error) {
	if commitID == 0 {
		return commitLink{}, ErrInvalid
	}
	d.commitCacheMu.RLock()
	if link, ok := d.commitCache[commitID]; ok {
		d.commitCacheMu.RUnlock()
		return link, nil
	}
	d.commitCacheMu.RUnlock()

	cmt, err := readCommitMeta(r, d.keys, commitID)
	if err != nil {
		return commitLink{}, err
	}
	link := commitLink{
		LayerID:  cmt.LayerID,
		ParentID: cmt.ParentID,
	}
	d.commitCacheMu.Lock()
	if d.commitCacheGen.Load() == snapGen {
		d.commitCache[commitID] = link
	}
	d.commitCacheMu.Unlock()
	return link, nil
}

func (d *DiskStore) resolveBranchLayersWithGen(r pebbleReader, branchName string, snapGen uint64) (BranchMeta, []uint64, error) {
	branch, err := readBranchMeta(r, d.keys, branchName)
	if err != nil {
		return BranchMeta{}, nil, err
	}
	layers := make([]uint64, 0, 8)
	if branch.WorkLayerID != 0 {
		layers = append(layers, branch.WorkLayerID)
	}
	commitID := branch.HeadCommitID
	for commitID != 0 {
		link, linkErr := d.lookupCommitLinkWithGen(r, commitID, snapGen)
		if linkErr != nil {
			return BranchMeta{}, nil, linkErr
		}
		if link.LayerID != 0 {
			layers = append(layers, link.LayerID)
		}
		commitID = link.ParentID
	}
	return branch, layers, nil
}

func (d *DiskStore) resolveCommitLayers(r pebbleReader, commitID uint64) (CommitMeta, []uint64, error) {
	return d.resolveCommitLayersWithGen(r, commitID, d.commitCacheGen.Load())
}

func (d *DiskStore) resolveCommitLayersWithGen(r pebbleReader, commitID, snapGen uint64) (CommitMeta, []uint64, error) {
	head, err := readCommitMeta(r, d.keys, commitID)
	if err != nil {
		return CommitMeta{}, nil, err
	}
	layers := make([]uint64, 0, 8)
	if head.LayerID != 0 {
		layers = append(layers, head.LayerID)
	}
	curID := head.ParentID
	for curID != 0 {
		link, linkErr := d.lookupCommitLinkWithGen(r, curID, snapGen)
		if linkErr != nil {
			return CommitMeta{}, nil, linkErr
		}
		if link.LayerID != 0 {
			layers = append(layers, link.LayerID)
		}
		curID = link.ParentID
	}
	return head, layers, nil
}

type branchLayerCursor struct {
	r            pebbleReader
	disk         *DiskStore
	dk           diskKeys
	snapGen      uint64
	nextCommitID uint64
	inlineLayers [8]uint64
	layers       []uint64
}

func (d *DiskStore) initBranchCursor(c *branchLayerCursor, r pebbleReader, bm BranchMeta, snapGen uint64) {
	c.r = r
	c.disk = d
	c.dk = d.keys
	c.snapGen = snapGen
	c.nextCommitID = bm.HeadCommitID
	c.layers = c.inlineLayers[:0]
	if bm.WorkLayerID != 0 {
		c.layers = append(c.layers, bm.WorkLayerID)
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

func (c *branchLayerCursor) getEnvelope(keyFn func(layerID uint64) []byte) (tag byte, payload []byte, found bool, err error) {
	for _, layerID := range c.layers {
		tag, payload, found, err = readLayerEnvelope(c.r, keyFn(layerID))
		if err != nil || found {
			return tag, payload, found, err
		}
	}
	for c.nextCommitID != 0 {
		link, linkErr := c.disk.lookupCommitLinkWithGen(c.r, c.nextCommitID, c.snapGen)
		if linkErr != nil {
			return 0, nil, false, linkErr
		}
		c.nextCommitID = link.ParentID
		if link.LayerID == 0 {
			continue
		}
		c.layers = append(c.layers, link.LayerID)
		tag, payload, found, err = readLayerEnvelope(c.r, keyFn(link.LayerID))
		if err != nil || found {
			return tag, payload, found, err
		}
	}
	return 0, nil, false, nil
}

func (c *branchLayerCursor) allLayers() ([]uint64, error) {
	for c.nextCommitID != 0 {
		link, linkErr := c.disk.lookupCommitLinkWithGen(c.r, c.nextCommitID, c.snapGen)
		if linkErr != nil {
			return nil, linkErr
		}
		c.nextCommitID = link.ParentID
		if link.LayerID != 0 {
			c.layers = append(c.layers, link.LayerID)
		}
	}
	return c.layers, nil
}

func (c *branchLayerCursor) nextLayerAt(idx int) (layerID uint64, ok bool, err error) {
	if idx < len(c.layers) {
		return c.layers[idx], true, nil
	}
	for c.nextCommitID != 0 {
		link, linkErr := c.disk.lookupCommitLinkWithGen(c.r, c.nextCommitID, c.snapGen)
		if linkErr != nil {
			return 0, false, linkErr
		}
		c.nextCommitID = link.ParentID
		if link.LayerID == 0 {
			continue
		}
		c.layers = append(c.layers, link.LayerID)
		if idx < len(c.layers) {
			return c.layers[idx], true, nil
		}
	}
	return 0, false, nil
}

func (c *branchLayerCursor) getInode(ino uint64) (Inode, error) {
	if ino == 0 {
		return Inode{}, ErrInvalid
	}
	tag, payload, found, err := c.getEnvelope(func(layerID uint64) []byte {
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
	tag, payload, found, err := c.getEnvelope(func(layerID uint64) []byte {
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
	tag, payload, found, err := c.getEnvelope(func(layerID uint64) []byte {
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

func overlayGetEnvelope(r pebbleReader, layers []uint64, keyFn func(layerID uint64) []byte) (tag byte, payload []byte, found bool, err error) {
	for _, layerID := range layers {
		tag, payload, found, err = readLayerEnvelope(r, keyFn(layerID))
		if err != nil || found {
			return tag, payload, found, err
		}
	}
	return 0, nil, false, nil
}

func overlayGetInode(r pebbleReader, dk diskKeys, layers []uint64, ino uint64) (Inode, error) {
	if ino == 0 {
		return Inode{}, ErrInvalid
	}
	tag, payload, found, err := overlayGetEnvelope(r, layers, func(layerID uint64) []byte {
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

func overlayGetEntry(r pebbleReader, dk diskKeys, layers []uint64, parent uint64, name []byte) (Entry, error) {
	tag, payload, found, err := overlayGetEnvelope(r, layers, func(layerID uint64) []byte {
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
	layers []uint64,
	prefixFn func(layerID uint64) []byte,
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
			if visitErr := visit(i, k, iter.Value()); visitErr != nil {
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

func overlayReadDir(r pebbleReader, dk diskKeys, layers []uint64, parent uint64) ([]DirEntry, error) {
	var entries []DirEntry
	err := overlayScanFirstWins(
		r,
		layers,
		func(layerID uint64) []byte { return dk.LayerEntryPrefix(layerID, parent) },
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
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name < entries[j].Name
	})
	return entries, nil
}

func overlayListXattr(r pebbleReader, dk diskKeys, layers []uint64, ino uint64) ([]string, error) {
	var names []string
	err := overlayScanFirstWins(
		r,
		layers,
		func(layerID uint64) []byte { return dk.LayerXattrPrefix(layerID, ino) },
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
	sort.Strings(names)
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

func layerHasAnyKey(r pebbleReader, dk diskKeys, layerID uint64) (bool, error) {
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
	layers []uint64,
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

func (d *DiskStore) readDataFromLayers(snap *pebble.Snapshot, layers []uint64, ino uint64, offset int64, size int) ([]byte, error) {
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

func (d *DiskStore) Lookup(_ context.Context, branch string, parentIno uint64, name string) (Entry, Inode, error) {
	if d.closing.Load() {
		return Entry{}, Inode{}, ErrClosed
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

func (d *DiskStore) GetXattr(_ context.Context, branch string, ino uint64, name string) ([]byte, error) {
	if d.closing.Load() {
		return nil, ErrClosed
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

func (d *DiskStore) GetAttrAtCommit(_ context.Context, commitID, ino uint64) (Inode, error) {
	if d.closing.Load() {
		return Inode{}, ErrClosed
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

func (d *DiskStore) LookupAtCommit(_ context.Context, commitID, parentIno uint64, name string) (Entry, Inode, error) {
	if d.closing.Load() {
		return Entry{}, Inode{}, ErrClosed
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

func (d *DiskStore) ReadDirAtCommit(_ context.Context, commitID, parentIno uint64) ([]DirEntry, error) {
	if d.closing.Load() {
		return nil, ErrClosed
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

func (d *DiskStore) ReadAtCommit(_ context.Context, commitID, ino uint64, offset int64, size int) ([]byte, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	_, layers, err := d.resolveCommitLayersWithGen(snap, commitID, snapGen)
	if err != nil {
		return nil, err
	}
	return d.readDataFromLayers(snap, layers, ino, offset, size)
}

func (d *DiskStore) ReadCommitNode(_ context.Context, commitID, ino uint64, offset int64, size int) (CommitNodeResult, error) {
	if d.closing.Load() {
		return CommitNodeResult{}, ErrClosed
	}
	if commitID == 0 || ino == 0 || ino > math.MaxInt64 || offset < 0 || size < 0 {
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
