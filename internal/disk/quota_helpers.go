package disk

import (
	"errors"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

func entryQuotaBytes(name string) uint64 {
	return MetadataBaseBytes + uint64(len(name))
}

func xattrQuotaBytes(name string, valueLen int) uint64 {
	return MetadataBaseBytes + uint64(len(name)) + uint64(valueLen)
}

func isEntryLiveInWork(r pebbleReader, dk diskKeys, work uuid.UUID, parentIno uint64, name []byte) (bool, error) {
	tag, _, found, err := readLayerEnvelope(r, dk.LayerEntryKey(work, parentIno, name))
	if err != nil {
		return false, err
	}
	return found && tag == TagLive, nil
}

func readWorkXattrLiveLen(r pebbleReader, dk diskKeys, work uuid.UUID, ino uint64, name []byte) (valLen uint64, live bool, err error) {
	tag, payload, found, readErr := readLayerEnvelope(r, dk.LayerXattrKey(work, ino, name))
	if readErr != nil {
		return 0, false, readErr
	}
	if !found || tag != TagLive {
		return 0, false, nil
	}
	return uint64(len(payload)), true, nil
}

func sumAllWorkXattrBytes(r pebbleReader, dk diskKeys, work uuid.UUID, ino uint64) (uint64, error) {
	prefix := dk.LayerXattrPrefix(work, ino)
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return 0, err
	}
	var total uint64
	for iter.First(); iter.Valid(); iter.Next() {
		_, _, nameBytes, keyErr := dk.DecodeLayerXattrKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return 0, keyErr
		}
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return 0, valErr
		}
		tag, payload, envErr := DecodeEnvelope(val)
		if envErr != nil {
			_ = iter.Close()
			return 0, envErr
		}
		if tag == TagLive {
			total += MetadataBaseBytes + uint64(len(nameBytes)) + uint64(len(payload))
		}
	}
	if closeErr := iter.Close(); closeErr != nil {
		return 0, closeErr
	}
	return total, nil
}

func inodeExistsInAncestors(r pebbleReader, dk diskKeys, ancestorLayers []uuid.UUID, ino uint64) (bool, error) {
	if len(ancestorLayers) == 0 {
		return false, nil
	}
	_, err := overlayGetInode(r, dk, ancestorLayers, ino)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return false, err
}

func cursorInodeInAncestors(r pebbleReader, dk diskKeys, cursor *branchLayerCursor, ino uint64) (bool, error) {
	layers, err := cursor.allLayers()
	if err != nil {
		return false, err
	}
	if len(layers) <= 1 {
		return false, nil
	}
	return inodeExistsInAncestors(r, dk, layers[1:], ino)
}

func countWorkOnlyLiveInodes(r pebbleReader, dk diskKeys, work uuid.UUID, ancestorLayers []uuid.UUID) (uint64, error) {
	if work == uuid.Nil {
		return 0, nil
	}
	prefix := dk.LayerInodePrefix(work)
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return 0, err
	}
	var count uint64
	for iter.First(); iter.Valid(); iter.Next() {
		_, ino, keyErr := dk.DecodeLayerInodeKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return 0, keyErr
		}
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return 0, valErr
		}
		tag, _, envErr := DecodeEnvelope(val)
		if envErr != nil {
			_ = iter.Close()
			return 0, envErr
		}
		if tag != TagLive {
			continue
		}
		inAnc, ancErr := inodeExistsInAncestors(r, dk, ancestorLayers, ino)
		if ancErr != nil {
			_ = iter.Close()
			return 0, ancErr
		}
		if !inAnc {
			count++
		}
	}
	if closeErr := iter.Close(); closeErr != nil {
		return 0, closeErr
	}
	return count, nil
}

func computeUnlinkWorkRelease(
	r pebbleReader,
	dk diskKeys,
	work uuid.UUID,
	cursor *branchLayerCursor,
	parentIno uint64,
	name string,
	target Inode,
	preserveOrphan bool,
) (freedWork, freedInodes uint64, err error) {
	entryLive, err := isEntryLiveInWork(r, dk, work, parentIno, []byte(name))
	if err != nil {
		return 0, 0, err
	}
	if target.Nlink <= 1 && preserveOrphan {
		if !entryLive {
			return 0, 0, nil
		}
		inAnc, ancErr := cursorInodeInAncestors(r, dk, cursor, target.Ino)
		if ancErr != nil {
			return 0, 0, ancErr
		}
		if inAnc {
			return entryQuotaBytes(name), 0, nil
		}
		return uint64(len(name)), 0, nil
	}
	if target.Nlink > 1 {
		if entryLive {
			return entryQuotaBytes(name), 0, nil
		}
		return 0, 0, nil
	}

	inAnc, ancErr := cursorInodeInAncestors(r, dk, cursor, target.Ino)
	if ancErr != nil {
		return 0, 0, ancErr
	}
	if entryLive {
		freedWork += entryQuotaBytes(name)
	}
	if !inAnc {
		freedWork += uint64(len(target.SymlinkTarget))
		freedInodes = 1
	}
	workXattrs, xErr := sumAllWorkXattrBytes(r, dk, work, target.Ino)
	if xErr != nil {
		return 0, 0, xErr
	}
	freedWork += workXattrs
	return freedWork, freedInodes, nil
}

func computeDirDestroyWorkRelease(
	r pebbleReader,
	dk diskKeys,
	work uuid.UUID,
	cursor *branchLayerCursor,
	parentIno uint64,
	name string,
	targetIno uint64,
) (freedWork, freedInodes uint64, err error) {
	entryLive, err := isEntryLiveInWork(r, dk, work, parentIno, []byte(name))
	if err != nil {
		return 0, 0, err
	}
	inAnc, err := cursorInodeInAncestors(r, dk, cursor, targetIno)
	if err != nil {
		return 0, 0, err
	}
	if entryLive {
		freedWork += entryQuotaBytes(name)
	}
	if !inAnc {
		freedInodes = 1
	}
	workXattrs, err := sumAllWorkXattrBytes(r, dk, work, targetIno)
	if err != nil {
		return 0, 0, err
	}
	freedWork += workXattrs
	return freedWork, freedInodes, nil
}
