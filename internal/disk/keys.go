package disk

import (
	"bytes"
	"encoding/binary"
	"time"

	"github.com/google/uuid"
)

const (
	LayerPrefixLen          = 19
	LayerInodeKeyLen        = 33
	LayerEntryPrefixLen     = 34
	LayerXattrPrefixLen     = 34
	LayerOrphanKeyLen       = 34
	LayerExtentAllPrefixLen = 21
	LayerExtentPrefixLen    = 30
	LayerExtentKeyLen       = 38
	LayerParentPrefixLen    = 35
	LayerParentKeyLen       = 43
	MetaCommitKeyLen        = 28
)

var (
	metaDiskKeyBytes      = []byte("meta:disk")
	metaSyncStateKeyBytes = []byte("meta:sync_state")
	metaBranchPrefixBytes = []byte("meta:branch:")
	metaCommitPrefixBytes = []byte("meta:commit:")
	metaMountPrefixBytes  = []byte("meta:mount:")
	layerKeyPrefixBytes   = []byte("l:")
	layerInodeTagBytes    = []byte(":inode:")
	layerEntryTagBytes    = []byte(":entry:")
	layerXattrTagBytes    = []byte(":xattr:")
	layerOrphanTagBytes   = []byte(":orphan:")
	layerExtentTagBytes   = []byte(":e:")
	layerParentTagBytes   = []byte(":parent:")
)

func DiskSplitKey(key []byte) int {
	if len(key) < LayerExtentPrefixLen || key[0] != 'l' || key[1] != ':' || key[18] != ':' {
		return len(key)
	}
	if key[29] == ':' && bytes.Equal(key[18:21], layerExtentTagBytes) {
		return LayerExtentPrefixLen
	}
	if len(key) >= LayerParentPrefixLen && key[34] == ':' && bytes.Equal(key[18:26], layerParentTagBytes) {
		return LayerParentPrefixLen
	}
	if len(key) >= LayerEntryPrefixLen && key[33] == ':' {
		if bytes.Equal(key[18:25], layerEntryTagBytes) || bytes.Equal(key[18:25], layerXattrTagBytes) {
			return LayerEntryPrefixLen
		}
	}
	return len(key)
}

func PrefixUpperBound(prefix []byte) []byte {
	out := append([]byte(nil), prefix...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

func createdAtMicroFromNano(ns int64) int64 {
	return time.Unix(0, ns).UTC().Truncate(time.Microsecond).UnixMicro()
}

type diskKeys struct{}

func newDiskKeys() diskKeys {
	return diskKeys{}
}

func (diskKeys) setLayerID(key []byte, layerID uuid.UUID) {
	copy(key[2:18], layerID[:])
}

func (diskKeys) MetaDiskKey() []byte {
	return append([]byte(nil), metaDiskKeyBytes...)
}

func (diskKeys) MetaSyncStateKey() []byte {
	return append([]byte(nil), metaSyncStateKeyBytes...)
}

func (diskKeys) MetaBranchPrefix() []byte {
	return append([]byte(nil), metaBranchPrefixBytes...)
}

func (diskKeys) MetaBranchKey(name string) []byte {
	out := make([]byte, len(metaBranchPrefixBytes)+len(name))
	copy(out, metaBranchPrefixBytes)
	copy(out[len(metaBranchPrefixBytes):], name)
	return out
}

func (diskKeys) MetaCommitPrefix() []byte {
	return append([]byte(nil), metaCommitPrefixBytes...)
}

func (diskKeys) MetaCommitKey(id uuid.UUID) []byte {
	out := make([]byte, MetaCommitKeyLen)
	copy(out, metaCommitPrefixBytes)
	copy(out[12:28], id[:])
	return out
}

func (diskKeys) DecodeMetaCommitKey(key []byte) (uuid.UUID, error) {
	if len(key) != MetaCommitKeyLen || !bytes.HasPrefix(key, metaCommitPrefixBytes) {
		return uuid.Nil, ErrInvalidKey
	}
	var id uuid.UUID
	copy(id[:], key[12:28])
	return id, nil
}

func (diskKeys) MetaMountPrefix() []byte {
	return append([]byte(nil), metaMountPrefixBytes...)
}

func (diskKeys) MetaMountKey(id string) []byte {
	out := make([]byte, len(metaMountPrefixBytes)+len(id))
	copy(out, metaMountPrefixBytes)
	copy(out[len(metaMountPrefixBytes):], id)
	return out
}

func (diskKeys) LayerRangeBounds(layerID uuid.UUID) (start, end []byte) {
	start = make([]byte, LayerPrefixLen)
	copy(start, layerKeyPrefixBytes)
	copy(start[2:18], layerID[:])
	start[18] = ':'

	end = make([]byte, LayerPrefixLen)
	copy(end, start)
	end[18] = ';'
	return start, end
}

func (diskKeys) LayerExtentAllPrefix(layerID uuid.UUID) []byte {
	out := make([]byte, LayerExtentAllPrefixLen)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:21], layerExtentTagBytes)
	return out
}

func (diskKeys) LayerInodePrefix(layerID uuid.UUID) []byte {
	out := make([]byte, 25)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:25], layerInodeTagBytes)
	return out
}

func (diskKeys) LayerInodeKey(layerID uuid.UUID, ino uint64) []byte {
	out := make([]byte, LayerInodeKeyLen)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:25], layerInodeTagBytes)
	binary.BigEndian.PutUint64(out[25:33], ino)
	return out
}

func (diskKeys) DecodeLayerInodeKey(key []byte) (layerID uuid.UUID, ino uint64, err error) {
	if len(key) != LayerInodeKeyLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[18:25], layerInodeTagBytes) {
		return uuid.Nil, 0, ErrInvalidKey
	}
	copy(layerID[:], key[2:18])
	return layerID, binary.BigEndian.Uint64(key[25:33]), nil
}

func (diskKeys) LayerEntryPrefix(layerID uuid.UUID, parent uint64) []byte {
	out := make([]byte, LayerEntryPrefixLen)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:25], layerEntryTagBytes)
	binary.BigEndian.PutUint64(out[25:33], parent)
	out[33] = ':'
	return out
}

func (diskKeys) LayerEntryKey(layerID uuid.UUID, parent uint64, name []byte) []byte {
	out := make([]byte, LayerEntryPrefixLen+len(name))
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:25], layerEntryTagBytes)
	binary.BigEndian.PutUint64(out[25:33], parent)
	out[33] = ':'
	copy(out[34:], name)
	return out
}

func (diskKeys) DecodeLayerEntryKey(key []byte) (layerID uuid.UUID, parent uint64, name []byte, err error) {
	if len(key) < LayerEntryPrefixLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[18:25], layerEntryTagBytes) || key[33] != ':' {
		return uuid.Nil, 0, nil, ErrInvalidKey
	}
	copy(layerID[:], key[2:18])
	name = append([]byte(nil), key[34:]...)
	return layerID, binary.BigEndian.Uint64(key[25:33]), name, nil
}

func (diskKeys) LayerXattrAllPrefix(layerID uuid.UUID) []byte {
	out := make([]byte, 25)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:25], layerXattrTagBytes)
	return out
}

func (diskKeys) LayerXattrPrefix(layerID uuid.UUID, ino uint64) []byte {
	out := make([]byte, LayerXattrPrefixLen)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:25], layerXattrTagBytes)
	binary.BigEndian.PutUint64(out[25:33], ino)
	out[33] = ':'
	return out
}

func (diskKeys) LayerXattrKey(layerID uuid.UUID, ino uint64, name []byte) []byte {
	out := make([]byte, LayerXattrPrefixLen+len(name))
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:25], layerXattrTagBytes)
	binary.BigEndian.PutUint64(out[25:33], ino)
	out[33] = ':'
	copy(out[34:], name)
	return out
}

func (diskKeys) DecodeLayerXattrKey(key []byte) (layerID uuid.UUID, ino uint64, name []byte, err error) {
	if len(key) < LayerXattrPrefixLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[18:25], layerXattrTagBytes) || key[33] != ':' {
		return uuid.Nil, 0, nil, ErrInvalidKey
	}
	copy(layerID[:], key[2:18])
	name = append([]byte(nil), key[34:]...)
	return layerID, binary.BigEndian.Uint64(key[25:33]), name, nil
}

func (diskKeys) LayerOrphanPrefix(layerID uuid.UUID) []byte {
	out := make([]byte, 26)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:26], layerOrphanTagBytes)
	return out
}

func (diskKeys) LayerOrphanKey(layerID uuid.UUID, ino uint64) []byte {
	out := make([]byte, LayerOrphanKeyLen)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:26], layerOrphanTagBytes)
	binary.BigEndian.PutUint64(out[26:34], ino)
	return out
}

func (diskKeys) DecodeLayerOrphanKey(key []byte) (layerID uuid.UUID, ino uint64, err error) {
	if len(key) != LayerOrphanKeyLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[18:26], layerOrphanTagBytes) {
		return uuid.Nil, 0, ErrInvalidKey
	}
	copy(layerID[:], key[2:18])
	return layerID, binary.BigEndian.Uint64(key[26:34]), nil
}

func (diskKeys) LayerExtentPrefix(layerID uuid.UUID, objID uint64) []byte {
	out := make([]byte, LayerExtentPrefixLen)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:21], layerExtentTagBytes)
	binary.BigEndian.PutUint64(out[21:29], objID)
	out[29] = ':'
	return out
}

func (diskKeys) LayerExtentKey(layerID uuid.UUID, objID, logicalEnd uint64) []byte {
	out := make([]byte, LayerExtentKeyLen)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:21], layerExtentTagBytes)
	binary.BigEndian.PutUint64(out[21:29], objID)
	out[29] = ':'
	binary.BigEndian.PutUint64(out[30:38], logicalEnd)
	return out
}

func (diskKeys) DecodeLayerExtentKey(key []byte) (layerID uuid.UUID, objID, logicalEnd uint64, err error) {
	if len(key) != LayerExtentKeyLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[18:21], layerExtentTagBytes) || key[29] != ':' {
		return uuid.Nil, 0, 0, ErrInvalidKey
	}
	copy(layerID[:], key[2:18])
	return layerID, binary.BigEndian.Uint64(key[21:29]), binary.BigEndian.Uint64(key[30:38]), nil
}

func (diskKeys) LayerParentPrefix(layerID uuid.UUID, ino uint64) []byte {
	out := make([]byte, LayerParentPrefixLen)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:26], layerParentTagBytes)
	binary.BigEndian.PutUint64(out[26:34], ino)
	out[34] = ':'
	return out
}

func (diskKeys) LayerParentKey(layerID uuid.UUID, ino, parentDirIno uint64) []byte {
	out := make([]byte, LayerParentKeyLen)
	copy(out, layerKeyPrefixBytes)
	copy(out[2:18], layerID[:])
	copy(out[18:26], layerParentTagBytes)
	binary.BigEndian.PutUint64(out[26:34], ino)
	out[34] = ':'
	binary.BigEndian.PutUint64(out[35:43], parentDirIno)
	return out
}

func (diskKeys) DecodeLayerParentKey(key []byte) (layerID uuid.UUID, ino, parentDirIno uint64, err error) {
	if len(key) != LayerParentKeyLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[18:26], layerParentTagBytes) || key[34] != ':' {
		return uuid.Nil, 0, 0, ErrInvalidKey
	}
	copy(layerID[:], key[2:18])
	return layerID, binary.BigEndian.Uint64(key[26:34]), binary.BigEndian.Uint64(key[35:43]), nil
}
