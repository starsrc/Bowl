package disk

import (
	"bytes"
	"encoding/binary"
	"time"
)

const (
	LayerPrefixLen          = 11
	LayerInodeKeyLen        = 25
	LayerEntryPrefixLen     = 26
	LayerXattrPrefixLen     = 26
	LayerOrphanKeyLen       = 26
	LayerExtentAllPrefixLen = 13
	LayerExtentPrefixLen    = 22
	LayerExtentKeyLen       = 30
	LayerParentPrefixLen    = 27
	LayerParentKeyLen       = 35
	MetaCommitKeyLen        = 20
)

var (
	metaDiskKeyBytes      = []byte("meta:disk")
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
	if len(key) < LayerExtentPrefixLen || key[0] != 'l' || key[1] != ':' || key[10] != ':' {
		return len(key)
	}
	if key[21] == ':' && bytes.Equal(key[10:13], layerExtentTagBytes) {
		return LayerExtentPrefixLen
	}
	if len(key) >= LayerParentPrefixLen && key[26] == ':' && bytes.Equal(key[10:18], layerParentTagBytes) {
		return LayerParentPrefixLen
	}
	if len(key) >= LayerEntryPrefixLen && key[25] == ':' {
		if bytes.Equal(key[10:17], layerEntryTagBytes) || bytes.Equal(key[10:17], layerXattrTagBytes) {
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

func (diskKeys) setLayerID(key []byte, layerID uint64) {
	binary.BigEndian.PutUint64(key[2:10], layerID)
}

func (diskKeys) MetaDiskKey() []byte {
	return append([]byte(nil), metaDiskKeyBytes...)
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

func (diskKeys) MetaCommitKey(id uint64) []byte {
	out := make([]byte, MetaCommitKeyLen)
	copy(out, metaCommitPrefixBytes)
	binary.BigEndian.PutUint64(out[12:20], id)
	return out
}

func (diskKeys) DecodeMetaCommitKey(key []byte) (uint64, error) {
	if len(key) != MetaCommitKeyLen || !bytes.HasPrefix(key, metaCommitPrefixBytes) {
		return 0, ErrInvalidKey
	}
	return binary.BigEndian.Uint64(key[12:20]), nil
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

func (diskKeys) LayerRangeBounds(layerID uint64) (start, end []byte) {
	start = make([]byte, LayerPrefixLen)
	copy(start, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(start[2:10], layerID)
	start[10] = ':'

	end = make([]byte, LayerPrefixLen)
	copy(end, start)
	end[10] = ';'
	return start, end
}

func (diskKeys) LayerExtentAllPrefix(layerID uint64) []byte {
	out := make([]byte, LayerExtentAllPrefixLen)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:13], layerExtentTagBytes)
	return out
}

func (diskKeys) LayerInodePrefix(layerID uint64) []byte {
	out := make([]byte, 17)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:17], layerInodeTagBytes)
	return out
}

func (diskKeys) LayerInodeKey(layerID, ino uint64) []byte {
	out := make([]byte, LayerInodeKeyLen)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:17], layerInodeTagBytes)
	binary.BigEndian.PutUint64(out[17:25], ino)
	return out
}

func (diskKeys) DecodeLayerInodeKey(key []byte) (layerID, ino uint64, err error) {
	if len(key) != LayerInodeKeyLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[10:17], layerInodeTagBytes) {
		return 0, 0, ErrInvalidKey
	}
	return binary.BigEndian.Uint64(key[2:10]), binary.BigEndian.Uint64(key[17:25]), nil
}

func (diskKeys) LayerEntryPrefix(layerID, parent uint64) []byte {
	out := make([]byte, LayerEntryPrefixLen)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:17], layerEntryTagBytes)
	binary.BigEndian.PutUint64(out[17:25], parent)
	out[25] = ':'
	return out
}

func (diskKeys) LayerEntryKey(layerID, parent uint64, name []byte) []byte {
	out := make([]byte, LayerEntryPrefixLen+len(name))
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:17], layerEntryTagBytes)
	binary.BigEndian.PutUint64(out[17:25], parent)
	out[25] = ':'
	copy(out[26:], name)
	return out
}

func (diskKeys) DecodeLayerEntryKey(key []byte) (layerID, parent uint64, name []byte, err error) {
	if len(key) < LayerEntryPrefixLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[10:17], layerEntryTagBytes) || key[25] != ':' {
		return 0, 0, nil, ErrInvalidKey
	}
	name = append([]byte(nil), key[26:]...)
	return binary.BigEndian.Uint64(key[2:10]), binary.BigEndian.Uint64(key[17:25]), name, nil
}

func (diskKeys) LayerXattrPrefix(layerID, ino uint64) []byte {
	out := make([]byte, LayerXattrPrefixLen)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:17], layerXattrTagBytes)
	binary.BigEndian.PutUint64(out[17:25], ino)
	out[25] = ':'
	return out
}

func (diskKeys) LayerXattrKey(layerID, ino uint64, name []byte) []byte {
	out := make([]byte, LayerXattrPrefixLen+len(name))
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:17], layerXattrTagBytes)
	binary.BigEndian.PutUint64(out[17:25], ino)
	out[25] = ':'
	copy(out[26:], name)
	return out
}

func (diskKeys) DecodeLayerXattrKey(key []byte) (layerID, ino uint64, name []byte, err error) {
	if len(key) < LayerXattrPrefixLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[10:17], layerXattrTagBytes) || key[25] != ':' {
		return 0, 0, nil, ErrInvalidKey
	}
	name = append([]byte(nil), key[26:]...)
	return binary.BigEndian.Uint64(key[2:10]), binary.BigEndian.Uint64(key[17:25]), name, nil
}

func (diskKeys) LayerOrphanPrefix(layerID uint64) []byte {
	out := make([]byte, 18)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:18], layerOrphanTagBytes)
	return out
}

func (diskKeys) LayerOrphanKey(layerID, ino uint64) []byte {
	out := make([]byte, LayerOrphanKeyLen)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:18], layerOrphanTagBytes)
	binary.BigEndian.PutUint64(out[18:26], ino)
	return out
}

func (diskKeys) DecodeLayerOrphanKey(key []byte) (layerID, ino uint64, err error) {
	if len(key) != LayerOrphanKeyLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[10:18], layerOrphanTagBytes) {
		return 0, 0, ErrInvalidKey
	}
	return binary.BigEndian.Uint64(key[2:10]), binary.BigEndian.Uint64(key[18:26]), nil
}

func (diskKeys) LayerExtentPrefix(layerID, objID uint64) []byte {
	out := make([]byte, LayerExtentPrefixLen)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:13], layerExtentTagBytes)
	binary.BigEndian.PutUint64(out[13:21], objID)
	out[21] = ':'
	return out
}

func (diskKeys) LayerExtentKey(layerID, objID, logicalEnd uint64) []byte {
	out := make([]byte, LayerExtentKeyLen)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:13], layerExtentTagBytes)
	binary.BigEndian.PutUint64(out[13:21], objID)
	out[21] = ':'
	binary.BigEndian.PutUint64(out[22:30], logicalEnd)
	return out
}

func (diskKeys) DecodeLayerExtentKey(key []byte) (layerID, objID, logicalEnd uint64, err error) {
	if len(key) != LayerExtentKeyLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[10:13], layerExtentTagBytes) || key[21] != ':' {
		return 0, 0, 0, ErrInvalidKey
	}
	return binary.BigEndian.Uint64(key[2:10]), binary.BigEndian.Uint64(key[13:21]), binary.BigEndian.Uint64(key[22:30]), nil
}

func (diskKeys) LayerParentPrefix(layerID, ino uint64) []byte {
	out := make([]byte, LayerParentPrefixLen)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:18], layerParentTagBytes)
	binary.BigEndian.PutUint64(out[18:26], ino)
	out[26] = ':'
	return out
}

func (diskKeys) LayerParentKey(layerID, ino, parentDirIno uint64) []byte {
	out := make([]byte, LayerParentKeyLen)
	copy(out, layerKeyPrefixBytes)
	binary.BigEndian.PutUint64(out[2:10], layerID)
	copy(out[10:18], layerParentTagBytes)
	binary.BigEndian.PutUint64(out[18:26], ino)
	out[26] = ':'
	binary.BigEndian.PutUint64(out[27:35], parentDirIno)
	return out
}

func (diskKeys) DecodeLayerParentKey(key []byte) (layerID, ino, parentDirIno uint64, err error) {
	if len(key) != LayerParentKeyLen || !bytes.HasPrefix(key, layerKeyPrefixBytes) || !bytes.Equal(key[10:18], layerParentTagBytes) || key[26] != ':' {
		return 0, 0, 0, ErrInvalidKey
	}
	return binary.BigEndian.Uint64(key[2:10]), binary.BigEndian.Uint64(key[18:26]), binary.BigEndian.Uint64(key[27:35]), nil
}
