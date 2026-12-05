package disk

import (
	"encoding/binary"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/fsmodel"
)

const (
	codecVersion           byte = 1
	diskMetaCodecVersion   byte = 2
	commitMetaCodecVersion byte = 2
)

const (
	EntryValueSize    = fsmodel.EntryValueSize
	InodeHeaderSize   = fsmodel.InodeHeaderSize
	ExtentDataValSize = 25
	ExtentHoleValSize = 5
)

type DiskMeta = fsmodel.DiskMeta

type BranchMeta = fsmodel.BranchMeta

type CommitMeta struct {
	ID             uuid.UUID
	ParentID       uuid.UUID
	MergeParentID  uuid.UUID
	Kind           CommitKind
	OwnedBytes     uint64
	Message        string
	CreatedAt      int64
	StorageLayerID uuid.UUID
}

func (m CommitMeta) EffectiveLayerID() uuid.UUID {
	if m.StorageLayerID != uuid.Nil {
		return m.StorageLayerID
	}
	return m.ID
}

type MountMeta = fsmodel.MountMeta

type MountBranchResult = fsmodel.MountBranchResult

type EvictMountsResult struct {
	EvictedCount    uint32
	EvictedMountIDs []string
	UpdatedBranches []BranchMeta
}

type ControlSnapshot struct {
	Disk       DiskMeta
	UsedBytes  uint64
	UsedInodes uint64
	MaxInodes  uint64
	Branches   []BranchMeta
	Commits    []CommitMeta
	Mounts     []MountMeta
}

type Inode = fsmodel.Inode

type Entry = fsmodel.Entry

type DirEntry = fsmodel.DirEntry

type DirEntryPlus = fsmodel.DirEntryPlus

type CommitNodeResult struct {
	Mode          uint32
	FileSize      uint64
	Data          []byte
	EOF           bool
	SymlinkTarget []byte
}

type ExtentVal struct {
	Tag     byte
	PackID  uuid.UUID
	PackOff uint32
	Length  uint32
}

type Extent struct {
	LogicalStart uint64
	LogicalEnd   uint64
	Val          ExtentVal
}

type GCStats struct {
	PacksScanned       int
	PacksDeleted       int
	ExtentsRelocated   int
	ExtentsCoalesced   int
	CommitsPruned      int
	MountsPruned       int
	SharedRefsReleased int
	BytesReclaimed     uint64
	Skipped            bool
}

type SyncState struct {
	SyncedBranches         map[string]uuid.UUID `json:"synced_branches,omitempty"`
	CommitSSTKeys          map[uuid.UUID]string `json:"commit_sst_keys,omitempty"`
	AttemptedUploadCommits map[uuid.UUID]bool   `json:"attempted_upload_commits,omitempty"`
	PendingDeletePacks     []uuid.UUID          `json:"pending_delete_packs,omitempty"`
}

type StatFSResult = fsmodel.StatFSResult

func EncodeLiveEnvelope(payload []byte) []byte {
	out := make([]byte, 1+len(payload))
	out[0] = TagLive
	copy(out[1:], payload)
	return out
}

func EncodeTombstone() []byte {
	return []byte{TagTombstone}
}

func DecodeEnvelope(raw []byte) (tag byte, payload []byte, err error) {
	if len(raw) == 0 {
		return 0, nil, ErrInvalidValue
	}
	switch raw[0] {
	case TagTombstone:
		if len(raw) != 1 {
			return 0, nil, ErrInvalidValue
		}
		return TagTombstone, nil, nil
	case TagLive:
		if len(raw) == 1 {
			return TagLive, nil, nil
		}
		return TagLive, raw[1:], nil
	default:
		return 0, nil, ErrInvalidValue
	}
}

func EncodeDiskMeta(m DiskMeta) []byte {
	diskIDLen := len(m.DiskID)
	nameLen := len(m.Name)
	defBranchLen := len(m.DefaultBranch)
	out := make([]byte, 1+4+diskIDLen+4+nameLen+4+defBranchLen+38)
	off := 0
	out[off] = diskMetaCodecVersion
	off++
	binary.BigEndian.PutUint32(out[off:off+4], uint32(diskIDLen))
	off += 4
	copy(out[off:off+diskIDLen], m.DiskID)
	off += diskIDLen
	binary.BigEndian.PutUint32(out[off:off+4], uint32(nameLen))
	off += 4
	copy(out[off:off+nameLen], m.Name)
	off += nameLen
	binary.BigEndian.PutUint32(out[off:off+4], uint32(defBranchLen))
	off += 4
	copy(out[off:off+defBranchLen], m.DefaultBranch)
	off += defBranchLen
	binary.BigEndian.PutUint64(out[off:off+8], m.MaxBytes)
	off += 8
	binary.BigEndian.PutUint32(out[off:off+4], m.BlockSize)
	off += 4
	if m.SyncBound {
		out[off] = 1
	}
	off++
	binary.BigEndian.PutUint64(out[off:off+8], uint64(m.CreatedAt))
	off += 8
	binary.BigEndian.PutUint64(out[off:off+8], uint64(m.UpdatedAt))
	off += 8
	out[off] = byte(m.Kind)
	off++
	binary.BigEndian.PutUint64(out[off:off+8], m.VirtualSizeBytes)
	return out
}

func DecodeDiskMeta(b []byte) (DiskMeta, error) {
	if len(b) < 1+4+4+4+29 {
		return DiskMeta{}, ErrInvalidValue
	}
	ver := b[0]
	var trailingLen int
	switch ver {
	case codecVersion:
		trailingLen = 29
	case diskMetaCodecVersion:
		trailingLen = 38
	default:
		return DiskMeta{}, ErrInvalidValue
	}
	off := 1
	diskIDLen := int(binary.BigEndian.Uint32(b[off : off+4]))
	off += 4
	if diskIDLen < 0 || off+diskIDLen+4 > len(b) {
		return DiskMeta{}, ErrInvalidValue
	}
	diskID := string(b[off : off+diskIDLen])
	off += diskIDLen
	nameLen := int(binary.BigEndian.Uint32(b[off : off+4]))
	off += 4
	if nameLen < 0 || off+nameLen+4 > len(b) {
		return DiskMeta{}, ErrInvalidValue
	}
	name := string(b[off : off+nameLen])
	off += nameLen
	defBranchLen := int(binary.BigEndian.Uint32(b[off : off+4]))
	off += 4
	if defBranchLen < 0 || off+defBranchLen+trailingLen != len(b) {
		return DiskMeta{}, ErrInvalidValue
	}
	defBranch := string(b[off : off+defBranchLen])
	off += defBranchLen
	if b[off+12] != 0 && b[off+12] != 1 {
		return DiskMeta{}, ErrInvalidValue
	}
	meta := DiskMeta{
		DiskID:        diskID,
		Name:          name,
		DefaultBranch: defBranch,
		MaxBytes:      binary.BigEndian.Uint64(b[off : off+8]),
		BlockSize:     binary.BigEndian.Uint32(b[off+8 : off+12]),
		SyncBound:     b[off+12] == 1,
		CreatedAt:     int64(binary.BigEndian.Uint64(b[off+13 : off+21])),
		UpdatedAt:     int64(binary.BigEndian.Uint64(b[off+21 : off+29])),
		Kind:          KindWorkspace,
	}
	if ver == diskMetaCodecVersion {
		kind := DiskKind(b[off+29])
		if !isValidDiskKind(kind) {
			return DiskMeta{}, ErrInvalidValue
		}
		meta.Kind = kind
		meta.VirtualSizeBytes = binary.BigEndian.Uint64(b[off+30 : off+38])
	}
	return meta, nil
}

func EncodeBranchMeta(m BranchMeta) []byte {
	return fsmodel.EncodeBranchMeta(m)
}

func DecodeBranchMeta(b []byte) (BranchMeta, error) {
	return fsmodel.DecodeBranchMeta(b)
}

func EncodeCommitMeta(m CommitMeta) []byte {
	msgLen := len(m.Message)
	out := make([]byte, 86+msgLen)
	out[0] = commitMetaCodecVersion
	copy(out[1:17], m.ID[:])
	copy(out[17:33], m.ParentID[:])
	copy(out[33:49], m.MergeParentID[:])
	out[49] = byte(m.Kind)
	binary.BigEndian.PutUint64(out[50:58], m.OwnedBytes)
	binary.BigEndian.PutUint64(out[58:66], uint64(m.CreatedAt))
	binary.BigEndian.PutUint32(out[66:70], uint32(msgLen))
	copy(out[70:70+msgLen], m.Message)
	copy(out[70+msgLen:86+msgLen], m.StorageLayerID[:])
	return out
}

func DecodeCommitMeta(b []byte) (CommitMeta, error) {
	if len(b) < 70 {
		return CommitMeta{}, ErrInvalidValue
	}
	ver := b[0]
	var trailingLen int
	switch ver {
	case codecVersion:
		trailingLen = 0
	case commitMetaCodecVersion:
		trailingLen = 16
	default:
		return CommitMeta{}, ErrInvalidValue
	}
	msgLen := int(binary.BigEndian.Uint32(b[66:70]))
	if msgLen < 0 || 70+msgLen+trailingLen != len(b) {
		return CommitMeta{}, ErrInvalidValue
	}
	var id, parentID, mergeParentID, storageLayerID uuid.UUID
	copy(id[:], b[1:17])
	copy(parentID[:], b[17:33])
	copy(mergeParentID[:], b[33:49])
	if ver == commitMetaCodecVersion {
		copy(storageLayerID[:], b[70+msgLen:86+msgLen])
	}
	return CommitMeta{
		ID:             id,
		ParentID:       parentID,
		MergeParentID:  mergeParentID,
		Kind:           CommitKind(b[49]),
		OwnedBytes:     binary.BigEndian.Uint64(b[50:58]),
		CreatedAt:      int64(binary.BigEndian.Uint64(b[58:66])),
		Message:        string(b[70 : 70+msgLen]),
		StorageLayerID: storageLayerID,
	}, nil
}

func EncodeMountMeta(m MountMeta) []byte {
	return fsmodel.EncodeMountMeta(m)
}

func DecodeMountMeta(b []byte) (MountMeta, error) {
	return fsmodel.DecodeMountMeta(b)
}

func EncodeEntry(e Entry) []byte {
	return fsmodel.EncodeEntry(e)
}

func DecodeEntry(b []byte) (Entry, error) {
	return fsmodel.DecodeEntry(b)
}

func EncodeInode(i Inode) ([]byte, error) {
	return fsmodel.EncodeInode(i)
}

func DecodeInode(b []byte) (Inode, error) {
	return fsmodel.DecodeInode(b)
}

func EncodeExtentVal(v ExtentVal) ([]byte, error) {
	switch v.Tag {
	case TagData:
		if v.PackID == uuid.Nil || v.Length == 0 || v.Length > MaxExtentSize || uint64(v.PackOff)+uint64(v.Length) > uint64(DefaultMaxPackSize) {
			return nil, ErrInvalidValue
		}
		out := make([]byte, ExtentDataValSize)
		out[0] = TagData
		copy(out[1:17], v.PackID[:])
		binary.BigEndian.PutUint32(out[17:21], v.PackOff)
		binary.BigEndian.PutUint32(out[21:25], v.Length)
		return out, nil
	case TagHole:
		if v.Length == 0 {
			return nil, ErrInvalidValue
		}
		out := make([]byte, ExtentHoleValSize)
		out[0] = TagHole
		binary.BigEndian.PutUint32(out[1:5], v.Length)
		return out, nil
	default:
		return nil, ErrInvalidValue
	}
}

func DecodeExtentVal(b []byte) (ExtentVal, error) {
	if len(b) == 0 {
		return ExtentVal{}, ErrInvalidValue
	}
	switch b[0] {
	case TagData:
		if len(b) != ExtentDataValSize {
			return ExtentVal{}, ErrInvalidValue
		}
		var packID uuid.UUID
		copy(packID[:], b[1:17])
		v := ExtentVal{
			Tag:     TagData,
			PackID:  packID,
			PackOff: binary.BigEndian.Uint32(b[17:21]),
			Length:  binary.BigEndian.Uint32(b[21:25]),
		}
		if v.PackID == uuid.Nil || v.Length == 0 || v.Length > MaxExtentSize || uint64(v.PackOff)+uint64(v.Length) > uint64(DefaultMaxPackSize) {
			return ExtentVal{}, ErrInvalidValue
		}
		return v, nil
	case TagHole:
		if len(b) != ExtentHoleValSize {
			return ExtentVal{}, ErrInvalidValue
		}
		length := binary.BigEndian.Uint32(b[1:5])
		if length == 0 {
			return ExtentVal{}, ErrInvalidValue
		}
		return ExtentVal{
			Tag:    TagHole,
			Length: length,
		}, nil
	default:
		return ExtentVal{}, ErrInvalidValue
	}
}
