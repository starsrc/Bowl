package disk

import (
	"encoding/binary"
	"math"

	"github.com/google/uuid"
)

const (
	codecVersion         byte = 1
	diskMetaCodecVersion byte = 2
)

const (
	EntryValueSize    = 13
	InodeHeaderSize   = 93
	ExtentDataValSize = 25
	ExtentHoleValSize = 5
)

type DiskMeta struct {
	DiskID           string
	Name             string
	DefaultBranch    string
	MaxBytes         uint64
	BlockSize        uint32
	SyncBound        bool
	CreatedAt        int64
	UpdatedAt        int64
	Kind             DiskKind
	VirtualSizeBytes uint64
}

type BranchMeta struct {
	Name           string
	HeadCommitID   uuid.UUID
	WorkDeltaID    uuid.UUID
	WriterEpoch    uint64
	WorkOwnedBytes uint64
	CreatedAt      int64
	UpdatedAt      int64
}

type CommitMeta struct {
	ID            uuid.UUID
	ParentID      uuid.UUID
	MergeParentID uuid.UUID
	Kind          CommitKind
	OwnedBytes    uint64
	Message       string
	CreatedAt     int64
}

type MountMeta struct {
	ID          string
	BranchName  string
	ReadOnly    bool
	WriterEpoch uint64
	MountedAt   int64
	ExpiresAt   int64
}

type MountBranchResult struct {
	Mount           MountMeta
	RootInode       Inode
	UpdatedBranch   *BranchMeta
	DeletedMountIDs []string
}

type EvictMountsResult struct {
	EvictedCount    uint32
	EvictedMountIDs []string
	UpdatedBranches []BranchMeta
}

type ControlSnapshot struct {
	Disk      DiskMeta
	UsedBytes uint64
	Branches  []BranchMeta
	Commits   []CommitMeta
	Mounts    []MountMeta
}

type Inode struct {
	Ino           uint64
	ParentIno     uint64
	Mode          uint32
	Nlink         uint32
	UID           uint32
	GID           uint32
	Rdev          uint32
	Size          uint64
	Atime         int64
	Mtime         int64
	Ctime         int64
	Flags         uint32
	Generation    uint64
	WriteSeq      uint64
	SymlinkTarget []byte
}

type Entry struct {
	Ino  uint64
	Mode uint32
}

type DirEntry struct {
	Name       string
	Ino        uint64
	Mode       uint32
	NextOffset uint64
}

type DirEntryPlus struct {
	Name       string
	Ino        uint64
	Mode       uint32
	NextOffset uint64
	Inode      Inode
}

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
	PacksScanned     int
	PacksDeleted     int
	ExtentsRelocated int
	ExtentsCoalesced int
	CommitsPruned    int
	MountsPruned     int
	BytesReclaimed   uint64
	Skipped          bool
}

type SyncState struct {
	SyncedBranches         map[string]uuid.UUID `json:"synced_branches,omitempty"`
	CommitSSTKeys          map[uuid.UUID]string `json:"commit_sst_keys,omitempty"`
	AttemptedUploadCommits map[uuid.UUID]bool   `json:"attempted_upload_commits,omitempty"`
	PendingDeletePacks     []uuid.UUID          `json:"pending_delete_packs,omitempty"`
}

type StatFSResult struct {
	TotalBytes uint64
	UsedBytes  uint64
	AvailBytes uint64
	Bsize      uint32
	Frsize     uint32
	Blocks     uint64
	Bfree      uint64
	Bavail     uint64
	Files      uint64
	Ffree      uint64
	Namelen    uint32
}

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
	nameLen := len(m.Name)
	out := make([]byte, 1+4+nameLen+64)
	off := 0
	out[off] = codecVersion
	off++
	binary.BigEndian.PutUint32(out[off:off+4], uint32(nameLen))
	off += 4
	copy(out[off:off+nameLen], m.Name)
	off += nameLen
	copy(out[off:off+16], m.HeadCommitID[:])
	copy(out[off+16:off+32], m.WorkDeltaID[:])
	binary.BigEndian.PutUint64(out[off+32:off+40], m.WriterEpoch)
	binary.BigEndian.PutUint64(out[off+40:off+48], m.WorkOwnedBytes)
	binary.BigEndian.PutUint64(out[off+48:off+56], uint64(m.CreatedAt))
	binary.BigEndian.PutUint64(out[off+56:off+64], uint64(m.UpdatedAt))
	return out
}

func DecodeBranchMeta(b []byte) (BranchMeta, error) {
	if len(b) < 1+4+64 || b[0] != codecVersion {
		return BranchMeta{}, ErrInvalidValue
	}
	nameLen := int(binary.BigEndian.Uint32(b[1:5]))
	if 5+nameLen+64 != len(b) {
		return BranchMeta{}, ErrInvalidValue
	}
	off := 5 + nameLen
	var headID, workID uuid.UUID
	copy(headID[:], b[off:off+16])
	copy(workID[:], b[off+16:off+32])
	return BranchMeta{
		Name:           string(b[5:off]),
		HeadCommitID:   headID,
		WorkDeltaID:    workID,
		WriterEpoch:    binary.BigEndian.Uint64(b[off+32 : off+40]),
		WorkOwnedBytes: binary.BigEndian.Uint64(b[off+40 : off+48]),
		CreatedAt:      int64(binary.BigEndian.Uint64(b[off+48 : off+56])),
		UpdatedAt:      int64(binary.BigEndian.Uint64(b[off+56 : off+64])),
	}, nil
}

func EncodeCommitMeta(m CommitMeta) []byte {
	msgLen := len(m.Message)
	out := make([]byte, 70+msgLen)
	out[0] = codecVersion
	copy(out[1:17], m.ID[:])
	copy(out[17:33], m.ParentID[:])
	copy(out[33:49], m.MergeParentID[:])
	out[49] = byte(m.Kind)
	binary.BigEndian.PutUint64(out[50:58], m.OwnedBytes)
	binary.BigEndian.PutUint64(out[58:66], uint64(m.CreatedAt))
	binary.BigEndian.PutUint32(out[66:70], uint32(msgLen))
	copy(out[70:], m.Message)
	return out
}

func DecodeCommitMeta(b []byte) (CommitMeta, error) {
	if len(b) < 70 || b[0] != codecVersion {
		return CommitMeta{}, ErrInvalidValue
	}
	msgLen := int(binary.BigEndian.Uint32(b[66:70]))
	if 70+msgLen != len(b) {
		return CommitMeta{}, ErrInvalidValue
	}
	var id, parentID, mergeParentID uuid.UUID
	copy(id[:], b[1:17])
	copy(parentID[:], b[17:33])
	copy(mergeParentID[:], b[33:49])
	return CommitMeta{
		ID:            id,
		ParentID:      parentID,
		MergeParentID: mergeParentID,
		Kind:          CommitKind(b[49]),
		OwnedBytes:    binary.BigEndian.Uint64(b[50:58]),
		CreatedAt:     int64(binary.BigEndian.Uint64(b[58:66])),
		Message:       string(b[70:]),
	}, nil
}

func EncodeMountMeta(m MountMeta) []byte {
	idLen := len(m.ID)
	branchLen := len(m.BranchName)
	out := make([]byte, 1+4+idLen+4+branchLen+25)
	off := 0
	out[off] = codecVersion
	off++
	binary.BigEndian.PutUint32(out[off:off+4], uint32(idLen))
	off += 4
	copy(out[off:off+idLen], m.ID)
	off += idLen
	binary.BigEndian.PutUint32(out[off:off+4], uint32(branchLen))
	off += 4
	copy(out[off:off+branchLen], m.BranchName)
	off += branchLen
	if m.ReadOnly {
		out[off] = 1
	}
	off++
	binary.BigEndian.PutUint64(out[off:off+8], m.WriterEpoch)
	binary.BigEndian.PutUint64(out[off+8:off+16], uint64(m.MountedAt))
	binary.BigEndian.PutUint64(out[off+16:off+24], uint64(m.ExpiresAt))
	return out
}

func DecodeMountMeta(b []byte) (MountMeta, error) {
	if len(b) < 1+4+4+25 || b[0] != codecVersion {
		return MountMeta{}, ErrInvalidValue
	}
	off := 1
	idLen := int(binary.BigEndian.Uint32(b[off : off+4]))
	off += 4
	if idLen < 0 || off+idLen+4 > len(b) {
		return MountMeta{}, ErrInvalidValue
	}
	id := string(b[off : off+idLen])
	off += idLen
	branchLen := int(binary.BigEndian.Uint32(b[off : off+4]))
	off += 4
	if branchLen < 0 || off+branchLen+25 != len(b) {
		return MountMeta{}, ErrInvalidValue
	}
	branchName := string(b[off : off+branchLen])
	off += branchLen
	if b[off] != 0 && b[off] != 1 {
		return MountMeta{}, ErrInvalidValue
	}
	readOnly := b[off] == 1
	off++
	return MountMeta{
		ID:          id,
		BranchName:  branchName,
		ReadOnly:    readOnly,
		WriterEpoch: binary.BigEndian.Uint64(b[off : off+8]),
		MountedAt:   int64(binary.BigEndian.Uint64(b[off+8 : off+16])),
		ExpiresAt:   int64(binary.BigEndian.Uint64(b[off+16 : off+24])),
	}, nil
}

func EncodeEntry(e Entry) []byte {
	out := make([]byte, EntryValueSize)
	out[0] = codecVersion
	binary.BigEndian.PutUint64(out[1:9], e.Ino)
	binary.BigEndian.PutUint32(out[9:13], e.Mode)
	return out
}

func DecodeEntry(b []byte) (Entry, error) {
	if len(b) != EntryValueSize || b[0] != codecVersion {
		return Entry{}, ErrInvalidValue
	}
	return Entry{
		Ino:  binary.BigEndian.Uint64(b[1:9]),
		Mode: binary.BigEndian.Uint32(b[9:13]),
	}, nil
}

func EncodeInode(i Inode) ([]byte, error) {
	if uint64(len(i.SymlinkTarget)) > math.MaxUint32 {
		return nil, ErrInvalidValue
	}
	out := make([]byte, InodeHeaderSize+len(i.SymlinkTarget))
	out[0] = codecVersion
	binary.BigEndian.PutUint64(out[1:9], i.Ino)
	binary.BigEndian.PutUint64(out[9:17], i.ParentIno)
	binary.BigEndian.PutUint32(out[17:21], i.Mode)
	binary.BigEndian.PutUint32(out[21:25], i.Nlink)
	binary.BigEndian.PutUint32(out[25:29], i.UID)
	binary.BigEndian.PutUint32(out[29:33], i.GID)
	binary.BigEndian.PutUint32(out[33:37], i.Rdev)
	binary.BigEndian.PutUint64(out[37:45], i.Size)
	binary.BigEndian.PutUint64(out[45:53], uint64(i.Atime))
	binary.BigEndian.PutUint64(out[53:61], uint64(i.Mtime))
	binary.BigEndian.PutUint64(out[61:69], uint64(i.Ctime))
	binary.BigEndian.PutUint32(out[69:73], i.Flags)
	binary.BigEndian.PutUint64(out[73:81], i.Generation)
	binary.BigEndian.PutUint64(out[81:89], i.WriteSeq)
	binary.BigEndian.PutUint32(out[89:93], uint32(len(i.SymlinkTarget)))
	copy(out[93:], i.SymlinkTarget)
	return out, nil
}

func DecodeInode(b []byte) (Inode, error) {
	if len(b) < InodeHeaderSize || b[0] != codecVersion {
		return Inode{}, ErrInvalidValue
	}
	targetLen := binary.BigEndian.Uint32(b[89:93])
	if uint64(len(b)-InodeHeaderSize) != uint64(targetLen) {
		return Inode{}, ErrInvalidValue
	}
	var target []byte
	if targetLen > 0 {
		target = append([]byte(nil), b[93:]...)
	}
	return Inode{
		Ino:           binary.BigEndian.Uint64(b[1:9]),
		ParentIno:     binary.BigEndian.Uint64(b[9:17]),
		Mode:          binary.BigEndian.Uint32(b[17:21]),
		Nlink:         binary.BigEndian.Uint32(b[21:25]),
		UID:           binary.BigEndian.Uint32(b[25:29]),
		GID:           binary.BigEndian.Uint32(b[29:33]),
		Rdev:          binary.BigEndian.Uint32(b[33:37]),
		Size:          binary.BigEndian.Uint64(b[37:45]),
		Atime:         int64(binary.BigEndian.Uint64(b[45:53])),
		Mtime:         int64(binary.BigEndian.Uint64(b[53:61])),
		Ctime:         int64(binary.BigEndian.Uint64(b[61:69])),
		Flags:         binary.BigEndian.Uint32(b[69:73]),
		Generation:    binary.BigEndian.Uint64(b[73:81]),
		WriteSeq:      binary.BigEndian.Uint64(b[81:89]),
		SymlinkTarget: target,
	}, nil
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
