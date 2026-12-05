package fsmodel

import (
	"encoding/binary"
	"math"

	"github.com/google/uuid"
)

const (
	codecVersion byte = 1

	EntryValueSize  = 13
	InodeHeaderSize = 93
)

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
