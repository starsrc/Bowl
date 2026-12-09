package diffpatch

import (
	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
)

const (
	MaxPathBytes      = 4096
	ReadNodeChunkSize = 4 << 20
	MaxPatchFileBytes = 32 << 20
	MaxMyersEditDist  = 2000

	posixIFMT = 0o170000
	posixIFDR = 0o040000
	posixIFRG = 0o100000
	posixIFLN = 0o120000
)

type Mode uint8

const (
	ModeUnspecified Mode = iota
	ModeBranches
	ModeCommits
	ModeWork
)

func (m Mode) String() string {
	switch m {
	case ModeBranches:
		return "branches"
	case ModeCommits:
		return "commits"
	case ModeWork:
		return "work"
	default:
		return "unspecified"
	}
}

type PatchSpec struct {
	Mode           Mode
	DiskID         string
	Branch         string
	BaseCommitID   string
	SourceCommitID string
}

type NodeSummary struct {
	Ino  uint64 `json:"ino"`
	Mode uint32 `json:"mode"`
	Size uint64 `json:"size"`
}

type Entry struct {
	Path     string       `json:"path"`
	Kind     string       `json:"kind"`
	Conflict string       `json:"conflict,omitempty"`
	Base     *NodeSummary `json:"base,omitempty"`
	Target   *NodeSummary `json:"target,omitempty"`
	Source   *NodeSummary `json:"source,omitempty"`
	Patch    string       `json:"patch,omitempty"`
}

type Summary struct {
	Added     uint64 `json:"added"`
	Modified  uint64 `json:"modified"`
	Deleted   uint64 `json:"deleted"`
	Conflicts uint64 `json:"conflicts"`
}

func ToNodeSummary(s *storagev1.DiffNodeSummary) *NodeSummary {
	if s == nil {
		return nil
	}
	return &NodeSummary{
		Ino:  s.GetIno(),
		Mode: s.GetMode(),
		Size: s.GetSize(),
	}
}

func KindLabel(k storagev1.DiffKind) string {
	switch k {
	case storagev1.DiffKind_DIFF_KIND_ADDED:
		return "added"
	case storagev1.DiffKind_DIFF_KIND_MODIFIED:
		return "modified"
	case storagev1.DiffKind_DIFF_KIND_DELETED:
		return "deleted"
	default:
		return "unspecified"
	}
}

func ConflictLabel(c storagev1.ConflictKind) string {
	switch c {
	case storagev1.ConflictKind_CONFLICT_KIND_ADD_ADD:
		return "ADD_ADD"
	case storagev1.ConflictKind_CONFLICT_KIND_CONTENT:
		return "CONTENT"
	case storagev1.ConflictKind_CONFLICT_KIND_MODIFY_DELETE:
		return "MODIFY_DELETE"
	case storagev1.ConflictKind_CONFLICT_KIND_DELETE_MODIFY:
		return "DELETE_MODIFY"
	case storagev1.ConflictKind_CONFLICT_KIND_TREE_DELETE_MODIFY:
		return "TREE_DELETE_MODIFY"
	case storagev1.ConflictKind_CONFLICT_KIND_TYPE:
		return "TYPE"
	case storagev1.ConflictKind_CONFLICT_KIND_DIR_FILE:
		return "DIR_FILE"
	case storagev1.ConflictKind_CONFLICT_KIND_ATTR:
		return "ATTR"
	case storagev1.ConflictKind_CONFLICT_KIND_XATTR:
		return "XATTR"
	case storagev1.ConflictKind_CONFLICT_KIND_XATTR_QUOTA:
		return "XATTR_QUOTA"
	case storagev1.ConflictKind_CONFLICT_KIND_SECURITY_ATTR:
		return "SECURITY_ATTR"
	case storagev1.ConflictKind_CONFLICT_KIND_HARDLINK:
		return "HARDLINK"
	default:
		return ""
	}
}

func LeftSummary(entry *storagev1.DiffEntry) *storagev1.DiffNodeSummary {
	if entry.GetTarget() != nil {
		return entry.GetTarget()
	}
	return entry.GetBase()
}

func normalizeFileType(mode uint32) uint32 {
	ft := mode & posixIFMT
	if ft == 0 {
		return posixIFRG
	}
	return ft
}

func isModeDir(mode uint32) bool {
	return mode&posixIFMT == posixIFDR
}

func isModeSymlink(mode uint32) bool {
	return mode&posixIFMT == posixIFLN
}

func isModeRegularOrDefault(mode uint32) bool {
	return normalizeFileType(mode) == posixIFRG
}
