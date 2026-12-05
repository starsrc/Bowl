package disk

import (
	"errors"
	"fmt"

	"github.com/starsrc/bowl/internal/fsmodel"
)

var (
	ErrClosed               = fsmodel.ErrClosed
	ErrNotFound             = fsmodel.ErrNotFound
	ErrExist                = fsmodel.ErrExist
	ErrNotDir               = fsmodel.ErrNotDir
	ErrIsDir                = fsmodel.ErrIsDir
	ErrNotEmpty             = fsmodel.ErrNotEmpty
	ErrInvalid              = fsmodel.ErrInvalid
	ErrInvalidKey           = fsmodel.ErrInvalidKey
	ErrInvalidValue         = fsmodel.ErrInvalidValue
	ErrPerm                 = fsmodel.ErrPerm
	ErrNotSupported         = fsmodel.ErrNotSupported
	ErrNoData               = fsmodel.ErrNoData
	ErrNoSpace              = fsmodel.ErrNoSpace
	ErrStaleEpoch           = fsmodel.ErrStaleEpoch
	ErrNameTooLong          = fsmodel.ErrNameTooLong
	ErrCommitInUse          = fsmodel.ErrCommitInUse
	ErrDefaultBranch        = fsmodel.ErrDefaultBranch
	ErrTooManyLinks         = fsmodel.ErrTooManyLinks
	ErrFileTooLarge         = fsmodel.ErrFileTooLarge
	ErrInodeExhausted       = fsmodel.ErrInodeExhausted
	ErrDirtyWorkLayer       = errors.New("engine: dirty work layer")
	ErrAmbiguousLCA         = errors.New("engine: ambiguous common ancestor")
	ErrDiskMounted          = fsmodel.ErrDiskMounted
	ErrQuotaShrinkBelowUsed = fsmodel.ErrQuotaShrinkBelowUsed
	ErrDiskInGC             = fsmodel.ErrDiskInGC
	ErrDiskInSync           = fsmodel.ErrDiskInSync
	ErrTooManyOpenDisks     = fsmodel.ErrTooManyOpenDisks
	ErrSyncBoundDisk        = fsmodel.ErrSyncBoundDisk
	ErrDiskKindMismatch     = fsmodel.ErrDiskKindMismatch
	ErrPinnedInodeConflict  = errors.New("engine: pinned inode conflict")
	ErrPackIntegrity        = errors.New("engine: shared pack integrity mismatch")
)

type PinnedInodeConflictError struct {
	ConflictingInos []uint64
}

func (e *PinnedInodeConflictError) Error() string {
	if e == nil {
		return ErrPinnedInodeConflict.Error()
	}
	return fmt.Sprintf("%s (%d inodes)", ErrPinnedInodeConflict.Error(), len(e.ConflictingInos))
}

func (e *PinnedInodeConflictError) Unwrap() error {
	return ErrPinnedInodeConflict
}

const (
	ModeTypeMask = fsmodel.ModeTypeMask
	ModeFIFO     = fsmodel.ModeFIFO
	ModeChar     = fsmodel.ModeChar
	ModeDir      = fsmodel.ModeDir
	ModeBlock    = fsmodel.ModeBlock
	ModeRegular  = fsmodel.ModeRegular
	ModeSymlink  = fsmodel.ModeSymlink
	ModeSocket   = fsmodel.ModeSocket
	ModeSetUID   = fsmodel.ModeSetUID
	ModeSetGID   = fsmodel.ModeSetGID
	ModeSticky   = fsmodel.ModeSticky
	ModePermMask = fsmodel.ModePermMask
)

const (
	RootIno                       = fsmodel.RootIno
	DefaultBranchName             = fsmodel.DefaultBranchName
	DefaultBlockSize       uint32 = 256 << 10
	MinBlockSize           uint32 = 4 << 10
	MaxBlockSize           uint32 = 256 << 10
	MaxExtentSize          uint32 = 4 << 20
	DefaultMaxPackSize     uint32 = 64 << 20
	DefaultDirSize                = fsmodel.DefaultDirSize
	DefaultStatFSBlockSize        = fsmodel.DefaultStatFSBlockSize
	MaxFileNameBytes              = fsmodel.MaxFileNameBytes
	MaxSymlinkTargetBytes         = fsmodel.MaxSymlinkTargetBytes
	MaxNlink                      = fsmodel.MaxNlink
	MaxFileSize                   = fsmodel.MaxFileSize
	MaxXattrNameBytes             = fsmodel.MaxXattrNameBytes
	MaxXattrValueBytes            = fsmodel.MaxXattrValueBytes
	MaxXattrListBytes             = fsmodel.MaxXattrListBytes
	MaxReadDirLimit               = fsmodel.MaxReadDirLimit
	MaxReadDirAfterLimit          = fsmodel.MaxReadDirAfterLimit
	MetadataBaseBytes      uint64 = 256
	DefaultBytesPerInode   uint64 = 16 << 10
	DefaultMinMaxInodes    uint64 = 64
)

func DeriveMaxInodes(maxBytes uint64) uint64 {
	if maxBytes == 0 {
		return 0
	}
	derived := maxBytes / DefaultBytesPerInode
	if derived < DefaultMinMaxInodes {
		return DefaultMinMaxInodes
	}
	return derived
}

const (
	FlagImmutable       = fsmodel.FlagImmutable
	FlagAppend          = fsmodel.FlagAppend
	InodeFlagEverLinked = fsmodel.InodeFlagEverLinked
)

const (
	OrphanUnlinked        byte = 0x01
	OrphanTmpfileExcl     byte = 0x02
	OrphanTmpfileLinkable byte = 0x03
)

const (
	RenameNoReplace = fsmodel.RenameNoReplace
	RenameExchange  = fsmodel.RenameExchange
	RenameWhiteout  = fsmodel.RenameWhiteout
)

const (
	FallocKeepSize  = fsmodel.FallocKeepSize
	FallocPunchHole = fsmodel.FallocPunchHole
	FallocZeroRange = fsmodel.FallocZeroRange
)

const (
	XattrCreate  = fsmodel.XattrCreate
	XattrReplace = fsmodel.XattrReplace
)

const (
	TagTombstone byte = 0x00
	TagLive      byte = 0x01
)

const (
	TagData byte = 0x01
	TagHole byte = 0x02
)

type CommitKind uint8

const (
	CommitKindUnspecified CommitKind = 0
	CommitKindInit        CommitKind = 1
	CommitKindManual      CommitKind = 2
	CommitKindMerge       CommitKind = 3
)

func isValidCommitKindFilter(k CommitKind) bool {
	switch k {
	case CommitKindUnspecified, CommitKindInit, CommitKindManual, CommitKindMerge:
		return true
	default:
		return false
	}
}

type DiskKind = fsmodel.DiskKind

const (
	KindWorkspace = fsmodel.KindWorkspace
	KindRootFS    = fsmodel.KindRootFS
)

func isValidDiskKind(k DiskKind) bool {
	return fsmodel.IsValidDiskKind(k)
}

const (
	RootFSShardSize       uint64 = 4 << 20
	RootFSShardShift      uint   = 22
	RootFSSectorSize      uint64 = 512
	RootFSMinVirtualSize  uint64 = 4096
	RootFSMaxDiscardBytes uint64 = 4 << 20
)
