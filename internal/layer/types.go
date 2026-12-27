package layer

import "github.com/starsrc/bowl/internal/layer/core"

type (
	LayerID           = core.LayerID
	Ino               = core.Ino
	LayerState        = core.LayerState
	LayerMeta         = core.LayerMeta
	Kind              = core.Kind
	Attr              = core.Attr
	CreateMeta        = core.CreateMeta
	SetAttrInput      = core.SetAttrInput
	DirEntry          = core.DirEntry
	DiffKind          = core.DiffKind
	DiffEntry         = core.DiffEntry
	ExportedInode     = core.ExportedInode
	TreeDelta         = core.TreeDelta
	FileDataWrite     = core.FileDataWrite
	FileExtent        = core.FileExtent
	ExtentReadRequest = core.ExtentReadRequest
	ExtentReadResult  = core.ExtentReadResult
)

const (
	RootIno            = core.RootIno
	MaxLayerIDLength   = core.MaxLayerIDLength
	MaxEntryNameLength = core.MaxEntryNameLength

	StateWritable = core.StateWritable
	StateSealed   = core.StateSealed

	KindDir     = core.KindDir
	KindRegular = core.KindRegular
	KindSymlink = core.KindSymlink
	KindFIFO    = core.KindFIFO
	KindChar    = core.KindChar
	KindBlock   = core.KindBlock
	KindSocket  = core.KindSocket

	DiffAdded    = core.DiffAdded
	DiffModified = core.DiffModified
	DiffDeleted  = core.DiffDeleted
)

var (
	ErrNotFound          = core.ErrNotFound
	ErrAlreadyExists     = core.ErrAlreadyExists
	ErrReadOnly          = core.ErrReadOnly
	ErrNotSealed         = core.ErrNotSealed
	ErrNotDir            = core.ErrNotDir
	ErrIsDir             = core.ErrIsDir
	ErrNotRegular        = core.ErrNotRegular
	ErrNotSymlink        = core.ErrNotSymlink
	ErrNotEmpty          = core.ErrNotEmpty
	ErrLoop              = core.ErrLoop
	ErrXattrNotFound     = core.ErrXattrNotFound
	ErrNameTooLong       = core.ErrNameTooLong
	ErrNilContext        = core.ErrNilContext
	ErrInvalidInput      = core.ErrInvalidInput
	ErrOutOfRange        = core.ErrOutOfRange
	ErrIntegrityMismatch = core.ErrIntegrityMismatch
)
