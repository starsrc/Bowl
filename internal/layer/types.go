package layer

import (
	"fmt"
	"io"
	"time"

	"github.com/starsrc/bowl/internal/idval"
	"github.com/starsrc/bowl/internal/objectstore"
)

type LayerID string

type Ino uint64

const (
	RootIno            Ino = 1
	MaxLayerIDLength       = idval.DefaultMaxLength
	MaxEntryNameLength     = 255
)

type LayerState string

const (
	StateWritable LayerState = "writable"
	StateSealed   LayerState = "sealed"
)

type LayerMeta struct {
	ID       LayerID
	State    LayerState
	SealedAt *time.Time
}

type Kind uint8

const (
	KindDir     Kind = 1
	KindRegular Kind = 2
	KindSymlink Kind = 3
	KindFIFO    Kind = 4
	KindChar    Kind = 5
	KindBlock   Kind = 6
	KindSocket  Kind = 7
)

func (k Kind) String() string {
	switch k {
	case KindDir:
		return "dir"
	case KindRegular:
		return "regular"
	case KindSymlink:
		return "symlink"
	case KindFIFO:
		return "fifo"
	case KindChar:
		return "char"
	case KindBlock:
		return "block"
	case KindSocket:
		return "socket"
	default:
		return fmt.Sprintf("unknown(%d)", k)
	}
}

func (k Kind) IsSpecial() bool {
	return k == KindFIFO || k == KindChar || k == KindBlock || k == KindSocket
}

type Attr struct {
	Ino   Ino
	Kind  Kind
	Mode  uint32
	UID   uint32
	GID   uint32
	Nlink uint32
	Size  int64
	Rdev  uint64
	Atime time.Time
	Mtime time.Time
	Ctime time.Time
}

type CreateMeta struct {
	Mode  uint32
	UID   uint32
	GID   uint32
	Rdev  uint64
	Atime *time.Time
	Mtime *time.Time
	Ctime *time.Time
}

type SetAttrInput struct {
	Mode  *uint32
	UID   *uint32
	GID   *uint32
	Rdev  *uint64
	Atime *time.Time
	Mtime *time.Time
	Ctime *time.Time
}

type DirEntry struct {
	Name string
	Ino  Ino
	Kind Kind
}

type DiffKind string

const (
	DiffAdded    DiffKind = "added"
	DiffModified DiffKind = "modified"
	DiffDeleted  DiffKind = "deleted"
)

type DiffEntry struct {
	Path    string
	Kind    DiffKind
	OldKind Kind
	NewKind Kind
}

type ExportedInode struct {
	Attr          Attr
	ParentIno     Ino
	SymlinkTarget string
	Xattrs        map[string][]byte
	Extents       []FileExtent
	Entries       []DirEntry
}

type TreeDelta struct {
	SameTree    bool
	DeletedInos []Ino
	Upserted    []ExportedInode
}

type FileDataWrite struct {
	Ino       Ino
	Offset    int64
	Size      int64
	Reader    io.Reader
	Replace   bool
	PunchHole bool
	Truncate  bool
}

type FileExtent struct {
	FileOffset   int64                 `json:"o"`
	Length       int64                 `json:"l"`
	Key          objectstore.ObjectKey `json:"k"`
	ObjectOffset int64                 `json:"oo"`
}

type ExtentReadRequest struct {
	Extent FileExtent
	RelOff int64
	Dst    []byte
}

type ExtentReadResult struct {
	N   int
	Err error
}
