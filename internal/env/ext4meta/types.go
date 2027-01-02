package ext4meta

import (
	"time"

	"github.com/starsrc/bowl/internal/objectstore"
)

type Ino uint64

const InputRootIno Ino = 1

type Kind uint8

const (
	KindDir Kind = iota + 1
	KindRegular
	KindSymlink
	KindFIFO
	KindChar
	KindBlock
	KindSocket
)

type FileExtent struct {
	FileOffset   int64
	Length       int64
	Key          objectstore.ObjectKey
	ObjectOffset int64
}

type DirEntry struct {
	Name string
	Ino  Ino
	Kind Kind
}

type InputInode struct {
	Ino           Ino
	ParentIno     Ino
	Kind          Kind
	Mode          uint32
	UID           uint32
	GID           uint32
	Nlink         uint32
	Size          int64
	Rdev          uint64
	Atime         time.Time
	Mtime         time.Time
	Ctime         time.Time
	SymlinkTarget string
	Xattrs        map[string][]byte
	Extents       []FileExtent
	Entries       []DirEntry
}

type MetaBlock struct {
	LBA  uint64
	Data []byte
}

type DataRun struct {
	StartLBA    uint64
	BlockCount  uint64
	Extent      FileExtent
	ValidBytes  uint64
	BlockOffset uint32
}

type Bundle struct {
	DiskSizeBytes int64
	BlockSize     uint32
	MetaBlocks    []MetaBlock
	DataRuns      []DataRun
}
