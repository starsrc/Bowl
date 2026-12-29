package ext4meta

import (
	"encoding/binary"
	"fmt"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

const (
	ModeTypeMask uint16 = 0xF000
	ModePermMask uint16 = 0x0FFF
	ModeFIFO     uint16 = 0x1000
	ModeChar     uint16 = 0x2000
	ModeDir      uint16 = 0x4000
	ModeBlock    uint16 = 0x6000
	ModeRegular  uint16 = 0x8000
	ModeSymlink  uint16 = 0xA000
	ModeSocket   uint16 = 0xC000

	FTRegFile uint8 = 1
	FTDir     uint8 = 2

	InodeFlagIndex   uint32 = 0x00001000
	InodeFlagExtents uint32 = 0x00080000

	ExtentMagic           uint16 = 0xF30A
	ExtentHeaderSize             = 12
	ExtentEntrySize              = 12
	ExtentMaxEntriesInode uint16 = 4
	ExtentMaxInitLen      uint32 = 32768
	ExtentMaxDepth        uint16 = 5
)

const (
	ftUnknown uint8 = 0
	ftChrdev  uint8 = 3
	ftBlkdev  uint8 = 4
	ftFIFO    uint8 = 5
	ftSock    uint8 = 6
	ftSymlink uint8 = 7

	extentMaxEntriesBlock uint16 = (BlockSize - ExtentHeaderSize) / ExtentEntrySize
	extentUnwrittenMask   uint16 = 0x8000

	inodeBlockBytes    = 60
	dirEntryHeaderSize = 8
	inoExtraTimeBytes  = 16

	inoOffMode        = 0x00
	inoOffUIDLo       = 0x02
	inoOffSizeLo      = 0x04
	inoOffAtimeLo     = 0x08
	inoOffCtimeLo     = 0x0C
	inoOffMtimeLo     = 0x10
	inoOffDtime       = 0x14
	inoOffGIDLo       = 0x18
	inoOffLinksCount  = 0x1A
	inoOffBlocksLo    = 0x1C
	inoOffFlags       = 0x20
	inoOffBlock       = 0x28
	inoOffGeneration  = 0x64
	inoOffFileACLLo   = 0x68
	inoOffSizeHi      = 0x6C
	inoOffBlocksHi    = 0x74
	inoOffUIDHi       = 0x78
	inoOffGIDHi       = 0x7A
	inoOffExtraISize  = 0x80
	inoOffCtimeExtra  = 0x84
	inoOffMtimeExtra  = 0x88
	inoOffAtimeExtra  = 0x8C
	inoOffCrtimeLo    = 0x90
	inoOffCrtimeExtra = 0x94
)

type RawInode struct {
	Mode       uint16
	UID        uint32
	GID        uint32
	Size       uint64
	Atime      time.Time
	Ctime      time.Time
	Mtime      time.Time
	Dtime      uint32
	LinksCount uint16
	Blocks512  uint64
	Flags      uint32
	Block      [inodeBlockBytes]byte
	Generation uint32
	FileACLLo  uint32
	ExtraISize uint16
	InlineBody []byte
}

type ExtentHeader struct {
	Magic      uint16
	Entries    uint16
	Max        uint16
	Depth      uint16
	Generation uint32
}

type ExtentLeaf struct {
	LogicalBlock  uint32
	Length        uint16
	Unwritten     bool
	PhysicalBlock uint64
}

type ExtentIndex struct {
	LogicalBlock uint32
	LeafBlock    uint64
}

type RawDirEntry struct {
	Inode    uint32
	FileType uint8
	Name     string
}

func layerKindToModeType(k fstree.Kind) uint16 {
	switch k {
	case fstree.KindDir:
		return ModeDir
	case fstree.KindRegular:
		return ModeRegular
	case fstree.KindSymlink:
		return ModeSymlink
	case fstree.KindFIFO:
		return ModeFIFO
	case fstree.KindChar:
		return ModeChar
	case fstree.KindBlock:
		return ModeBlock
	case fstree.KindSocket:
		return ModeSocket
	default:
		return ModeRegular
	}
}

func ModeToLayerKind(mode uint16) fstree.Kind {
	switch mode & ModeTypeMask {
	case ModeDir:
		return fstree.KindDir
	case ModeRegular:
		return fstree.KindRegular
	case ModeSymlink:
		return fstree.KindSymlink
	case ModeFIFO:
		return fstree.KindFIFO
	case ModeChar:
		return fstree.KindChar
	case ModeBlock:
		return fstree.KindBlock
	case ModeSocket:
		return fstree.KindSocket
	default:
		return 0
	}
}

func layerKindToFileType(k fstree.Kind) uint8 {
	switch k {
	case fstree.KindDir:
		return FTDir
	case fstree.KindRegular:
		return FTRegFile
	case fstree.KindSymlink:
		return ftSymlink
	case fstree.KindFIFO:
		return ftFIFO
	case fstree.KindChar:
		return ftChrdev
	case fstree.KindBlock:
		return ftBlkdev
	case fstree.KindSocket:
		return ftSock
	default:
		return ftUnknown
	}
}

func encodeDev(major, minor uint32) uint64 {
	return uint64(minor&0xff) |
		(uint64(major&0xfff) << 8) |
		(uint64(minor&^uint32(0xff)) << 12) |
		(uint64(major&^uint32(0xfff)) << 32)
}

func decodeDev(rdev uint64) (major, minor uint32) {
	major = uint32(((rdev >> 8) & 0xfff) | ((rdev >> 32) & ^uint64(0xfff)))
	minor = uint32((rdev & 0xff) | ((rdev >> 12) & ^uint64(0xff)))
	return major, minor
}

func encodeRdev(block *[inodeBlockBytes]byte, rdev uint64) {
	major, minor := decodeDev(rdev)
	if major < 256 && minor < 256 {
		binary.LittleEndian.PutUint32(block[0:4], (major<<8)|minor)
		binary.LittleEndian.PutUint32(block[4:8], 0)
		return
	}
	encoded := (minor & 0xff) | (major << 8) | ((minor & ^uint32(0xff)) << 12)
	binary.LittleEndian.PutUint32(block[0:4], 0)
	binary.LittleEndian.PutUint32(block[4:8], encoded)
}

func DecodeRdev(block [inodeBlockBytes]byte) uint64 {
	old := binary.LittleEndian.Uint32(block[0:4])
	if old != 0 {
		major := (old >> 8) & 0xff
		minor := old & 0xff
		return encodeDev(major, minor)
	}
	v := binary.LittleEndian.Uint32(block[4:8])
	major := (v >> 8) & 0xfff
	minor := (v & 0xff) | ((v >> 12) & ^uint32(0xff))
	return encodeDev(major, minor)
}

func encodeTimestamp(t time.Time) (lo, extra uint32) {
	if t.IsZero() {
		return 0, 0
	}
	sec := t.Unix()
	nsec := uint32(t.Nanosecond())
	lo = uint32(sec)
	epoch := uint32((sec-int64(int32(sec)))>>32) & 0x3
	extra = (nsec << 2) | epoch
	return lo, extra
}

func decodeTimestamp(lo, extra uint32) time.Time {
	sec := int64(int32(lo)) + (int64(extra&0x3) << 32)
	nsec := int64(extra >> 2)
	return time.Unix(sec, nsec).UTC()
}

func EncodeInode(dst []byte, in RawInode) error {
	if len(dst) < InodeSize {
		return fmt.Errorf("%w: inode buffer too small: got %d, want at least %d", ErrInvalidFormat, len(dst), InodeSize)
	}
	clear(dst[:InodeSize])
	atimeLo, atimeExtra := encodeTimestamp(in.Atime)
	ctimeLo, ctimeExtra := encodeTimestamp(in.Ctime)
	mtimeLo, mtimeExtra := encodeTimestamp(in.Mtime)

	binary.LittleEndian.PutUint16(dst[inoOffMode:inoOffMode+2], in.Mode)
	binary.LittleEndian.PutUint16(dst[inoOffUIDLo:inoOffUIDLo+2], uint16(in.UID&0xFFFF))
	binary.LittleEndian.PutUint32(dst[inoOffSizeLo:inoOffSizeLo+4], uint32(in.Size&0xFFFFFFFF))
	binary.LittleEndian.PutUint32(dst[inoOffAtimeLo:inoOffAtimeLo+4], atimeLo)
	binary.LittleEndian.PutUint32(dst[inoOffCtimeLo:inoOffCtimeLo+4], ctimeLo)
	binary.LittleEndian.PutUint32(dst[inoOffMtimeLo:inoOffMtimeLo+4], mtimeLo)
	binary.LittleEndian.PutUint32(dst[inoOffDtime:inoOffDtime+4], in.Dtime)
	binary.LittleEndian.PutUint16(dst[inoOffGIDLo:inoOffGIDLo+2], uint16(in.GID&0xFFFF))
	binary.LittleEndian.PutUint16(dst[inoOffLinksCount:inoOffLinksCount+2], in.LinksCount)
	binary.LittleEndian.PutUint32(dst[inoOffBlocksLo:inoOffBlocksLo+4], uint32(in.Blocks512&0xFFFFFFFF))
	binary.LittleEndian.PutUint32(dst[inoOffFlags:inoOffFlags+4], in.Flags)
	copy(dst[inoOffBlock:inoOffBlock+inodeBlockBytes], in.Block[:])
	binary.LittleEndian.PutUint32(dst[inoOffGeneration:inoOffGeneration+4], in.Generation)
	binary.LittleEndian.PutUint32(dst[inoOffFileACLLo:inoOffFileACLLo+4], in.FileACLLo)
	if (in.Mode & ModeTypeMask) == ModeRegular {
		binary.LittleEndian.PutUint32(dst[inoOffSizeHi:inoOffSizeHi+4], uint32(in.Size>>32))
	}
	binary.LittleEndian.PutUint16(dst[inoOffBlocksHi:inoOffBlocksHi+2], uint16((in.Blocks512>>32)&0xFFFF))
	binary.LittleEndian.PutUint16(dst[inoOffUIDHi:inoOffUIDHi+2], uint16(in.UID>>16))
	binary.LittleEndian.PutUint16(dst[inoOffGIDHi:inoOffGIDHi+2], uint16(in.GID>>16))

	exSize := in.ExtraISize
	if exSize == 0 {
		exSize = extraISize
	}
	binary.LittleEndian.PutUint16(dst[inoOffExtraISize:inoOffExtraISize+2], exSize)
	binary.LittleEndian.PutUint32(dst[inoOffCtimeExtra:inoOffCtimeExtra+4], ctimeExtra)
	binary.LittleEndian.PutUint32(dst[inoOffMtimeExtra:inoOffMtimeExtra+4], mtimeExtra)
	binary.LittleEndian.PutUint32(dst[inoOffAtimeExtra:inoOffAtimeExtra+4], atimeExtra)
	binary.LittleEndian.PutUint32(dst[inoOffCrtimeLo:inoOffCrtimeLo+4], ctimeLo)
	binary.LittleEndian.PutUint32(dst[inoOffCrtimeExtra:inoOffCrtimeExtra+4], ctimeExtra)

	inlineStart := GoodOldInodeSize + int(exSize)
	if len(in.InlineBody) > 0 {
		if inlineStart+len(in.InlineBody) > InodeSize {
			return fmt.Errorf("%w: inline xattr body overflows inode", ErrInvalidFormat)
		}
		copy(dst[inlineStart:], in.InlineBody)
	}
	return nil
}

func DecodeInode(src []byte) (RawInode, error) {
	if len(src) < GoodOldInodeSize {
		return RawInode{}, fmt.Errorf("%w: inode buffer too small: got %d, want at least %d", ErrInvalidFormat, len(src), GoodOldInodeSize)
	}
	mode := binary.LittleEndian.Uint16(src[inoOffMode : inoOffMode+2])
	uidLo := uint32(binary.LittleEndian.Uint16(src[inoOffUIDLo : inoOffUIDLo+2]))
	sizeLo := uint64(binary.LittleEndian.Uint32(src[inoOffSizeLo : inoOffSizeLo+4]))
	atimeLo := binary.LittleEndian.Uint32(src[inoOffAtimeLo : inoOffAtimeLo+4])
	ctimeLo := binary.LittleEndian.Uint32(src[inoOffCtimeLo : inoOffCtimeLo+4])
	mtimeLo := binary.LittleEndian.Uint32(src[inoOffMtimeLo : inoOffMtimeLo+4])
	dtime := binary.LittleEndian.Uint32(src[inoOffDtime : inoOffDtime+4])
	gidLo := uint32(binary.LittleEndian.Uint16(src[inoOffGIDLo : inoOffGIDLo+2]))
	links := binary.LittleEndian.Uint16(src[inoOffLinksCount : inoOffLinksCount+2])
	blocksLo := uint64(binary.LittleEndian.Uint32(src[inoOffBlocksLo : inoOffBlocksLo+4]))
	flags := binary.LittleEndian.Uint32(src[inoOffFlags : inoOffFlags+4])
	gen := binary.LittleEndian.Uint32(src[inoOffGeneration : inoOffGeneration+4])
	fileACL := binary.LittleEndian.Uint32(src[inoOffFileACLLo : inoOffFileACLLo+4])
	sizeHi := uint64(0)
	if (mode & ModeTypeMask) == ModeRegular {
		sizeHi = uint64(binary.LittleEndian.Uint32(src[inoOffSizeHi : inoOffSizeHi+4]))
	}
	blocksHi := uint64(binary.LittleEndian.Uint16(src[inoOffBlocksHi : inoOffBlocksHi+2]))
	uidHi := uint32(binary.LittleEndian.Uint16(src[inoOffUIDHi : inoOffUIDHi+2]))
	gidHi := uint32(binary.LittleEndian.Uint16(src[inoOffGIDHi : inoOffGIDHi+2]))

	var exSize uint16
	var ctimeExtra, mtimeExtra, atimeExtra uint32
	var inlineBody []byte
	if len(src) >= InodeSize {
		exSize = binary.LittleEndian.Uint16(src[inoOffExtraISize : inoOffExtraISize+2])
		if exSize >= inoExtraTimeBytes && GoodOldInodeSize+int(exSize) <= len(src) {
			ctimeExtra = binary.LittleEndian.Uint32(src[inoOffCtimeExtra : inoOffCtimeExtra+4])
			mtimeExtra = binary.LittleEndian.Uint32(src[inoOffMtimeExtra : inoOffMtimeExtra+4])
			atimeExtra = binary.LittleEndian.Uint32(src[inoOffAtimeExtra : inoOffAtimeExtra+4])
		}
		inlineStart := GoodOldInodeSize + int(exSize)
		if inlineStart < len(src) {
			inlineBody = make([]byte, len(src)-inlineStart)
			copy(inlineBody, src[inlineStart:])
		}
	}

	var block [inodeBlockBytes]byte
	copy(block[:], src[inoOffBlock:inoOffBlock+inodeBlockBytes])

	return RawInode{
		Mode:       mode,
		UID:        uidLo | (uidHi << 16),
		GID:        gidLo | (gidHi << 16),
		Size:       sizeLo | (sizeHi << 32),
		Atime:      decodeTimestamp(atimeLo, atimeExtra),
		Ctime:      decodeTimestamp(ctimeLo, ctimeExtra),
		Mtime:      decodeTimestamp(mtimeLo, mtimeExtra),
		Dtime:      dtime,
		LinksCount: links,
		Blocks512:  blocksLo | (blocksHi << 32),
		Flags:      flags,
		Block:      block,
		Generation: gen,
		FileACLLo:  fileACL,
		ExtraISize: exSize,
		InlineBody: inlineBody,
	}, nil
}

func EncodeExtentHeader(dst []byte, h ExtentHeader) error {
	if len(dst) < ExtentHeaderSize {
		return fmt.Errorf("%w: extent header buffer too small: got %d, want at least %d", ErrInvalidFormat, len(dst), ExtentHeaderSize)
	}
	binary.LittleEndian.PutUint16(dst[0:2], h.Magic)
	binary.LittleEndian.PutUint16(dst[2:4], h.Entries)
	binary.LittleEndian.PutUint16(dst[4:6], h.Max)
	binary.LittleEndian.PutUint16(dst[6:8], h.Depth)
	binary.LittleEndian.PutUint32(dst[8:12], h.Generation)
	return nil
}

func DecodeExtentHeader(src []byte) (ExtentHeader, error) {
	if len(src) < ExtentHeaderSize {
		return ExtentHeader{}, fmt.Errorf("%w: extent header buffer too small: got %d, want at least %d", ErrInvalidFormat, len(src), ExtentHeaderSize)
	}
	h := ExtentHeader{
		Magic:      binary.LittleEndian.Uint16(src[0:2]),
		Entries:    binary.LittleEndian.Uint16(src[2:4]),
		Max:        binary.LittleEndian.Uint16(src[4:6]),
		Depth:      binary.LittleEndian.Uint16(src[6:8]),
		Generation: binary.LittleEndian.Uint32(src[8:12]),
	}
	if h.Magic != ExtentMagic {
		return ExtentHeader{}, fmt.Errorf("%w: bad extent magic 0x%04x", ErrInvalidFormat, h.Magic)
	}
	return h, nil
}

func EncodeExtentLeaf(dst []byte, e ExtentLeaf) error {
	if len(dst) < ExtentEntrySize {
		return fmt.Errorf("%w: extent leaf buffer too small: got %d, want at least %d", ErrInvalidFormat, len(dst), ExtentEntrySize)
	}
	if e.Unwritten {
		if e.Length == 0 || uint32(e.Length) >= ExtentMaxInitLen {
			return fmt.Errorf("%w: invalid unwritten extent length %d", ErrInvalidFormat, e.Length)
		}
	} else if uint32(e.Length) > ExtentMaxInitLen {
		return fmt.Errorf("%w: invalid extent length %d", ErrInvalidFormat, e.Length)
	}
	rawLen := e.Length
	if e.Unwritten {
		rawLen |= extentUnwrittenMask
	}
	binary.LittleEndian.PutUint32(dst[0:4], e.LogicalBlock)
	binary.LittleEndian.PutUint16(dst[4:6], rawLen)
	binary.LittleEndian.PutUint16(dst[6:8], uint16((e.PhysicalBlock>>32)&0xFFFF))
	binary.LittleEndian.PutUint32(dst[8:12], uint32(e.PhysicalBlock&0xFFFFFFFF))
	return nil
}

func DecodeExtentLeaf(src []byte) (ExtentLeaf, error) {
	if len(src) < ExtentEntrySize {
		return ExtentLeaf{}, fmt.Errorf("%w: extent leaf buffer too small: got %d, want at least %d", ErrInvalidFormat, len(src), ExtentEntrySize)
	}
	rawLen := binary.LittleEndian.Uint16(src[4:6])
	unwritten := rawLen > uint16(ExtentMaxInitLen)
	actualLen := rawLen
	if unwritten {
		actualLen = rawLen - uint16(ExtentMaxInitLen)
	}
	hi := uint64(binary.LittleEndian.Uint16(src[6:8]))
	lo := uint64(binary.LittleEndian.Uint32(src[8:12]))
	return ExtentLeaf{
		LogicalBlock:  binary.LittleEndian.Uint32(src[0:4]),
		Length:        actualLen,
		Unwritten:     unwritten,
		PhysicalBlock: lo | (hi << 32),
	}, nil
}

func encodeExtentIndex(dst []byte, idx ExtentIndex) error {
	if len(dst) < ExtentEntrySize {
		return fmt.Errorf("%w: extent index buffer too small: got %d, want at least %d", ErrInvalidFormat, len(dst), ExtentEntrySize)
	}
	binary.LittleEndian.PutUint32(dst[0:4], idx.LogicalBlock)
	binary.LittleEndian.PutUint32(dst[4:8], uint32(idx.LeafBlock&0xFFFFFFFF))
	binary.LittleEndian.PutUint16(dst[8:10], uint16((idx.LeafBlock>>32)&0xFFFF))
	binary.LittleEndian.PutUint16(dst[10:12], 0)
	return nil
}

func DecodeExtentIndex(src []byte) (ExtentIndex, error) {
	if len(src) < ExtentEntrySize {
		return ExtentIndex{}, fmt.Errorf("%w: extent index buffer too small: got %d, want at least %d", ErrInvalidFormat, len(src), ExtentEntrySize)
	}
	lo := uint64(binary.LittleEndian.Uint32(src[4:8]))
	hi := uint64(binary.LittleEndian.Uint16(src[8:10]))
	return ExtentIndex{
		LogicalBlock: binary.LittleEndian.Uint32(src[0:4]),
		LeafBlock:    lo | (hi << 32),
	}, nil
}

func dirEntryRecLen(nameLen int) int {
	return align4(dirEntryHeaderSize + nameLen)
}

func ParseDirBlock(blk []byte) ([]RawDirEntry, error) {
	if len(blk) == 0 {
		return nil, nil
	}
	var out []RawDirEntry
	off := 0
	for off+dirEntryHeaderSize <= len(blk) {
		ino := binary.LittleEndian.Uint32(blk[off : off+4])
		recLen := int(binary.LittleEndian.Uint16(blk[off+4 : off+6]))
		nameLen := int(blk[off+6])
		fileType := blk[off+7]
		if recLen < dirEntryHeaderSize || off+recLen > len(blk) {
			return nil, fmt.Errorf("%w: invalid dir rec_len %d at offset %d", ErrInvalidFormat, recLen, off)
		}
		if ino != 0 {
			if dirEntryHeaderSize+nameLen > recLen {
				return nil, fmt.Errorf("%w: dir name_len %d exceeds rec_len %d", ErrInvalidFormat, nameLen, recLen)
			}
			out = append(out, RawDirEntry{
				Inode:    ino,
				FileType: fileType,
				Name:     string(blk[off+dirEntryHeaderSize : off+dirEntryHeaderSize+nameLen]),
			})
		}
		off += recLen
	}
	return out, nil
}

func buildDirBlocks(selfExt4, parentExt4 uint32, entries []fstree.DirEntry, layerToExt4 map[fstree.Ino]uint32) [][]byte {
	type diskEntry struct {
		ino      uint32
		fileType uint8
		name     string
	}
	items := make([]diskEntry, 0, len(entries)+2)
	items = append(items,
		diskEntry{ino: selfExt4, fileType: FTDir, name: "."},
		diskEntry{ino: parentExt4, fileType: FTDir, name: ".."},
	)
	for _, e := range entries {
		items = append(items, diskEntry{
			ino:      layerToExt4[e.Ino],
			fileType: layerKindToFileType(e.Kind),
			name:     e.Name,
		})
	}

	var blocks [][]byte
	blk := make([]byte, BlockSize)
	off := 0
	lastOff := -1

	for _, item := range items {
		minRecLen := dirEntryRecLen(len(item.name))
		if off+minRecLen > BlockSize {
			binary.LittleEndian.PutUint16(blk[lastOff+4:lastOff+6], uint16(BlockSize-lastOff))
			blocks = append(blocks, blk)
			blk = make([]byte, BlockSize)
			off = 0
			lastOff = -1
		}
		binary.LittleEndian.PutUint32(blk[off:off+4], item.ino)
		binary.LittleEndian.PutUint16(blk[off+4:off+6], uint16(minRecLen))
		blk[off+6] = uint8(len(item.name))
		blk[off+7] = item.fileType
		copy(blk[off+dirEntryHeaderSize:], item.name)
		lastOff = off
		off += minRecLen
	}
	if lastOff >= 0 {
		binary.LittleEndian.PutUint16(blk[lastOff+4:lastOff+6], uint16(BlockSize-lastOff))
		blocks = append(blocks, blk)
	}
	return blocks
}
