package ext4meta

import (
	"encoding/binary"
	"time"
)

const (
	modeTypeMask uint16 = 0xF000
	modePermMask uint16 = 0x0FFF
	modeRegular  uint16 = 0x8000

	ftDir uint8 = 2

	inodeFlagExtents uint32 = 0x00080000

	extentMagic           uint16 = 0xF30A
	extentHeaderSize             = 12
	extentEntrySize              = 12
	extentMaxEntriesInode uint16 = 4
	extentMaxEntriesBlock uint16 = (BlockSize - extentHeaderSize) / extentEntrySize

	inodeBlockBytes    = 60
	dirEntryHeaderSize = 8

	inoOffMode        = 0x00
	inoOffUIDLo       = 0x02
	inoOffSizeLo      = 0x04
	inoOffAtimeLo     = 0x08
	inoOffCtimeLo     = 0x0C
	inoOffMtimeLo     = 0x10
	inoOffGIDLo       = 0x18
	inoOffLinksCount  = 0x1A
	inoOffBlocksLo    = 0x1C
	inoOffFlags       = 0x20
	inoOffBlock       = 0x28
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

var kindMode = [...]uint16{
	KindDir:     0x4000,
	KindRegular: 0x8000,
	KindSymlink: 0xA000,
	KindFIFO:    0x1000,
	KindChar:    0x2000,
	KindBlock:   0x6000,
	KindSocket:  0xC000,
}

var kindFileType = [...]uint8{
	KindDir:     ftDir,
	KindRegular: 1,
	KindSymlink: 7,
	KindFIFO:    5,
	KindChar:    3,
	KindBlock:   4,
	KindSocket:  6,
}

type rawInode struct {
	Mode       uint16
	UID        uint32
	GID        uint32
	Size       uint64
	Atime      time.Time
	Ctime      time.Time
	Mtime      time.Time
	LinksCount uint16
	Blocks512  uint64
	Flags      uint32
	Block      [inodeBlockBytes]byte
	FileACLLo  uint32
	InlineBody []byte
}

type extentLeaf struct {
	LogicalBlock  uint32
	Length        uint16
	PhysicalBlock uint64
}

type extentIndex struct {
	LogicalBlock uint32
	LeafBlock    uint64
}

func encodeRdev(block *[inodeBlockBytes]byte, rdev uint64) {
	major := uint32(((rdev >> 8) & 0xfff) | ((rdev >> 32) & ^uint64(0xfff)))
	minor := uint32((rdev & 0xff) | ((rdev >> 12) & ^uint64(0xff)))
	if major < 256 && minor < 256 {
		binary.LittleEndian.PutUint32(block[0:4], (major<<8)|minor)
		return
	}
	encoded := (minor & 0xff) | (major << 8) | ((minor & ^uint32(0xff)) << 12)
	binary.LittleEndian.PutUint32(block[4:8], encoded)
}

func encodeTimestamp(t time.Time) (lo, extra uint32) {
	if t.IsZero() {
		return 0, 0
	}
	sec := t.Unix()
	epoch := uint32((sec-int64(int32(sec)))>>32) & 0x3
	return uint32(sec), (uint32(t.Nanosecond()) << 2) | epoch
}

func encodeInode(dst []byte, in rawInode) {
	atimeLo, atimeExtra := encodeTimestamp(in.Atime)
	ctimeLo, ctimeExtra := encodeTimestamp(in.Ctime)
	mtimeLo, mtimeExtra := encodeTimestamp(in.Mtime)

	binary.LittleEndian.PutUint16(dst[inoOffMode:inoOffMode+2], in.Mode)
	binary.LittleEndian.PutUint16(dst[inoOffUIDLo:inoOffUIDLo+2], uint16(in.UID&0xFFFF))
	binary.LittleEndian.PutUint32(dst[inoOffSizeLo:inoOffSizeLo+4], uint32(in.Size&0xFFFFFFFF))
	binary.LittleEndian.PutUint32(dst[inoOffAtimeLo:inoOffAtimeLo+4], atimeLo)
	binary.LittleEndian.PutUint32(dst[inoOffCtimeLo:inoOffCtimeLo+4], ctimeLo)
	binary.LittleEndian.PutUint32(dst[inoOffMtimeLo:inoOffMtimeLo+4], mtimeLo)
	binary.LittleEndian.PutUint16(dst[inoOffGIDLo:inoOffGIDLo+2], uint16(in.GID&0xFFFF))
	binary.LittleEndian.PutUint16(dst[inoOffLinksCount:inoOffLinksCount+2], in.LinksCount)
	binary.LittleEndian.PutUint32(dst[inoOffBlocksLo:inoOffBlocksLo+4], uint32(in.Blocks512&0xFFFFFFFF))
	binary.LittleEndian.PutUint32(dst[inoOffFlags:inoOffFlags+4], in.Flags)
	copy(dst[inoOffBlock:inoOffBlock+inodeBlockBytes], in.Block[:])
	binary.LittleEndian.PutUint32(dst[inoOffFileACLLo:inoOffFileACLLo+4], in.FileACLLo)
	if (in.Mode & modeTypeMask) == modeRegular {
		binary.LittleEndian.PutUint32(dst[inoOffSizeHi:inoOffSizeHi+4], uint32(in.Size>>32))
	}
	binary.LittleEndian.PutUint16(dst[inoOffBlocksHi:inoOffBlocksHi+2], uint16((in.Blocks512>>32)&0xFFFF))
	binary.LittleEndian.PutUint16(dst[inoOffUIDHi:inoOffUIDHi+2], uint16(in.UID>>16))
	binary.LittleEndian.PutUint16(dst[inoOffGIDHi:inoOffGIDHi+2], uint16(in.GID>>16))

	binary.LittleEndian.PutUint16(dst[inoOffExtraISize:inoOffExtraISize+2], extraISize)
	binary.LittleEndian.PutUint32(dst[inoOffCtimeExtra:inoOffCtimeExtra+4], ctimeExtra)
	binary.LittleEndian.PutUint32(dst[inoOffMtimeExtra:inoOffMtimeExtra+4], mtimeExtra)
	binary.LittleEndian.PutUint32(dst[inoOffAtimeExtra:inoOffAtimeExtra+4], atimeExtra)
	binary.LittleEndian.PutUint32(dst[inoOffCrtimeLo:inoOffCrtimeLo+4], ctimeLo)
	binary.LittleEndian.PutUint32(dst[inoOffCrtimeExtra:inoOffCrtimeExtra+4], ctimeExtra)

	copy(dst[goodOldInodeSize+extraISize:], in.InlineBody)
}

func encodeExtentHeader(dst []byte, entries, maxEntries, depth uint16) {
	binary.LittleEndian.PutUint16(dst[0:2], extentMagic)
	binary.LittleEndian.PutUint16(dst[2:4], entries)
	binary.LittleEndian.PutUint16(dst[4:6], maxEntries)
	binary.LittleEndian.PutUint16(dst[6:8], depth)
}

func dirEntryRecLen(nameLen int) int {
	return align4(dirEntryHeaderSize + nameLen)
}

func buildDirBlocks(selfExt4, parentExt4 uint32, entries []DirEntry, inputToExt4 map[Ino]uint32) [][]byte {
	var blocks [][]byte
	blk := make([]byte, BlockSize)

	binary.LittleEndian.PutUint32(blk[0:4], selfExt4)
	binary.LittleEndian.PutUint16(blk[4:6], 12)
	blk[6] = 1
	blk[7] = ftDir
	blk[8] = '.'

	binary.LittleEndian.PutUint32(blk[12:16], parentExt4)
	binary.LittleEndian.PutUint16(blk[16:18], 12)
	blk[18] = 2
	blk[19] = ftDir
	copy(blk[20:22], "..")

	off, lastOff := 24, 12
	for _, e := range entries {
		minRecLen := dirEntryRecLen(len(e.Name))
		if off+minRecLen > BlockSize {
			binary.LittleEndian.PutUint16(blk[lastOff+4:lastOff+6], uint16(BlockSize-lastOff))
			blocks = append(blocks, blk)
			blk = make([]byte, BlockSize)
			off = 0
		}
		binary.LittleEndian.PutUint32(blk[off:off+4], inputToExt4[e.Ino])
		binary.LittleEndian.PutUint16(blk[off+4:off+6], uint16(minRecLen))
		blk[off+6] = uint8(len(e.Name))
		blk[off+7] = kindFileType[e.Kind]
		copy(blk[off+dirEntryHeaderSize:], e.Name)
		lastOff = off
		off += minRecLen
	}
	binary.LittleEndian.PutUint16(blk[lastOff+4:lastOff+6], uint16(BlockSize-lastOff))
	return append(blocks, blk)
}
