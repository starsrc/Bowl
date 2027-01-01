package ext4meta

import (
	"encoding/binary"
	"errors"
)

const BlockSize = 4096

var ErrInvalidFormat = errors.New("ext4meta: invalid format")

const (
	logBlockSize          = 2
	inodeSize             = 256
	goodOldInodeSize      = 128
	groupDescSize         = 32
	blocksPerGroup        = 32768
	inodesPerGroup uint32 = 8192
	itableBlocks   uint32 = (inodesPerGroup * inodeSize) / BlockSize
	superblockOffset      = 1024
	superblockSize        = 1024
	superMagic            = 0xEF53
	rootIno        uint32 = 2
	journalIno     uint32 = 8
	journalBlocks  uint32 = 4096
	fastSymlinkMaxLen     = 60

	extraISize        = 32
	defaultVolumeName = "bowl-env"

	validFS                = 1
	errorsContinue         = 1
	dynamicRev             = 1
	firstIno        uint32 = 11
	sectorSize             = 512
	dxHashHalfMD4   uint8  = 1
	jnlBackupBlocks uint8  = 1
	signedDirHash   uint32 = 0x0001
	maxMntUnlimited uint16 = 0xFFFF

	featureCompatJournal       uint32 = 0x0004
	featureCompatExtAttr       uint32 = 0x0008
	featureCompatDirIndex      uint32 = 0x0020
	featureCompatOrphanFile    uint32 = 0x1000
	featureIncompatFiletype    uint32 = 0x0002
	featureIncompatExtents     uint32 = 0x0040
	featureIncompatFlexBG      uint32 = 0x0200
	featureROCompatSparseSuper uint32 = 0x0001
	featureROCompatLargeFile   uint32 = 0x0002
	featureROCompatGDTCSum     uint32 = 0x0010
	featureROCompatExtraISize  uint32 = 0x0040

	logGroupsPerFlex uint8 = 4

	jbd2Magic        uint32 = 0xC03B3998
	jbd2SuperblockV2 uint32 = 4

	orphanBlockMagic uint32 = 0x0b10ca04
	orphanFileBlocks uint32 = 64
)

const (
	sbOffInodesCount      = 0x00
	sbOffBlocksCount      = 0x04
	sbOffFreeBlocksCount  = 0x0C
	sbOffFreeInodesCount  = 0x10
	sbOffLogBlockSize     = 0x18
	sbOffLogClusterSize   = 0x1C
	sbOffBlocksPerGroup   = 0x20
	sbOffClustersPerGrp   = 0x24
	sbOffInodesPerGroup   = 0x28
	sbOffWriteTime        = 0x30
	sbOffMaxMntCount      = 0x36
	sbOffMagic            = 0x38
	sbOffState            = 0x3A
	sbOffErrors           = 0x3C
	sbOffLastCheck        = 0x40
	sbOffRevLevel         = 0x4C
	sbOffFirstIno         = 0x54
	sbOffInodeSize        = 0x58
	sbOffBlockGroupNr     = 0x5A
	sbOffFeatureCompat    = 0x5C
	sbOffFeatureIncompat  = 0x60
	sbOffFeatureROCompat  = 0x64
	sbOffUUID             = 0x68
	sbOffVolumeName       = 0x78
	sbOffJournalInum      = 0xE0
	sbOffHashSeed         = 0xEC
	sbOffDefHashVersion   = 0xFC
	sbOffJnlBackupType    = 0xFD
	sbOffMkfsTime         = 0x108
	sbOffJnlBlocks        = 0x10C
	sbOffMinExtraISize    = 0x15C
	sbOffWantExtraISize   = 0x15E
	sbOffFlags            = 0x160
	sbOffLogGroupsPerFlex = 0x174
	sbOffOrphanFileInum   = 0x280

	gdOffBlockBitmapLo   = 0x00
	gdOffInodeBitmapLo   = 0x04
	gdOffInodeTableLo    = 0x08
	gdOffFreeBlocksCount = 0x0C
	gdOffFreeInodesCount = 0x0E
	gdOffUsedDirsCount   = 0x10
	gdOffFlags           = 0x12
	gdOffItableUnused    = 0x1C
	gdOffChecksum        = 0x1E

	bgFlagInodeUninit uint16 = 0x0001
	bgFlagBlockUninit uint16 = 0x0002
	bgFlagInodeZeroed uint16 = 0x0004
)

type superblock struct {
	InodesCount     uint32
	BlocksCount     uint32
	FreeBlocksCount uint32
	FreeInodesCount uint32
	WriteTime       uint32
	BlockGroupNr    uint16
	FeatureCompat   uint32
	UUID            [16]byte
	HashSeed        [4]uint32
	JournalBlocks   [inodeBlockBytes]byte
}

func hasSuper(group uint32) bool {
	if group == 0 || group == 1 {
		return true
	}
	return isPowerOf(group, 3) || isPowerOf(group, 5) || isPowerOf(group, 7)
}

func isPowerOf(v, base uint32) bool {
	if v < base {
		return false
	}
	for v%base == 0 {
		v /= base
	}
	return v == 1
}

func align4(n int) int {
	return (n + 3) &^ 3
}

func encodeSuperblock(dst []byte, sb superblock) {
	binary.LittleEndian.PutUint32(dst[sbOffInodesCount:sbOffInodesCount+4], sb.InodesCount)
	binary.LittleEndian.PutUint32(dst[sbOffBlocksCount:sbOffBlocksCount+4], sb.BlocksCount)
	binary.LittleEndian.PutUint32(dst[sbOffFreeBlocksCount:sbOffFreeBlocksCount+4], sb.FreeBlocksCount)
	binary.LittleEndian.PutUint32(dst[sbOffFreeInodesCount:sbOffFreeInodesCount+4], sb.FreeInodesCount)
	binary.LittleEndian.PutUint32(dst[sbOffLogBlockSize:sbOffLogBlockSize+4], logBlockSize)
	binary.LittleEndian.PutUint32(dst[sbOffLogClusterSize:sbOffLogClusterSize+4], logBlockSize)
	binary.LittleEndian.PutUint32(dst[sbOffBlocksPerGroup:sbOffBlocksPerGroup+4], blocksPerGroup)
	binary.LittleEndian.PutUint32(dst[sbOffClustersPerGrp:sbOffClustersPerGrp+4], blocksPerGroup)
	binary.LittleEndian.PutUint32(dst[sbOffInodesPerGroup:sbOffInodesPerGroup+4], inodesPerGroup)
	binary.LittleEndian.PutUint32(dst[sbOffWriteTime:sbOffWriteTime+4], sb.WriteTime)
	binary.LittleEndian.PutUint16(dst[sbOffMaxMntCount:sbOffMaxMntCount+2], maxMntUnlimited)
	binary.LittleEndian.PutUint16(dst[sbOffMagic:sbOffMagic+2], superMagic)
	binary.LittleEndian.PutUint16(dst[sbOffState:sbOffState+2], validFS)
	binary.LittleEndian.PutUint16(dst[sbOffErrors:sbOffErrors+2], errorsContinue)
	binary.LittleEndian.PutUint32(dst[sbOffLastCheck:sbOffLastCheck+4], sb.WriteTime)
	binary.LittleEndian.PutUint32(dst[sbOffRevLevel:sbOffRevLevel+4], dynamicRev)
	binary.LittleEndian.PutUint32(dst[sbOffFirstIno:sbOffFirstIno+4], firstIno)
	binary.LittleEndian.PutUint16(dst[sbOffInodeSize:sbOffInodeSize+2], inodeSize)
	binary.LittleEndian.PutUint16(dst[sbOffBlockGroupNr:sbOffBlockGroupNr+2], sb.BlockGroupNr)
	binary.LittleEndian.PutUint32(dst[sbOffFeatureCompat:sbOffFeatureCompat+4], sb.FeatureCompat)
	binary.LittleEndian.PutUint32(dst[sbOffFeatureIncompat:sbOffFeatureIncompat+4], featureIncompatFiletype|featureIncompatExtents|featureIncompatFlexBG)
	binary.LittleEndian.PutUint32(dst[sbOffFeatureROCompat:sbOffFeatureROCompat+4], featureROCompatSparseSuper|featureROCompatLargeFile|featureROCompatGDTCSum|featureROCompatExtraISize)
	copy(dst[sbOffUUID:sbOffUUID+16], sb.UUID[:])
	copy(dst[sbOffVolumeName:sbOffVolumeName+16], defaultVolumeName)
	binary.LittleEndian.PutUint32(dst[sbOffJournalInum:sbOffJournalInum+4], journalIno)
	for i := range 4 {
		off := sbOffHashSeed + i*4
		binary.LittleEndian.PutUint32(dst[off:off+4], sb.HashSeed[i])
	}
	dst[sbOffDefHashVersion] = dxHashHalfMD4
	dst[sbOffJnlBackupType] = jnlBackupBlocks
	binary.LittleEndian.PutUint32(dst[sbOffMkfsTime:sbOffMkfsTime+4], sb.WriteTime)
	copy(dst[sbOffJnlBlocks:sbOffJnlBlocks+inodeBlockBytes], sb.JournalBlocks[:])
	binary.LittleEndian.PutUint32(dst[sbOffJnlBlocks+64:sbOffJnlBlocks+68], journalBlocks*BlockSize)
	binary.LittleEndian.PutUint16(dst[sbOffMinExtraISize:sbOffMinExtraISize+2], extraISize)
	binary.LittleEndian.PutUint16(dst[sbOffWantExtraISize:sbOffWantExtraISize+2], extraISize)
	binary.LittleEndian.PutUint32(dst[sbOffFlags:sbOffFlags+4], signedDirHash)
	dst[sbOffLogGroupsPerFlex] = logGroupsPerFlex
}

func groupDescChecksum(uuid []byte, group uint32, gd []byte) uint16 {
	var grp [4]byte
	binary.LittleEndian.PutUint32(grp[:], group)
	crc := uint16(0xFFFF)
	for _, chunk := range [3][]byte{uuid, grp[:], gd[:gdOffChecksum]} {
		for _, b := range chunk {
			crc ^= uint16(b)
			for range 8 {
				if crc&1 != 0 {
					crc = (crc >> 1) ^ 0xA001
				} else {
					crc >>= 1
				}
			}
		}
	}
	return crc
}
