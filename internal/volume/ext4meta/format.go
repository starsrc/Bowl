package ext4meta

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	BlockSize        = 4096
	LogBlockSize     = 2
	InodeSize        = 256
	GoodOldInodeSize = 128
	GroupDescSize    = 32
	GroupDesc64Size  = 64
	BlocksPerGroup   = 32768

	SuperblockOffset = 1024
	SuperblockSize   = 1024
	SuperMagic       = 0xEF53

	RootIno           uint32 = 2
	FastSymlinkMaxLen        = 60

	FeatureCompatDirIndex uint32 = 0x0020
	FeatureIncompat64Bit  uint32 = 0x0080
)

const (
	extraISize            = 32
	defaultInodesPerGroup = 8192
	diskSizeAlignment     = int64(BlocksPerGroup) * BlockSize
	defaultDiskSizeBytes  = int64(16) << 30

	validFS               = 1
	errorsContinue        = 1
	osLinux               = 0
	dynamicRev            = 1
	firstIno       uint32 = 11
	sectorSize            = 512

	dxHashHalfMD4          uint8  = 1
	superFlagSignedDirHash uint32 = 0x0001
	maxMntCountUnlimited   uint16 = 0xFFFF

	featureCompatExtAttr       uint32 = 0x0008
	featureIncompatFiletype    uint32 = 0x0002
	featureIncompatExtents     uint32 = 0x0040
	featureROCompatSparseSuper uint32 = 0x0001
	featureROCompatLargeFile   uint32 = 0x0002
	featureROCompatExtraISize  uint32 = 0x0040
)

const (
	sbOffInodesCount     = 0x00
	sbOffBlocksCount     = 0x04
	sbOffFreeBlocksCount = 0x0C
	sbOffFreeInodesCount = 0x10
	sbOffFirstDataBlock  = 0x14
	sbOffLogBlockSize    = 0x18
	sbOffLogClusterSize  = 0x1C
	sbOffBlocksPerGroup  = 0x20
	sbOffClustersPerGrp  = 0x24
	sbOffInodesPerGroup  = 0x28
	sbOffMountTime       = 0x2C
	sbOffWriteTime       = 0x30
	sbOffMaxMntCount     = 0x36
	sbOffMagic           = 0x38
	sbOffState           = 0x3A
	sbOffErrors          = 0x3C
	sbOffLastCheck       = 0x40
	sbOffCreatorOS       = 0x48
	sbOffRevLevel        = 0x4C
	sbOffFirstIno        = 0x54
	sbOffInodeSize       = 0x58
	sbOffBlockGroupNr    = 0x5A
	sbOffFeatureCompat   = 0x5C
	sbOffFeatureIncompat = 0x60
	sbOffFeatureROCompat = 0x64
	sbOffUUID            = 0x68
	sbOffVolumeName      = 0x78
	sbOffHashSeed        = 0xEC
	sbOffDefHashVersion  = 0xFC
	sbOffDescSize        = 0xFE
	sbOffMkfsTime        = 0x108
	sbOffMinExtraISize   = 0x15C
	sbOffWantExtraISize  = 0x15E
	sbOffFlags           = 0x160

	gdOffBlockBitmapLo   = 0x00
	gdOffInodeBitmapLo   = 0x04
	gdOffInodeTableLo    = 0x08
	gdOffFreeBlocksCount = 0x0C
	gdOffFreeInodesCount = 0x0E
	gdOffUsedDirsCount   = 0x10
	gdOffFlags           = 0x12
	gdOffBlockBitmapHi   = 0x20
	gdOffInodeBitmapHi   = 0x24
	gdOffInodeTableHi    = 0x28
)

var ErrInvalidFormat = errors.New("ext4meta: invalid format")

type Superblock struct {
	InodesCount     uint32
	BlocksCount     uint32
	FreeBlocksCount uint32
	FreeInodesCount uint32
	FirstDataBlock  uint32
	LogBlockSize    uint32
	BlocksPerGroup  uint32
	InodesPerGroup  uint32
	MountTime       uint32
	WriteTime       uint32
	Magic           uint16
	State           uint16
	Errors          uint16
	LastCheck       uint32
	CreatorOS       uint32
	RevLevel        uint32
	FirstIno        uint32
	InodeSize       uint16
	BlockGroupNr    uint16
	FeatureCompat   uint32
	FeatureIncompat uint32
	FeatureROCompat uint32
	UUID            [16]byte
	VolumeName      [16]byte
	HashSeed        [4]uint32
	DefHashVersion  uint8
	DescSize        uint16
	MkfsTime        uint32
	MinExtraISize   uint16
	WantExtraISize  uint16
	Flags           uint32
}

type GroupDesc struct {
	BlockBitmapLo   uint32
	InodeBitmapLo   uint32
	InodeTableLo    uint32
	FreeBlocksCount uint16
	FreeInodesCount uint16
	UsedDirsCount   uint16
	Flags           uint16
	BlockBitmapHi   uint32
	InodeBitmapHi   uint32
	InodeTableHi    uint32
}

func (gd GroupDesc) InodeTable() uint64 {
	return uint64(gd.InodeTableLo) | (uint64(gd.InodeTableHi) << 32)
}

func AlignDiskSize(requested int64) int64 {
	if requested <= 0 {
		return defaultDiskSizeBytes
	}
	rem := requested % diskSizeAlignment
	if rem == 0 {
		return requested
	}
	return requested + (diskSizeAlignment - rem)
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

func encodeSuperblock(dst []byte, sb Superblock) error {
	if len(dst) < SuperblockSize {
		return fmt.Errorf("%w: superblock buffer too small: got %d, want at least %d", ErrInvalidFormat, len(dst), SuperblockSize)
	}
	clear(dst[:SuperblockSize])
	binary.LittleEndian.PutUint32(dst[sbOffInodesCount:sbOffInodesCount+4], sb.InodesCount)
	binary.LittleEndian.PutUint32(dst[sbOffBlocksCount:sbOffBlocksCount+4], sb.BlocksCount)
	binary.LittleEndian.PutUint32(dst[sbOffFreeBlocksCount:sbOffFreeBlocksCount+4], sb.FreeBlocksCount)
	binary.LittleEndian.PutUint32(dst[sbOffFreeInodesCount:sbOffFreeInodesCount+4], sb.FreeInodesCount)
	binary.LittleEndian.PutUint32(dst[sbOffFirstDataBlock:sbOffFirstDataBlock+4], sb.FirstDataBlock)
	binary.LittleEndian.PutUint32(dst[sbOffLogBlockSize:sbOffLogBlockSize+4], sb.LogBlockSize)
	binary.LittleEndian.PutUint32(dst[sbOffLogClusterSize:sbOffLogClusterSize+4], sb.LogBlockSize)
	binary.LittleEndian.PutUint32(dst[sbOffBlocksPerGroup:sbOffBlocksPerGroup+4], sb.BlocksPerGroup)
	binary.LittleEndian.PutUint32(dst[sbOffClustersPerGrp:sbOffClustersPerGrp+4], sb.BlocksPerGroup)
	binary.LittleEndian.PutUint32(dst[sbOffInodesPerGroup:sbOffInodesPerGroup+4], sb.InodesPerGroup)
	binary.LittleEndian.PutUint32(dst[sbOffMountTime:sbOffMountTime+4], sb.MountTime)
	binary.LittleEndian.PutUint32(dst[sbOffWriteTime:sbOffWriteTime+4], sb.WriteTime)
	binary.LittleEndian.PutUint16(dst[sbOffMaxMntCount:sbOffMaxMntCount+2], maxMntCountUnlimited)
	binary.LittleEndian.PutUint16(dst[sbOffMagic:sbOffMagic+2], sb.Magic)
	binary.LittleEndian.PutUint16(dst[sbOffState:sbOffState+2], sb.State)
	binary.LittleEndian.PutUint16(dst[sbOffErrors:sbOffErrors+2], sb.Errors)
	binary.LittleEndian.PutUint32(dst[sbOffLastCheck:sbOffLastCheck+4], sb.LastCheck)
	binary.LittleEndian.PutUint32(dst[sbOffCreatorOS:sbOffCreatorOS+4], sb.CreatorOS)
	binary.LittleEndian.PutUint32(dst[sbOffRevLevel:sbOffRevLevel+4], sb.RevLevel)
	binary.LittleEndian.PutUint32(dst[sbOffFirstIno:sbOffFirstIno+4], sb.FirstIno)
	binary.LittleEndian.PutUint16(dst[sbOffInodeSize:sbOffInodeSize+2], sb.InodeSize)
	binary.LittleEndian.PutUint16(dst[sbOffBlockGroupNr:sbOffBlockGroupNr+2], sb.BlockGroupNr)
	binary.LittleEndian.PutUint32(dst[sbOffFeatureCompat:sbOffFeatureCompat+4], sb.FeatureCompat)
	binary.LittleEndian.PutUint32(dst[sbOffFeatureIncompat:sbOffFeatureIncompat+4], sb.FeatureIncompat)
	binary.LittleEndian.PutUint32(dst[sbOffFeatureROCompat:sbOffFeatureROCompat+4], sb.FeatureROCompat)
	copy(dst[sbOffUUID:sbOffUUID+16], sb.UUID[:])
	copy(dst[sbOffVolumeName:sbOffVolumeName+16], sb.VolumeName[:])
	for i := range 4 {
		off := sbOffHashSeed + i*4
		binary.LittleEndian.PutUint32(dst[off:off+4], sb.HashSeed[i])
	}
	dst[sbOffDefHashVersion] = sb.DefHashVersion
	binary.LittleEndian.PutUint16(dst[sbOffDescSize:sbOffDescSize+2], sb.DescSize)
	binary.LittleEndian.PutUint32(dst[sbOffMkfsTime:sbOffMkfsTime+4], sb.MkfsTime)
	binary.LittleEndian.PutUint16(dst[sbOffMinExtraISize:sbOffMinExtraISize+2], sb.MinExtraISize)
	binary.LittleEndian.PutUint16(dst[sbOffWantExtraISize:sbOffWantExtraISize+2], sb.WantExtraISize)
	binary.LittleEndian.PutUint32(dst[sbOffFlags:sbOffFlags+4], sb.Flags)
	return nil
}

func DecodeSuperblock(src []byte) (Superblock, error) {
	if len(src) < SuperblockSize {
		return Superblock{}, fmt.Errorf("%w: superblock buffer too small: got %d, want at least %d", ErrInvalidFormat, len(src), SuperblockSize)
	}
	magic := binary.LittleEndian.Uint16(src[sbOffMagic : sbOffMagic+2])
	if magic != SuperMagic {
		return Superblock{}, fmt.Errorf("%w: bad ext4 superblock magic 0x%04x", ErrInvalidFormat, magic)
	}
	sb := Superblock{
		InodesCount:     binary.LittleEndian.Uint32(src[sbOffInodesCount : sbOffInodesCount+4]),
		BlocksCount:     binary.LittleEndian.Uint32(src[sbOffBlocksCount : sbOffBlocksCount+4]),
		FreeBlocksCount: binary.LittleEndian.Uint32(src[sbOffFreeBlocksCount : sbOffFreeBlocksCount+4]),
		FreeInodesCount: binary.LittleEndian.Uint32(src[sbOffFreeInodesCount : sbOffFreeInodesCount+4]),
		FirstDataBlock:  binary.LittleEndian.Uint32(src[sbOffFirstDataBlock : sbOffFirstDataBlock+4]),
		LogBlockSize:    binary.LittleEndian.Uint32(src[sbOffLogBlockSize : sbOffLogBlockSize+4]),
		BlocksPerGroup:  binary.LittleEndian.Uint32(src[sbOffBlocksPerGroup : sbOffBlocksPerGroup+4]),
		InodesPerGroup:  binary.LittleEndian.Uint32(src[sbOffInodesPerGroup : sbOffInodesPerGroup+4]),
		MountTime:       binary.LittleEndian.Uint32(src[sbOffMountTime : sbOffMountTime+4]),
		WriteTime:       binary.LittleEndian.Uint32(src[sbOffWriteTime : sbOffWriteTime+4]),
		Magic:           magic,
		State:           binary.LittleEndian.Uint16(src[sbOffState : sbOffState+2]),
		Errors:          binary.LittleEndian.Uint16(src[sbOffErrors : sbOffErrors+2]),
		LastCheck:       binary.LittleEndian.Uint32(src[sbOffLastCheck : sbOffLastCheck+4]),
		CreatorOS:       binary.LittleEndian.Uint32(src[sbOffCreatorOS : sbOffCreatorOS+4]),
		RevLevel:        binary.LittleEndian.Uint32(src[sbOffRevLevel : sbOffRevLevel+4]),
		FirstIno:        binary.LittleEndian.Uint32(src[sbOffFirstIno : sbOffFirstIno+4]),
		InodeSize:       binary.LittleEndian.Uint16(src[sbOffInodeSize : sbOffInodeSize+2]),
		BlockGroupNr:    binary.LittleEndian.Uint16(src[sbOffBlockGroupNr : sbOffBlockGroupNr+2]),
		FeatureCompat:   binary.LittleEndian.Uint32(src[sbOffFeatureCompat : sbOffFeatureCompat+4]),
		FeatureIncompat: binary.LittleEndian.Uint32(src[sbOffFeatureIncompat : sbOffFeatureIncompat+4]),
		FeatureROCompat: binary.LittleEndian.Uint32(src[sbOffFeatureROCompat : sbOffFeatureROCompat+4]),
		DefHashVersion:  src[sbOffDefHashVersion],
		DescSize:        binary.LittleEndian.Uint16(src[sbOffDescSize : sbOffDescSize+2]),
		MkfsTime:        binary.LittleEndian.Uint32(src[sbOffMkfsTime : sbOffMkfsTime+4]),
		MinExtraISize:   binary.LittleEndian.Uint16(src[sbOffMinExtraISize : sbOffMinExtraISize+2]),
		WantExtraISize:  binary.LittleEndian.Uint16(src[sbOffWantExtraISize : sbOffWantExtraISize+2]),
		Flags:           binary.LittleEndian.Uint32(src[sbOffFlags : sbOffFlags+4]),
	}
	copy(sb.UUID[:], src[sbOffUUID:sbOffUUID+16])
	copy(sb.VolumeName[:], src[sbOffVolumeName:sbOffVolumeName+16])
	for i := range 4 {
		off := sbOffHashSeed + i*4
		sb.HashSeed[i] = binary.LittleEndian.Uint32(src[off : off+4])
	}
	return sb, nil
}

func encodeGroupDesc(dst []byte, gd GroupDesc) error {
	if len(dst) < GroupDescSize {
		return fmt.Errorf("%w: group descriptor buffer too small: got %d, want at least %d", ErrInvalidFormat, len(dst), GroupDescSize)
	}
	clear(dst[:GroupDescSize])
	binary.LittleEndian.PutUint32(dst[gdOffBlockBitmapLo:gdOffBlockBitmapLo+4], gd.BlockBitmapLo)
	binary.LittleEndian.PutUint32(dst[gdOffInodeBitmapLo:gdOffInodeBitmapLo+4], gd.InodeBitmapLo)
	binary.LittleEndian.PutUint32(dst[gdOffInodeTableLo:gdOffInodeTableLo+4], gd.InodeTableLo)
	binary.LittleEndian.PutUint16(dst[gdOffFreeBlocksCount:gdOffFreeBlocksCount+2], gd.FreeBlocksCount)
	binary.LittleEndian.PutUint16(dst[gdOffFreeInodesCount:gdOffFreeInodesCount+2], gd.FreeInodesCount)
	binary.LittleEndian.PutUint16(dst[gdOffUsedDirsCount:gdOffUsedDirsCount+2], gd.UsedDirsCount)
	binary.LittleEndian.PutUint16(dst[gdOffFlags:gdOffFlags+2], gd.Flags)
	return nil
}

func DecodeGroupDesc(src []byte) (GroupDesc, error) {
	if len(src) < GroupDescSize {
		return GroupDesc{}, fmt.Errorf("%w: group descriptor buffer too small: got %d, want at least %d", ErrInvalidFormat, len(src), GroupDescSize)
	}
	gd := GroupDesc{
		BlockBitmapLo:   binary.LittleEndian.Uint32(src[gdOffBlockBitmapLo : gdOffBlockBitmapLo+4]),
		InodeBitmapLo:   binary.LittleEndian.Uint32(src[gdOffInodeBitmapLo : gdOffInodeBitmapLo+4]),
		InodeTableLo:    binary.LittleEndian.Uint32(src[gdOffInodeTableLo : gdOffInodeTableLo+4]),
		FreeBlocksCount: binary.LittleEndian.Uint16(src[gdOffFreeBlocksCount : gdOffFreeBlocksCount+2]),
		FreeInodesCount: binary.LittleEndian.Uint16(src[gdOffFreeInodesCount : gdOffFreeInodesCount+2]),
		UsedDirsCount:   binary.LittleEndian.Uint16(src[gdOffUsedDirsCount : gdOffUsedDirsCount+2]),
		Flags:           binary.LittleEndian.Uint16(src[gdOffFlags : gdOffFlags+2]),
	}
	if len(src) >= GroupDesc64Size {
		gd.BlockBitmapHi = binary.LittleEndian.Uint32(src[gdOffBlockBitmapHi : gdOffBlockBitmapHi+4])
		gd.InodeBitmapHi = binary.LittleEndian.Uint32(src[gdOffInodeBitmapHi : gdOffInodeBitmapHi+4])
		gd.InodeTableHi = binary.LittleEndian.Uint32(src[gdOffInodeTableHi : gdOffInodeTableHi+4])
	}
	return gd, nil
}
