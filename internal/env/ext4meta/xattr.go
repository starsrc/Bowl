package ext4meta

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math/bits"
	"slices"
	"strings"
)

const (
	xattrMagic         uint32 = 0xEA020000
	xattrMagicSize            = 4
	xattrHeaderSize           = 32
	xattrEntryBaseSize        = 16
	xattrTerminatorLen        = 4

	xattrIdxUser            uint8 = 1
	xattrIdxPOSIXACLAccess  uint8 = 2
	xattrIdxPOSIXACLDefault uint8 = 3
	xattrIdxTrusted         uint8 = 4
	xattrIdxSecurity        uint8 = 6
	xattrIdxSystem          uint8 = 7
	xattrIdxRichACL         uint8 = 8
)

var xattrNamespaces = []struct {
	idx    uint8
	prefix string
	exact  bool
}{
	{idx: xattrIdxPOSIXACLAccess, prefix: "system.posix_acl_access", exact: true},
	{idx: xattrIdxPOSIXACLDefault, prefix: "system.posix_acl_default", exact: true},
	{idx: xattrIdxRichACL, prefix: "system.richacl", exact: true},
	{idx: xattrIdxUser, prefix: "user."},
	{idx: xattrIdxTrusted, prefix: "trusted."},
	{idx: xattrIdxSecurity, prefix: "security."},
	{idx: xattrIdxSystem, prefix: "system."},
}

type xattrItem struct {
	idx    uint8
	suffix string
	val    []byte
}

func extractXattrs(xattrs map[string][]byte) []xattrItem {
	if len(xattrs) == 0 {
		return nil
	}
	items := make([]xattrItem, 0, len(xattrs))
	for name, val := range xattrs {
		for _, ns := range xattrNamespaces {
			var suffix string
			if ns.exact {
				if name != ns.prefix {
					continue
				}
			} else {
				var ok bool
				if suffix, ok = strings.CutPrefix(name, ns.prefix); !ok {
					continue
				}
			}
			items = append(items, xattrItem{idx: ns.idx, suffix: suffix, val: val})
			break
		}
	}
	slices.SortFunc(items, func(a, b xattrItem) int {
		if c := cmp.Compare(a.idx, b.idx); c != 0 {
			return c
		}
		if c := cmp.Compare(len(a.suffix), len(b.suffix)); c != 0 {
			return c
		}
		return cmp.Compare(a.suffix, b.suffix)
	})
	return items
}

func xattrsFitInline(items []xattrItem) bool {
	avail := inodeSize - goodOldInodeSize - extraISize - xattrMagicSize
	used := xattrTerminatorLen
	for _, it := range items {
		used += align4(xattrEntryBaseSize+len(it.suffix)) + align4(len(it.val))
	}
	return used <= avail
}

func encodeInlineXattrs(items []xattrItem) ([]byte, bool) {
	if !xattrsFitInline(items) {
		return nil, false
	}
	buf := make([]byte, inodeSize-goodOldInodeSize-extraISize)
	binary.LittleEndian.PutUint32(buf[0:xattrMagicSize], xattrMagic)
	area := buf[xattrMagicSize:]
	entryOff := 0
	valPos := len(area)

	for _, it := range items {
		var valOffs uint16
		if len(it.val) > 0 {
			valPos -= align4(len(it.val))
			copy(area[valPos:valPos+len(it.val)], it.val)
			valOffs = uint16(valPos)
		}
		dst := area[entryOff:]
		dst[0] = uint8(len(it.suffix))
		dst[1] = it.idx
		binary.LittleEndian.PutUint16(dst[2:4], valOffs)
		binary.LittleEndian.PutUint32(dst[8:12], uint32(len(it.val)))
		copy(dst[xattrEntryBaseSize:], it.suffix)
		entryOff += align4(xattrEntryBaseSize + len(it.suffix))
	}
	return buf, true
}

func encodeExternalXattrBlock(items []xattrItem) ([]byte, error) {
	blk := make([]byte, BlockSize)
	binary.LittleEndian.PutUint32(blk[0:4], xattrMagic)
	binary.LittleEndian.PutUint32(blk[4:8], 1)
	binary.LittleEndian.PutUint32(blk[8:12], 1)

	entryOff := xattrHeaderSize
	valPos := BlockSize
	var blockHash uint32
	zeroHash := false

	for _, it := range items {
		entrySize := align4(xattrEntryBaseSize + len(it.suffix))
		paddedVal := align4(len(it.val))
		if entryOff+entrySize+xattrTerminatorLen > valPos-paddedVal {
			return nil, fmt.Errorf("%w: xattrs exceed 4KiB external xattr block", ErrInvalidFormat)
		}
		var valOffs uint16
		if len(it.val) > 0 {
			valPos -= paddedVal
			copy(blk[valPos:valPos+len(it.val)], it.val)
			valOffs = uint16(valPos)
		}

		var eh uint32
		for i := range len(it.suffix) {
			eh = bits.RotateLeft32(eh, 5) ^ uint32(it.suffix[i])
		}
		for off := 0; off < paddedVal; off += 4 {
			eh = bits.RotateLeft32(eh, 16) ^ binary.LittleEndian.Uint32(blk[valPos+off:valPos+off+4])
		}
		if eh == 0 {
			zeroHash = true
		} else if !zeroHash {
			blockHash = bits.RotateLeft32(blockHash, 16) ^ eh
		}

		dst := blk[entryOff:]
		dst[0] = uint8(len(it.suffix))
		dst[1] = it.idx
		binary.LittleEndian.PutUint16(dst[2:4], valOffs)
		binary.LittleEndian.PutUint32(dst[8:12], uint32(len(it.val)))
		binary.LittleEndian.PutUint32(dst[12:16], eh)
		copy(dst[xattrEntryBaseSize:], it.suffix)
		entryOff += entrySize
	}

	if zeroHash {
		blockHash = 0
	}
	binary.LittleEndian.PutUint32(blk[12:16], blockHash)
	return blk, nil
}
