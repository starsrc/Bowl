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

type xattrNamespace struct {
	idx    uint8
	prefix string
	exact  bool
}

var xattrNamespaces = []xattrNamespace{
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

func splitXattrName(full string) (idx uint8, suffix string, ok bool) {
	for _, ns := range xattrNamespaces {
		if ns.exact {
			if full == ns.prefix {
				return ns.idx, "", true
			}
			continue
		}
		if rest, matched := strings.CutPrefix(full, ns.prefix); matched {
			return ns.idx, rest, true
		}
	}
	return 0, "", false
}

func joinXattrName(idx uint8, suffix string) (string, bool) {
	for _, ns := range xattrNamespaces {
		if ns.idx == idx {
			return ns.prefix + suffix, true
		}
	}
	return "", false
}

func ParseInlineXattrs(inlineBody []byte) (map[string][]byte, error) {
	if len(inlineBody) < xattrMagicSize {
		return nil, nil
	}
	if binary.LittleEndian.Uint32(inlineBody[0:xattrMagicSize]) != xattrMagic {
		return nil, nil
	}
	return parseXattrEntries(inlineBody[xattrMagicSize:], inlineBody[xattrMagicSize:])
}

func ParseExternalXattrBlock(blk []byte) (map[string][]byte, error) {
	if len(blk) < xattrHeaderSize {
		return nil, fmt.Errorf("%w: xattr block too small: got %d, want at least %d", ErrInvalidFormat, len(blk), xattrHeaderSize)
	}
	if binary.LittleEndian.Uint32(blk[0:xattrMagicSize]) != xattrMagic {
		return nil, fmt.Errorf("%w: bad xattr block magic", ErrInvalidFormat)
	}
	return parseXattrEntries(blk[xattrHeaderSize:], blk)
}

func parseXattrEntries(entriesBuf, valueBase []byte) (map[string][]byte, error) {
	var out map[string][]byte
	off := 0
	for off+xattrTerminatorLen <= len(entriesBuf) {
		if binary.LittleEndian.Uint32(entriesBuf[off:off+xattrTerminatorLen]) == 0 {
			break
		}
		if off+xattrEntryBaseSize > len(entriesBuf) {
			return nil, fmt.Errorf("%w: truncated xattr entry", ErrInvalidFormat)
		}
		nameLen := int(entriesBuf[off])
		nameIdx := entriesBuf[off+1]
		valOffs := int(binary.LittleEndian.Uint16(entriesBuf[off+2 : off+4]))
		valInum := binary.LittleEndian.Uint32(entriesBuf[off+4 : off+8])
		valSize := int(binary.LittleEndian.Uint32(entriesBuf[off+8 : off+12]))
		entrySize := align4(xattrEntryBaseSize + nameLen)
		if off+entrySize > len(entriesBuf) {
			return nil, fmt.Errorf("%w: xattr entry name overflows buffer", ErrInvalidFormat)
		}
		suffix := string(entriesBuf[off+xattrEntryBaseSize : off+xattrEntryBaseSize+nameLen])
		fullName, ok := joinXattrName(nameIdx, suffix)
		if ok && valInum == 0 {
			if valOffs < 0 || valSize < 0 || valOffs+valSize > len(valueBase) {
				return nil, fmt.Errorf("%w: xattr value out of bounds", ErrInvalidFormat)
			}
			if out == nil {
				out = make(map[string][]byte)
			}
			val := make([]byte, valSize)
			copy(val, valueBase[valOffs:valOffs+valSize])
			out[fullName] = val
		}
		off += entrySize
	}
	return out, nil
}

func extractXattrs(xattrs map[string][]byte) []xattrItem {
	if len(xattrs) == 0 {
		return nil
	}
	items := make([]xattrItem, 0, len(xattrs))
	for name, val := range xattrs {
		idx, suffix, ok := splitXattrName(name)
		if !ok || len(suffix) > 255 {
			continue
		}
		items = append(items, xattrItem{
			idx:    idx,
			suffix: suffix,
			val:    val,
		})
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
	avail := InodeSize - GoodOldInodeSize - extraISize - xattrMagicSize
	usedEntries := xattrTerminatorLen
	usedValues := 0
	for _, it := range items {
		usedEntries += align4(xattrEntryBaseSize + len(it.suffix))
		usedValues += align4(len(it.val))
	}
	return usedEntries+usedValues <= avail
}

func writeXattrEntry(dst []byte, it xattrItem, valOffs uint16, hash uint32) {
	dst[0] = uint8(len(it.suffix))
	dst[1] = it.idx
	binary.LittleEndian.PutUint16(dst[2:4], valOffs)
	binary.LittleEndian.PutUint32(dst[4:8], 0)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(len(it.val)))
	binary.LittleEndian.PutUint32(dst[12:16], hash)
	copy(dst[xattrEntryBaseSize:], it.suffix)
}

func encodeInlineXattrs(items []xattrItem) ([]byte, bool) {
	totalSpace := InodeSize - GoodOldInodeSize - extraISize
	if !xattrsFitInline(items) {
		return nil, false
	}
	buf := make([]byte, totalSpace)
	binary.LittleEndian.PutUint32(buf[0:xattrMagicSize], xattrMagic)
	area := buf[xattrMagicSize:]
	entryOff := 0
	valPos := len(area)

	for _, it := range items {
		paddedVal := align4(len(it.val))
		valOffs := uint16(0)
		if len(it.val) > 0 {
			valPos -= paddedVal
			copy(area[valPos:valPos+len(it.val)], it.val)
			valOffs = uint16(valPos)
		}
		writeXattrEntry(area[entryOff:], it, valOffs, 0)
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
	hashes := make([]uint32, 0, len(items))

	for _, it := range items {
		entrySize := align4(xattrEntryBaseSize + len(it.suffix))
		paddedVal := align4(len(it.val))
		if entryOff+entrySize+xattrTerminatorLen > valPos-paddedVal {
			return nil, fmt.Errorf("%w: xattrs exceed 4KiB external xattr block", ErrInvalidFormat)
		}
		valOffs := uint16(0)
		if len(it.val) > 0 {
			valPos -= paddedVal
			copy(blk[valPos:valPos+len(it.val)], it.val)
			valOffs = uint16(valPos)
		}
		eh := xattrEntryHash(it.suffix, it.val)
		hashes = append(hashes, eh)
		writeXattrEntry(blk[entryOff:], it, valOffs, eh)
		entryOff += entrySize
	}

	binary.LittleEndian.PutUint32(blk[12:16], xattrBlockHash(hashes))
	return blk, nil
}

func xattrEntryHash(suffix string, val []byte) uint32 {
	var hash uint32
	for i := range len(suffix) {
		hash = bits.RotateLeft32(hash, 5) ^ uint32(suffix[i])
	}
	paddedLen := align4(len(val))
	for off := 0; off < paddedLen; off += 4 {
		var word uint32
		for b := range 4 {
			if off+b >= len(val) {
				break
			}
			word |= uint32(val[off+b]) << (8 * b)
		}
		hash = bits.RotateLeft32(hash, 16) ^ word
	}
	return hash
}

func xattrBlockHash(entryHashes []uint32) uint32 {
	var hash uint32
	for _, eh := range entryHashes {
		if eh == 0 {
			return 0
		}
		hash = bits.RotateLeft32(hash, 16) ^ eh
	}
	return hash
}
