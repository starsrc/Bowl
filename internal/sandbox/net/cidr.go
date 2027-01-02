package net

import (
	"cmp"
	"encoding/binary"
	"math/bits"
	"net/netip"
	"slices"
)

type ipInterval struct {
	start uint32
	end   uint32
}

func MergeIPv4Prefixes(prefixes []netip.Prefix) []netip.Prefix {
	merged := mergeIPv4Intervals(prefixes)
	if len(merged) == 0 {
		return nil
	}
	out := make([]netip.Prefix, 0, len(merged))
	for _, iv := range merged {
		cur := uint64(iv.start)
		end := uint64(iv.end)
		for cur <= end {
			maxBits := min(bits.TrailingZeros64(cur), 32)
			rem := end - cur + 1
			for (uint64(1) << maxBits) > rem {
				maxBits--
			}
			out = append(out, netip.PrefixFrom(uint32ToIPv4(uint32(cur)), 32-maxBits))
			cur += uint64(1) << maxBits
		}
	}
	return out
}

func mergeIPv4Intervals(prefixes []netip.Prefix) []ipInterval {
	if len(prefixes) == 0 {
		return nil
	}
	ivs := make([]ipInterval, 0, len(prefixes))
	for _, p := range prefixes {
		m := p.Masked()
		start := ipv4ToUint32(m.Addr())
		hostMask := uint32((uint64(1) << (32 - m.Bits())) - 1)
		ivs = append(ivs, ipInterval{start: start, end: start | hostMask})
	}
	slices.SortFunc(ivs, func(a, b ipInterval) int {
		if c := cmp.Compare(a.start, b.start); c != 0 {
			return c
		}
		return cmp.Compare(a.end, b.end)
	})
	merged := ivs[:1]
	for _, iv := range ivs[1:] {
		last := &merged[len(merged)-1]
		if uint64(iv.start) <= uint64(last.end)+1 {
			last.end = max(last.end, iv.end)
		} else {
			merged = append(merged, iv)
		}
	}
	return merged
}

func ipv4ToUint32(addr netip.Addr) uint32 {
	b := addr.As4()
	return binary.BigEndian.Uint32(b[:])
}

func uint32ToIPv4(v uint32) netip.Addr {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return netip.AddrFrom4(b)
}

func prefixContainsAddr(prefixes []netip.Prefix, addr netip.Addr) bool {
	for _, p := range prefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}
