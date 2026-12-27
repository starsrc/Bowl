package ext4meta

import (
	"testing"
	"time"
)

func TestFormatHelpersRoundTrip(t *testing.T) {
	t.Run("timestamp", func(t *testing.T) {
		times := []time.Time{
			time.Date(2026, 12, 18, 11, 22, 33, 123456789, time.UTC),
			time.Date(2045, 6, 15, 8, 30, 0, 987654321, time.UTC),
			time.Unix(0, 0).UTC(),
		}
		for _, ts := range times {
			lo, extra := encodeTimestamp(ts)
			got := decodeTimestamp(lo, extra)
			if !got.Equal(ts) {
				t.Errorf("decodeTimestamp(encodeTimestamp(%v)) = %v, want %v", ts, got, ts)
			}
		}
	})

	t.Run("dev_and_rdev", func(t *testing.T) {
		rdevs := [][2]uint32{
			{1, 3},
			{255, 255},
			{259, 0},
			{300, 1024},
		}
		for _, pair := range rdevs {
			dev := encodeDev(pair[0], pair[1])
			maj, min := decodeDev(dev)
			if maj != pair[0] || min != pair[1] {
				t.Errorf("decodeDev(encodeDev(%d, %d)) = (%d, %d), want (%d, %d)", pair[0], pair[1], maj, min, pair[0], pair[1])
			}
			var blk [inodeBlockBytes]byte
			encodeRdev(&blk, dev)
			gotDev := DecodeRdev(blk)
			if gotDev != dev {
				t.Errorf("DecodeRdev(encodeRdev(%d, %d)) = %d, want %d", pair[0], pair[1], gotDev, dev)
			}
		}
	})

	t.Run("has_super", func(t *testing.T) {
		cases := []struct {
			group uint32
			want  bool
		}{
			{0, true},
			{1, true},
			{2, false},
			{3, true},
			{4, false},
			{5, true},
			{6, false},
			{7, true},
			{8, false},
			{9, true},
			{10, false},
			{15, false},
			{21, false},
			{25, true},
			{27, true},
			{35, false},
			{49, true},
			{81, true},
		}
		for _, tc := range cases {
			if got := hasSuper(tc.group); got != tc.want {
				t.Errorf("hasSuper(%d) = %v, want %v", tc.group, got, tc.want)
			}
		}
	})
}

func TestXattrNamespaceAndHashes(t *testing.T) {
	t.Run("split_join_round_trip", func(t *testing.T) {
		cases := []struct {
			full       string
			wantIdx    uint8
			wantSuffix string
			wantOK     bool
		}{
			{"user.tag", xattrIdxUser, "tag", true},
			{"trusted.overlay", xattrIdxTrusted, "overlay", true},
			{"security.selinux", xattrIdxSecurity, "selinux", true},
			{"system.custom", xattrIdxSystem, "custom", true},
			{"system.posix_acl_access", xattrIdxPOSIXACLAccess, "", true},
			{"system.posix_acl_default", xattrIdxPOSIXACLDefault, "", true},
			{"system.richacl", xattrIdxRichACL, "", true},
			{"unknown.key", 0, "", false},
		}
		for _, tc := range cases {
			idx, suffix, ok := splitXattrName(tc.full)
			if idx != tc.wantIdx || suffix != tc.wantSuffix || ok != tc.wantOK {
				t.Errorf("splitXattrName(%q) = (%d, %q, %v), want (%d, %q, %v)", tc.full, idx, suffix, ok, tc.wantIdx, tc.wantSuffix, tc.wantOK)
				continue
			}
			if !ok {
				continue
			}
			joined, joinOK := joinXattrName(idx, suffix)
			if !joinOK || joined != tc.full {
				t.Errorf("joinXattrName(%d, %q) = (%q, %v), want (%q, true)", idx, suffix, joined, joinOK, tc.full)
			}
		}
	})

	t.Run("hashes", func(t *testing.T) {
		h1 := xattrEntryHash("tag", []byte("value"))
		if h1 == 0 {
			t.Errorf("xattrEntryHash(\"tag\", \"value\") = 0, want non-zero")
		}
		if got := xattrBlockHash([]uint32{h1, 0}); got != 0 {
			t.Errorf("xattrBlockHash with zero entry = %d, want 0", got)
		}
		if got := xattrBlockHash([]uint32{h1}); got == 0 {
			t.Errorf("xattrBlockHash([%d]) = 0, want non-zero", h1)
		}
	})
}
