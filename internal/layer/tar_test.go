package layer

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
)

func buildRawTar(t *testing.T, fn func(tw *tar.Writer)) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	fn(tw)
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	return buf.Bytes()
}

func compressGzip(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(raw); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func compressZstd(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatalf("zstd new writer: %v", err)
	}
	if _, err := enc.Write(raw); err != nil {
		t.Fatalf("zstd write: %v", err)
	}
	if err := enc.Close(); err != nil {
		t.Fatalf("zstd close: %v", err)
	}
	return buf.Bytes()
}

func TestWriteDeterministicTarReproducibilityAndDecompression(t *testing.T) {
	ctx := t.Context()
	fixedTime := time.Date(2026, 12, 29, 7, 30, 0, 0, time.UTC)

	e1 := TarEntry{
		Path:    "/opt/bowl/tools/uv/bin/uv",
		Kind:    TarEntryRegular,
		Mode:    0o755,
		Size:    5,
		ModTime: fixedTime,
		Xattrs:  map[string][]byte{"user.test": []byte("val")},
		Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader([]byte("hello"))), nil },
	}
	e2 := TarEntry{
		Path:    "/opt/bowl/tools/uv/bin",
		Kind:    TarEntryDir,
		Mode:    0o755,
		ModTime: fixedTime,
	}

	var bufA, bufB bytes.Buffer
	diffA, err := WriteDeterministicTar(ctx, &bufA, "zstd", []TarEntry{e1, e2})
	if err != nil {
		t.Fatalf("WriteDeterministicTar(A) error = %v", err)
	}
	diffB, err := WriteDeterministicTar(ctx, &bufB, "zstd", []TarEntry{e2, e1})
	if err != nil {
		t.Fatalf("WriteDeterministicTar(B) error = %v", err)
	}
	if !bytes.Equal(bufA.Bytes(), bufB.Bytes()) {
		t.Fatalf("zstd output not deterministic across entry ordering")
	}
	if diffA != diffB {
		t.Fatalf("diffID mismatch: %s != %s", diffA, diffB)
	}

	var seen []TarEntry
	diffGot, _, err := StreamTar(ctx, bytes.NewReader(bufA.Bytes()), MediaTypeLayerTarZstd, func(entry TarEntry, body io.Reader) error {
		seen = append(seen, entry)
		if body != nil {
			_, _ = io.Copy(io.Discard, body)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamTar(zstd) error = %v", err)
	}
	if diffGot != diffA || len(seen) != 2 {
		t.Fatalf("unexpected StreamTar result: diff=%s entries=%d (want diff=%s, 2)", diffGot, len(seen), diffA)
	}
	if string(seen[1].Xattrs["user.test"]) != "val" {
		t.Fatalf("xattr not preserved: %+v", seen[1].Xattrs)
	}

	var gzBuf bytes.Buffer
	diffGz, err := WriteDeterministicTar(ctx, &gzBuf, "gzip", []TarEntry{e1, e2})
	if err != nil {
		t.Fatalf("WriteDeterministicTar(gzip) error = %v", err)
	}
	if diffGz != diffA {
		t.Fatalf("gzip diffID %s != zstd diffID %s", diffGz, diffA)
	}
	gzDiff, _, err := StreamTar(ctx, bytes.NewReader(gzBuf.Bytes()), MediaTypeLayerTarGzip, func(entry TarEntry, body io.Reader) error {
		if body != nil {
			_, _ = io.Copy(io.Discard, body)
		}
		return nil
	})
	if err != nil || gzDiff != diffA {
		t.Fatalf("StreamTar(gzip) diff=%s err=%v", gzDiff, err)
	}
}

func TestStreamTarStructuralSecurityAndWhiteouts(t *testing.T) {
	ctx := t.Context()
	noopVisit := func(TarEntry, io.Reader) error { return nil }

	t.Run("path_traversal", func(t *testing.T) {
		raw := buildRawTar(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{Name: "opt/bowl/tools/uv/../../../etc/passwd", Typeflag: tar.TypeReg, Mode: 0o644, Size: 0})
		})
		if _, _, err := StreamTar(ctx, bytes.NewReader(raw), MediaTypeLayerTar, noopVisit); !errors.Is(err, ErrPolicyViolation) {
			t.Fatalf("traversal err = %v, want ErrPolicyViolation", err)
		}
	})

	t.Run("invalid_whiteout_markers", func(t *testing.T) {
		for _, name := range []string{
			"etc/.wh.",
			"etc/.wh..",
			"etc/.wh...",
			"etc/.wh..wh.aufs",
			"etc/.wh..wh.plnk",
		} {
			t.Run(name, func(t *testing.T) {
				raw := buildRawTar(t, func(tw *tar.Writer) {
					_ = tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: 0})
				})
				if _, _, err := StreamTar(ctx, bytes.NewReader(raw), MediaTypeLayerTar, noopVisit); !errors.Is(err, ErrPolicyViolation) {
					t.Fatalf("whiteout %q err = %v, want ErrPolicyViolation", name, err)
				}
			})
		}
	})

	t.Run("valid_whiteouts_parsed", func(t *testing.T) {
		raw := buildRawTar(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{Name: "var/cache/.wh..wh..opq", Typeflag: tar.TypeReg, Mode: 0o644, Size: 0})
			_ = tw.WriteHeader(&tar.Header{Name: "etc/.wh.old.conf", Typeflag: tar.TypeReg, Mode: 0o644, Size: 0})
		})
		var got []TarEntry
		if _, _, err := StreamTar(ctx, bytes.NewReader(raw), MediaTypeLayerTar, func(entry TarEntry, _ io.Reader) error {
			got = append(got, entry)
			return nil
		}); err != nil {
			t.Fatalf("StreamTar(whiteouts) error = %v", err)
		}
		if len(got) != 2 ||
			got[0].Kind != TarEntryOpaqueDir || got[0].Path != "/var/cache" ||
			got[1].Kind != TarEntryWhiteout || got[1].Path != "/etc/old.conf" {
			t.Fatalf("unexpected whiteout entries: %+v", got)
		}
	})
}

func TestStreamTarDecompressionBombLimits(t *testing.T) {
	ctx := t.Context()
	drainVisit := func(_ TarEntry, body io.Reader) error {
		if body != nil {
			_, err := io.Copy(io.Discard, body)
			return err
		}
		return nil
	}

	t.Run("uncompressed_total_limit_gzip_and_zstd", func(t *testing.T) {
		payload := bytes.Repeat([]byte("A"), 4096)
		raw := buildRawTar(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{Name: "big.bin", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(payload))})
			_, _ = tw.Write(payload)
		})
		limits := defaultTarLimits
		limits.maxUncompressedBytes = 2048

		if _, _, err := streamTar(ctx, bytes.NewReader(compressGzip(t, raw)), MediaTypeLayerTarGzip, limits, drainVisit); !errors.Is(err, ErrPolicyViolation) {
			t.Fatalf("gzip uncompressed bomb err = %v, want ErrPolicyViolation", err)
		}
		if _, _, err := streamTar(ctx, bytes.NewReader(compressZstd(t, raw)), MediaTypeLayerTarZstd, limits, drainVisit); !errors.Is(err, ErrPolicyViolation) {
			t.Fatalf("zstd uncompressed bomb err = %v, want ErrPolicyViolation", err)
		}
	})

	t.Run("trailing_padding_bomb", func(t *testing.T) {
		raw := buildRawTar(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{Name: "ok.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: 2})
			_, _ = tw.Write([]byte("ok"))
		})
		padded := append(raw, make([]byte, 8192)...)
		limits := defaultTarLimits
		limits.maxUncompressedBytes = int64(len(raw) + 512)

		if _, _, err := streamTar(ctx, bytes.NewReader(compressGzip(t, padded)), MediaTypeLayerTarGzip, limits, drainVisit); !errors.Is(err, ErrPolicyViolation) {
			t.Fatalf("trailing padding bomb err = %v, want ErrPolicyViolation", err)
		}
	})

	t.Run("single_file_size_limit", func(t *testing.T) {
		payload := bytes.Repeat([]byte("x"), 256)
		raw := buildRawTar(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{Name: "f.bin", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(payload))})
			_, _ = tw.Write(payload)
		})
		limits := defaultTarLimits
		limits.maxFileSize = 128
		if _, _, err := streamTar(ctx, bytes.NewReader(raw), MediaTypeLayerTar, limits, drainVisit); !errors.Is(err, ErrPolicyViolation) {
			t.Fatalf("single file limit err = %v, want ErrPolicyViolation", err)
		}
	})

	t.Run("entry_count_limit", func(t *testing.T) {
		raw := buildRawTar(t, func(tw *tar.Writer) {
			for i := range 5 {
				_ = tw.WriteHeader(&tar.Header{Name: fmt.Sprintf("f%d", i), Typeflag: tar.TypeReg, Mode: 0o644, Size: 0})
			}
		})
		limits := defaultTarLimits
		limits.maxEntries = 3
		if _, _, err := streamTar(ctx, bytes.NewReader(raw), MediaTypeLayerTar, limits, drainVisit); !errors.Is(err, ErrPolicyViolation) {
			t.Fatalf("entry count limit err = %v, want ErrPolicyViolation", err)
		}
	})

	t.Run("path_and_symlink_length_limits", func(t *testing.T) {
		longPathTar := buildRawTar(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{Name: strings.Repeat("a", 80), Typeflag: tar.TypeReg, Mode: 0o644, Size: 0})
		})
		limits := defaultTarLimits
		limits.maxPathLen = 64
		if _, _, err := streamTar(ctx, bytes.NewReader(longPathTar), MediaTypeLayerTar, limits, drainVisit); !errors.Is(err, ErrPolicyViolation) {
			t.Fatalf("long path err = %v, want ErrPolicyViolation", err)
		}

		longLinkTar := buildRawTar(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{Name: "s", Typeflag: tar.TypeSymlink, Linkname: strings.Repeat("b", 80), Mode: 0o777})
		})
		limits = defaultTarLimits
		limits.maxLinkLen = 64
		if _, _, err := streamTar(ctx, bytes.NewReader(longLinkTar), MediaTypeLayerTar, limits, drainVisit); !errors.Is(err, ErrPolicyViolation) {
			t.Fatalf("long symlink err = %v, want ErrPolicyViolation", err)
		}
	})

	t.Run("xattr_limits", func(t *testing.T) {
		manyXattrsTar := buildRawTar(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Format:   tar.FormatPAX,
				Name:     "x",
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				PAXRecords: map[string]string{
					"SCHILY.xattr.user.a": "1",
					"SCHILY.xattr.user.b": "2",
					"SCHILY.xattr.user.c": "3",
				},
			})
		})
		limits := defaultTarLimits
		limits.maxXattrsPerEntry = 2
		if _, _, err := streamTar(ctx, bytes.NewReader(manyXattrsTar), MediaTypeLayerTar, limits, drainVisit); !errors.Is(err, ErrPolicyViolation) {
			t.Fatalf("xattr count limit err = %v, want ErrPolicyViolation", err)
		}

		bigXattrTar := buildRawTar(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Format:   tar.FormatPAX,
				Name:     "x",
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				PAXRecords: map[string]string{
					"SCHILY.xattr.user.big": strings.Repeat("z", 128),
				},
			})
		})
		limits = defaultTarLimits
		limits.maxXattrBytes = 64
		if _, _, err := streamTar(ctx, bytes.NewReader(bigXattrTar), MediaTypeLayerTar, limits, drainVisit); !errors.Is(err, ErrPolicyViolation) {
			t.Fatalf("xattr bytes limit err = %v, want ErrPolicyViolation", err)
		}
	})
}

func TestEnforceEntryPolicy(t *testing.T) {
	t.Run("rootfs_allows_setuid_capability_device_and_whiteouts", func(t *testing.T) {
		entries := []TarEntry{
			{Path: "/usr/bin/sudo", Kind: TarEntryRegular, Mode: 0o4755},
			{Path: "/bin/ping", Kind: TarEntryRegular, Mode: 0o755, Xattrs: map[string][]byte{"security.capability": []byte("cap")}},
			{Path: "/dev/null", Kind: TarEntryChar, Mode: 0o666, DevMajor: 1, DevMinor: 3},
			{Path: "/etc/old", Kind: TarEntryWhiteout},
			{Path: "/var/cache", Kind: TarEntryOpaqueDir},
		}
		for _, e := range entries {
			remapped, _, skip, err := EnforceEntryPolicy(KindRootfs, "/", "/", false, e)
			if err != nil || skip || remapped != e.Path {
				t.Fatalf("rootfs entry %+v -> (%q, %v, %v), want (%q, false, nil)", e, remapped, skip, err, e.Path)
			}
		}
	})

	t.Run("tool_and_data_policy_violations", func(t *testing.T) {
		cases := []struct {
			name           string
			kind           Kind
			src            string
			dst            string
			allowWhiteouts bool
			entry          TarEntry
		}{
			{
				name:  "outside_prefix",
				kind:  KindTool,
				src:   "/opt/bowl/tools/uv",
				dst:   "/opt/bowl/tools/uv",
				entry: TarEntry{Path: "/usr/bin/hijack", Kind: TarEntryRegular, Mode: 0o755},
			},
			{
				name:  "non_dir_strict_ancestor",
				kind:  KindTool,
				src:   "/opt/bowl/tools/uv",
				dst:   "/opt/bowl/tools/uv",
				entry: TarEntry{Path: "/opt/bowl", Kind: TarEntryRegular, Mode: 0o644},
			},
			{
				name:  "oob_hardlink",
				kind:  KindTool,
				src:   "/opt/bowl/tools/uv",
				dst:   "/opt/bowl/tools/uv",
				entry: TarEntry{Path: "/opt/bowl/tools/uv/link", Kind: TarEntryHardlink, LinkTarget: "/etc/passwd"},
			},
			{
				name:  "tool_setuid",
				kind:  KindTool,
				src:   "/opt/bowl/tools/uv",
				dst:   "/opt/bowl/tools/uv",
				entry: TarEntry{Path: "/opt/bowl/tools/uv/bin/su", Kind: TarEntryRegular, Mode: 0o4755},
			},
			{
				name:  "data_setgid",
				kind:  KindData,
				src:   "/data",
				dst:   "/data",
				entry: TarEntry{Path: "/data/helper", Kind: TarEntryRegular, Mode: 0o2755},
			},
			{
				name:  "tool_file_capability",
				kind:  KindTool,
				src:   "/opt/bowl/tools/uv",
				dst:   "/opt/bowl/tools/uv",
				entry: TarEntry{Path: "/opt/bowl/tools/uv/bin/cap", Kind: TarEntryRegular, Mode: 0o755, Xattrs: map[string][]byte{"security.capability": []byte("cap")}},
			},
			{
				name:  "data_file_capability",
				kind:  KindData,
				src:   "/data",
				dst:   "/data",
				entry: TarEntry{Path: "/data/cap", Kind: TarEntryRegular, Mode: 0o755, Xattrs: map[string][]byte{"security.capability": []byte("cap")}},
			},
			{
				name:  "tool_char_device",
				kind:  KindTool,
				src:   "/opt/bowl/tools/uv",
				dst:   "/opt/bowl/tools/uv",
				entry: TarEntry{Path: "/opt/bowl/tools/uv/null", Kind: TarEntryChar, Mode: 0o666, DevMajor: 1, DevMinor: 3},
			},
			{
				name:  "data_block_device",
				kind:  KindData,
				src:   "/data",
				dst:   "/data",
				entry: TarEntry{Path: "/data/sda", Kind: TarEntryBlock, Mode: 0o660, DevMajor: 8, DevMinor: 0},
			},
			{
				name:           "tool_whiteout_even_if_flag_true",
				kind:           KindTool,
				src:            "/opt/bowl/tools/uv",
				dst:            "/opt/bowl/tools/uv",
				allowWhiteouts: true,
				entry:          TarEntry{Path: "/opt/bowl/tools/uv/old", Kind: TarEntryWhiteout},
			},
			{
				name:           "strict_data_whiteout",
				kind:           KindData,
				src:            "/workspace/skills",
				dst:            "/mnt/skills",
				allowWhiteouts: false,
				entry:          TarEntry{Path: "/workspace/skills/stale.md", Kind: TarEntryWhiteout},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, _, _, err := EnforceEntryPolicy(tc.kind, tc.src, tc.dst, tc.allowWhiteouts, tc.entry); !errors.Is(err, ErrPolicyViolation) {
					t.Fatalf("EnforceEntryPolicy(%s) err = %v, want ErrPolicyViolation", tc.name, err)
				}
			})
		}
	})

	t.Run("data_patch_remapping_and_ancestor_skip", func(t *testing.T) {
		_, _, skip, err := EnforceEntryPolicy(KindData, "/workspace/skills", "/mnt/skills", true, TarEntry{
			Path: "/workspace", Kind: TarEntryDir, Mode: 0o755,
		})
		if err != nil || !skip {
			t.Fatalf("ancestor dir -> (skip=%v, err=%v), want (true, nil)", skip, err)
		}

		p, _, skip, err := EnforceEntryPolicy(KindData, "/workspace/skills", "/mnt/skills", true, TarEntry{
			Path: "/workspace/skills", Kind: TarEntryOpaqueDir,
		})
		if err != nil || skip || p != "/mnt/skills" {
			t.Fatalf("opaque dir -> (%q, %v, %v), want (/mnt/skills, false, nil)", p, skip, err)
		}

		p, _, skip, err = EnforceEntryPolicy(KindData, "/workspace/skills", "/mnt/skills", true, TarEntry{
			Path: "/workspace/skills/stale.md", Kind: TarEntryWhiteout,
		})
		if err != nil || skip || p != "/mnt/skills/stale.md" {
			t.Fatalf("whiteout -> (%q, %v, %v), want (/mnt/skills/stale.md, false, nil)", p, skip, err)
		}

		p, link, skip, err := EnforceEntryPolicy(KindData, "/workspace/skills", "/mnt/skills", true, TarEntry{
			Path: "/workspace/skills/a-link", Kind: TarEntryHardlink, LinkTarget: "/workspace/skills/a",
		})
		if err != nil || skip || p != "/mnt/skills/a-link" || link != "/mnt/skills/a" {
			t.Fatalf("hardlink -> (%q, %q, %v, %v)", p, link, skip, err)
		}
	})
}

func TestDetectDynamicLinkerABI(t *testing.T) {
	ctx := t.Context()
	noop := func(TarEntry, io.Reader) error { return nil }

	muslTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "lib/ld-musl-x86_64.so.1", Typeflag: tar.TypeReg, Mode: 0o755, Size: 0})
	})
	_, abiMusl, err := StreamTar(ctx, bytes.NewReader(muslTar), MediaTypeLayerTar, noop)
	if err != nil || abiMusl != ABIMusl {
		t.Fatalf("musl detection = (%q, %v), want musl", abiMusl, err)
	}

	glibcTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "lib/x86_64-linux-gnu/ld-linux-x86-64.so.2", Typeflag: tar.TypeReg, Mode: 0o755, Size: 0})
	})
	_, abiGlibc, err := StreamTar(ctx, bytes.NewReader(glibcTar), MediaTypeLayerTar, noop)
	if err != nil || abiGlibc != ABIGlibc {
		t.Fatalf("glibc detection = (%q, %v), want glibc", abiGlibc, err)
	}

	emptyTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "app/server", Typeflag: tar.TypeReg, Mode: 0o755, Size: 0})
	})
	diffUnknown, abiUnknown, err := StreamTar(ctx, bytes.NewReader(emptyTar), MediaTypeLayerTar, noop)
	if err != nil || abiUnknown != ABIUnknown || diffUnknown != digest.FromBytes(emptyTar) {
		t.Fatalf("unknown detection = (%s, %q, %v)", diffUnknown, abiUnknown, err)
	}
}
