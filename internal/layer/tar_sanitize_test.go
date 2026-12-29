package layer

import (
	"archive/tar"
	"bytes"
	"errors"
	"io"
	"testing"
	"time"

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

func TestWriteDeterministicTarReproducibilityAndDecompression(t *testing.T) {
	ctx := t.Context()
	fixedTime := time.Date(2026, 12, 29, 7, 30, 0, 0, time.UTC)

	e1 := PackEntry{
		Path:    "/opt/bowl/tools/uv/bin/uv",
		Kind:    TarEntryRegular,
		Mode:    0o755,
		Size:    5,
		ModTime: fixedTime,
		Xattrs:  map[string][]byte{"user.test": []byte("val")},
		Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader([]byte("hello"))), nil },
	}
	e2 := PackEntry{
		Path:    "/opt/bowl/tools/uv/bin",
		Kind:    TarEntryDir,
		Mode:    0o755,
		ModTime: fixedTime,
	}

	var bufA, bufB bytes.Buffer
	diffA, err := WriteDeterministicTar(ctx, &bufA, "zstd", []PackEntry{e1, e2})
	if err != nil {
		t.Fatalf("WriteDeterministicTar(A) error = %v", err)
	}
	diffB, err := WriteDeterministicTar(ctx, &bufB, "zstd", []PackEntry{e2, e1})
	if err != nil {
		t.Fatalf("WriteDeterministicTar(B) error = %v", err)
	}
	if !bytes.Equal(bufA.Bytes(), bufB.Bytes()) {
		t.Fatalf("zstd output not deterministic across entry ordering")
	}
	if diffA != diffB {
		t.Fatalf("diffID mismatch: %s != %s", diffA, diffB)
	}

	var seen []SanitizedEntry
	opts := SanitizeOptionsForLayer(KindTool, "/opt/bowl/tools/uv", "/opt/bowl/tools/uv", StrategyStrict)
	summary, err := StreamTar(ctx, bytes.NewReader(bufA.Bytes()), MediaTypeLayerTarZstd, opts, func(entry SanitizedEntry, body io.Reader) error {
		seen = append(seen, entry)
		if body != nil {
			_, _ = io.Copy(io.Discard, body)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamTar(zstd) error = %v", err)
	}
	if summary.DiffID != diffA || summary.Entries != 2 {
		t.Fatalf("unexpected summary: %+v (want diffID=%s)", summary, diffA)
	}
	if string(seen[1].Xattrs["user.test"]) != "val" {
		t.Fatalf("xattr not preserved: %+v", seen[1].Xattrs)
	}

	var gzBuf bytes.Buffer
	diffGz, err := WriteDeterministicTar(ctx, &gzBuf, "gzip", []PackEntry{e1, e2})
	if err != nil {
		t.Fatalf("WriteDeterministicTar(gzip) error = %v", err)
	}
	if diffGz != diffA {
		t.Fatalf("gzip diffID %s != zstd diffID %s", diffGz, diffA)
	}
	gzSummary, err := StreamTar(ctx, bytes.NewReader(gzBuf.Bytes()), MediaTypeLayerTarGzip, opts, func(entry SanitizedEntry, body io.Reader) error {
		if body != nil {
			_, _ = io.Copy(io.Discard, body)
		}
		return nil
	})
	if err != nil || gzSummary.DiffID != diffA {
		t.Fatalf("StreamTar(gzip) summary=%+v err=%v", gzSummary, err)
	}
}

func TestStreamTarSecurityAndSanitization(t *testing.T) {
	ctx := t.Context()
	toolOpts := SanitizeOptionsForLayer(KindTool, "/opt/bowl/tools/uv", "/opt/bowl/tools/uv", StrategyStrict)
	rootfsOpts := SanitizeOptionsForLayer(KindRootfs, "/", "/", "")
	noopVisit := func(SanitizedEntry, io.Reader) error { return nil }

	traversalTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "opt/bowl/tools/uv/../../../etc/passwd", Typeflag: tar.TypeReg, Mode: 0o644, Size: 0})
	})
	if _, err := StreamTar(ctx, bytes.NewReader(traversalTar), MediaTypeLayerTar, toolOpts, noopVisit); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("traversal err = %v, want ErrPolicyViolation", err)
	}

	outsidePrefixTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "usr/bin/hijack", Typeflag: tar.TypeReg, Mode: 0o755, Size: 0})
	})
	if _, err := StreamTar(ctx, bytes.NewReader(outsidePrefixTar), MediaTypeLayerTar, toolOpts, noopVisit); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("outside prefix err = %v, want ErrPolicyViolation", err)
	}

	oobHardlinkTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "opt/bowl/tools/uv/link", Typeflag: tar.TypeLink, Linkname: "etc/passwd", Mode: 0o644})
	})
	if _, err := StreamTar(ctx, bytes.NewReader(oobHardlinkTar), MediaTypeLayerTar, toolOpts, noopVisit); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("oob hardlink err = %v, want ErrPolicyViolation", err)
	}

	setuidTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "opt/bowl/tools/uv/bin/su", Typeflag: tar.TypeReg, Mode: 0o4755, Size: 0})
	})
	if _, err := StreamTar(ctx, bytes.NewReader(setuidTar), MediaTypeLayerTar, toolOpts, noopVisit); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("setuid on tool err = %v, want ErrPolicyViolation", err)
	}
	if _, err := StreamTar(ctx, bytes.NewReader(setuidTar), MediaTypeLayerTar, rootfsOpts, noopVisit); err != nil {
		t.Fatalf("setuid on rootfs err = %v, want nil", err)
	}

	charDevTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "opt/bowl/tools/uv/null", Typeflag: tar.TypeChar, Mode: 0o666, Devmajor: 1, Devminor: 3})
	})
	if _, err := StreamTar(ctx, bytes.NewReader(charDevTar), MediaTypeLayerTar, toolOpts, noopVisit); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("char device on tool err = %v, want ErrPolicyViolation", err)
	}
	if _, err := StreamTar(ctx, bytes.NewReader(charDevTar), MediaTypeLayerTar, rootfsOpts, noopVisit); err != nil {
		t.Fatalf("char device on rootfs err = %v, want nil", err)
	}

	whiteoutTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "opt/bowl/tools/uv/.wh.old", Typeflag: tar.TypeReg, Mode: 0o644, Size: 0})
	})
	if _, err := StreamTar(ctx, bytes.NewReader(whiteoutTar), MediaTypeLayerTar, toolOpts, noopVisit); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("whiteout on tool err = %v, want ErrPolicyViolation", err)
	}

	dataStrictOpts := SanitizeOptionsForLayer(KindData, "/workspace/skills", "/mnt/skills", StrategyStrict)
	dataPatchOpts := SanitizeOptionsForLayer(KindData, "/workspace/skills", "/mnt/skills", StrategyPatch)
	dataWhTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "workspace/", Typeflag: tar.TypeDir, Mode: 0o755})
		_ = tw.WriteHeader(&tar.Header{Name: "workspace/skills/.wh..wh..opq", Typeflag: tar.TypeReg, Mode: 0o644, Size: 0})
		_ = tw.WriteHeader(&tar.Header{Name: "workspace/skills/.wh.stale.md", Typeflag: tar.TypeReg, Mode: 0o644, Size: 0})
		_ = tw.WriteHeader(&tar.Header{Name: "workspace/skills/new.md", Typeflag: tar.TypeReg, Mode: 0o644, Size: 2})
		_, _ = tw.Write([]byte("hi"))
	})
	if _, err := StreamTar(ctx, bytes.NewReader(dataWhTar), MediaTypeLayerTar, dataStrictOpts, noopVisit); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("whiteout on strict data err = %v, want ErrPolicyViolation", err)
	}
	var remapped []SanitizedEntry
	if _, err := StreamTar(ctx, bytes.NewReader(dataWhTar), MediaTypeLayerTar, dataPatchOpts, func(e SanitizedEntry, body io.Reader) error {
		remapped = append(remapped, e)
		if body != nil {
			_, _ = io.Copy(io.Discard, body)
		}
		return nil
	}); err != nil {
		t.Fatalf("whiteout on patch data err = %v", err)
	}
	if len(remapped) != 3 || remapped[0].Kind != TarEntryOpaqueDir || remapped[0].OpaqueDir != "/mnt/skills" || remapped[1].Kind != TarEntryWhiteout || remapped[1].WhiteoutTarget != "/mnt/skills/stale.md" || remapped[2].Path != "/mnt/skills/new.md" {
		t.Fatalf("unexpected remapped patch entries: %+v", remapped)
	}
}

func TestDetectDynamicLinkerABI(t *testing.T) {
	ctx := t.Context()
	rootfsOpts := SanitizeOptionsForLayer(KindRootfs, "/", "/", "")
	noop := func(SanitizedEntry, io.Reader) error { return nil }

	muslTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "lib/ld-musl-x86_64.so.1", Typeflag: tar.TypeReg, Mode: 0o755, Size: 0})
	})
	sMusl, err := StreamTar(ctx, bytes.NewReader(muslTar), MediaTypeLayerTar, rootfsOpts, noop)
	if err != nil || sMusl.DetectedABI != ABIMusl {
		t.Fatalf("musl detection = (%q, %v), want musl", sMusl.DetectedABI, err)
	}

	glibcTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "lib/x86_64-linux-gnu/ld-linux-x86-64.so.2", Typeflag: tar.TypeReg, Mode: 0o755, Size: 0})
	})
	sGlibc, err := StreamTar(ctx, bytes.NewReader(glibcTar), MediaTypeLayerTar, rootfsOpts, noop)
	if err != nil || sGlibc.DetectedABI != ABIGlibc {
		t.Fatalf("glibc detection = (%q, %v), want glibc", sGlibc.DetectedABI, err)
	}

	emptyTar := buildRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "app/server", Typeflag: tar.TypeReg, Mode: 0o755, Size: 0})
	})
	sUnknown, err := StreamTar(ctx, bytes.NewReader(emptyTar), MediaTypeLayerTar, rootfsOpts, noop)
	if err != nil || sUnknown.DetectedABI != ABIUnknown || sUnknown.DiffID != digest.FromBytes(emptyTar) {
		t.Fatalf("unknown detection = (%+v, %v)", sUnknown, err)
	}
}
