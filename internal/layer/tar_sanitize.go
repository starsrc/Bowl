package layer

import (
	"archive/tar"
	"cmp"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
)

const (
	whiteoutPrefix   = ".wh."
	whiteoutOpaque   = ".wh..wh..opq"
	whiteoutMetaPref = ".wh..wh."
	xattrPAXPrefix   = "SCHILY.xattr."
)

type SanitizedEntryKind uint8

const (
	TarEntryRegular SanitizedEntryKind = iota + 1
	TarEntryDir
	TarEntrySymlink
	TarEntryHardlink
	TarEntryFIFO
	TarEntryChar
	TarEntryBlock
	TarEntryWhiteout
	TarEntryOpaqueDir
)

type SanitizeOptions struct {
	Kind              Kind
	SourcePrefix      string
	TargetPrefix      string
	AllowWhiteouts    bool
	RejectSetID       bool
	RejectDeviceNodes bool
}

type SanitizedEntry struct {
	Path           string
	Kind           SanitizedEntryKind
	Mode           uint32
	UID            uint32
	GID            uint32
	Size           int64
	ModTime        time.Time
	DevMajor       int64
	DevMinor       int64
	LinkTarget     string
	Xattrs         map[string][]byte
	WhiteoutTarget string
	OpaqueDir      string
}

type UnpackSummary struct {
	Entries     int
	DetectedABI ABI
	DiffID      digest.Digest
}

type PackEntry struct {
	Path       string
	Kind       SanitizedEntryKind
	Mode       uint32
	UID        uint32
	GID        uint32
	Size       int64
	ModTime    time.Time
	DevMajor   int64
	DevMinor   int64
	LinkTarget string
	Xattrs     map[string][]byte
	Open       func() (io.ReadCloser, error)
}

func SanitizeOptionsForLayer(kind Kind, sourcePrefix, targetPrefix string, strategy ConflictStrategy) SanitizeOptions {
	if sourcePrefix == "" {
		sourcePrefix = "/"
	}
	if targetPrefix == "" {
		targetPrefix = sourcePrefix
	}
	switch kind {
	case KindRootfs:
		return SanitizeOptions{
			Kind:              KindRootfs,
			SourcePrefix:      "/",
			TargetPrefix:      "/",
			AllowWhiteouts:    true,
			RejectSetID:       false,
			RejectDeviceNodes: false,
		}
	case KindTool:
		return SanitizeOptions{
			Kind:              KindTool,
			SourcePrefix:      sourcePrefix,
			TargetPrefix:      targetPrefix,
			AllowWhiteouts:    false,
			RejectSetID:       true,
			RejectDeviceNodes: true,
		}
	default:
		return SanitizeOptions{
			Kind:              KindData,
			SourcePrefix:      sourcePrefix,
			TargetPrefix:      targetPrefix,
			AllowWhiteouts:    strategy == StrategyPatch,
			RejectSetID:       true,
			RejectDeviceNodes: true,
		}
	}
}

func StreamTar(
	ctx context.Context,
	r io.Reader,
	mediaType string,
	opts SanitizeOptions,
	visit func(entry SanitizedEntry, body io.Reader) error,
) (UnpackSummary, error) {
	if ctx == nil {
		return UnpackSummary{}, ErrNilContext
	}
	if r == nil {
		return UnpackSummary{}, fmt.Errorf("%w: tar reader must not be nil", ErrInvalidInput)
	}
	if visit == nil {
		return UnpackSummary{}, fmt.Errorf("%w: visit callback must not be nil", ErrInvalidInput)
	}
	if !isCanonicalAbsPOSIXPath(opts.SourcePrefix) {
		return UnpackSummary{}, fmt.Errorf("%w: invalid source prefix %q", ErrInvalidInput, opts.SourcePrefix)
	}
	if !isCanonicalAbsPOSIXPath(opts.TargetPrefix) {
		return UnpackSummary{}, fmt.Errorf("%w: invalid target prefix %q", ErrInvalidInput, opts.TargetPrefix)
	}

	tarStream, closeStream, err := openTarDecompressor(r, mediaType)
	if err != nil {
		return UnpackSummary{}, err
	}
	defer closeStream()

	digester := digest.SHA256.Digester()
	tr := tar.NewReader(io.TeeReader(tarStream, digester.Hash()))

	var summary UnpackSummary
	if opts.Kind == KindRootfs {
		summary.DetectedABI = ABIUnknown
	}

	for {
		if err := ctx.Err(); err != nil {
			return summary, err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return summary, fmt.Errorf("%w: read tar header: %w", ErrInvalidInput, err)
		}
		if hdr.Typeflag == tar.TypeXGlobalHeader || hdr.Typeflag == tar.TypeXHeader || hdr.Typeflag == tar.TypeGNULongName || hdr.Typeflag == tar.TypeGNULongLink {
			continue
		}

		cleaned, err := cleanTarPath(hdr.Name)
		if err != nil {
			return summary, err
		}

		base := path.Base(cleaned)
		dir := path.Dir(cleaned)

		if strings.HasPrefix(base, whiteoutPrefix) {
			if !opts.AllowWhiteouts {
				return summary, fmt.Errorf("%w: whiteout entry %q is forbidden for %s layer", ErrPolicyViolation, cleaned, opts.Kind)
			}
			if base == whiteoutOpaque {
				remappedDir, ok := remapPrefix(dir, opts.SourcePrefix, opts.TargetPrefix)
				if !ok {
					return summary, fmt.Errorf("%w: opaque whiteout %q escapes prefix %q", ErrPolicyViolation, cleaned, opts.SourcePrefix)
				}
				entry := SanitizedEntry{
					Path:      remappedDir,
					Kind:      TarEntryOpaqueDir,
					OpaqueDir: remappedDir,
				}
				if err := visit(entry, nil); err != nil {
					return summary, err
				}
				summary.Entries++
				continue
			}
			if strings.HasPrefix(base, whiteoutMetaPref) || base == whiteoutPrefix {
				return summary, fmt.Errorf("%w: invalid whiteout marker %q", ErrPolicyViolation, cleaned)
			}
			targetName := strings.TrimPrefix(base, whiteoutPrefix)
			rawTarget := path.Join(dir, targetName)
			remappedTarget, ok := remapPrefix(rawTarget, opts.SourcePrefix, opts.TargetPrefix)
			if !ok {
				return summary, fmt.Errorf("%w: whiteout target %q escapes prefix %q", ErrPolicyViolation, rawTarget, opts.SourcePrefix)
			}
			entry := SanitizedEntry{
				Path:           remappedTarget,
				Kind:           TarEntryWhiteout,
				WhiteoutTarget: remappedTarget,
			}
			if err := visit(entry, nil); err != nil {
				return summary, err
			}
			summary.Entries++
			continue
		}

		isAncestor := opts.SourcePrefix != "/" && isStrictAncestor(cleaned, opts.SourcePrefix)
		if isAncestor {
			if hdr.Typeflag != tar.TypeDir {
				return summary, fmt.Errorf("%w: non-directory entry %q outside prefix %q", ErrPolicyViolation, cleaned, opts.SourcePrefix)
			}
			continue
		}

		remapped, ok := remapPrefix(cleaned, opts.SourcePrefix, opts.TargetPrefix)
		if !ok {
			return summary, fmt.Errorf("%w: entry %q escapes prefix %q", ErrPolicyViolation, cleaned, opts.SourcePrefix)
		}

		mode := uint32(hdr.Mode) & 0o7777
		if opts.RejectSetID && (mode&(0o4000|0o2000)) != 0 {
			return summary, fmt.Errorf("%w: entry %q has forbidden setuid/setgid mode %04o", ErrPolicyViolation, cleaned, mode)
		}

		entry := SanitizedEntry{
			Path:     remapped,
			Mode:     mode,
			UID:      uint32(max(hdr.Uid, 0)),
			GID:      uint32(max(hdr.Gid, 0)),
			Size:     hdr.Size,
			ModTime:  hdr.ModTime.UTC(),
			DevMajor: hdr.Devmajor,
			DevMinor: hdr.Devminor,
			Xattrs:   extractPAXXattrs(hdr.PAXRecords),
		}

		switch hdr.Typeflag {
		case tar.TypeReg, tar.TypeRegA:
			if hdr.Size < 0 {
				return summary, fmt.Errorf("%w: negative size on %q", ErrInvalidInput, cleaned)
			}
			entry.Kind = TarEntryRegular
		case tar.TypeDir:
			entry.Kind = TarEntryDir
			entry.Size = 0
		case tar.TypeSymlink:
			if len(hdr.Linkname) == 0 || strings.IndexByte(hdr.Linkname, 0) >= 0 || !utf8.ValidString(hdr.Linkname) {
				return summary, fmt.Errorf("%w: invalid symlink target on %q", ErrInvalidInput, cleaned)
			}
			entry.Kind = TarEntrySymlink
			entry.LinkTarget = hdr.Linkname
			entry.Size = 0
		case tar.TypeLink:
			linkClean, err := cleanTarPath(hdr.Linkname)
			if err != nil {
				return summary, fmt.Errorf("hardlink target on %q: %w", cleaned, err)
			}
			linkRemapped, ok := remapPrefix(linkClean, opts.SourcePrefix, opts.TargetPrefix)
			if !ok {
				return summary, fmt.Errorf("%w: hardlink target %q on %q escapes prefix %q", ErrPolicyViolation, linkClean, cleaned, opts.SourcePrefix)
			}
			entry.Kind = TarEntryHardlink
			entry.LinkTarget = linkRemapped
			entry.Size = 0
		case tar.TypeFifo:
			entry.Kind = TarEntryFIFO
			entry.Size = 0
		case tar.TypeChar:
			if opts.RejectDeviceNodes {
				return summary, fmt.Errorf("%w: char device %q is forbidden for %s layer", ErrPolicyViolation, cleaned, opts.Kind)
			}
			entry.Kind = TarEntryChar
			entry.Size = 0
		case tar.TypeBlock:
			if opts.RejectDeviceNodes {
				return summary, fmt.Errorf("%w: block device %q is forbidden for %s layer", ErrPolicyViolation, cleaned, opts.Kind)
			}
			entry.Kind = TarEntryBlock
			entry.Size = 0
		default:
			return summary, fmt.Errorf("%w: unsupported tar entry type %q on %q", ErrInvalidInput, hdr.Typeflag, cleaned)
		}

		if opts.Kind == KindRootfs && (entry.Kind == TarEntryRegular || entry.Kind == TarEntrySymlink || entry.Kind == TarEntryHardlink) {
			if abi := DetectDynamicLinkerABI(cleaned); abi != "" {
				summary.DetectedABI = abi
			}
		}

		var body io.Reader
		if entry.Kind == TarEntryRegular {
			body = tr
		}
		if err := visit(entry, body); err != nil {
			return summary, err
		}
		summary.Entries++
	}

	_, _ = io.Copy(io.Discard, io.TeeReader(tarStream, digester.Hash()))
	summary.DiffID = digester.Digest()
	return summary, nil
}

func WriteDeterministicTar(
	ctx context.Context,
	w io.Writer,
	compression string,
	entries []PackEntry,
) (digest.Digest, error) {
	if ctx == nil {
		return "", ErrNilContext
	}
	if w == nil {
		return "", fmt.Errorf("%w: writer must not be nil", ErrInvalidInput)
	}
	if compression == "" {
		compression = "zstd"
	}

	compWriter, closeComp, err := openTarCompressor(w, compression)
	if err != nil {
		return "", err
	}

	digester := digest.SHA256.Digester()
	tw := tar.NewWriter(io.MultiWriter(compWriter, digester.Hash()))

	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b PackEntry) int {
		if c := cmp.Compare(packOrderGroup(a.Kind), packOrderGroup(b.Kind)); c != 0 {
			return c
		}
		if c := cmp.Compare(packSortKey(a), packSortKey(b)); c != 0 {
			return c
		}
		return cmp.Compare(a.Kind, b.Kind)
	})

	for _, e := range sorted {
		if err := ctx.Err(); err != nil {
			_ = tw.Close()
			_ = closeComp()
			return "", err
		}
		if err := writePackEntry(tw, e); err != nil {
			_ = tw.Close()
			_ = closeComp()
			return "", err
		}
	}

	if err := tw.Close(); err != nil {
		_ = closeComp()
		return "", err
	}
	if err := closeComp(); err != nil {
		return "", err
	}
	return digester.Digest(), nil
}

func writePackEntry(tw *tar.Writer, e PackEntry) error {
	if !isCanonicalAbsPOSIXPath(e.Path) {
		return fmt.Errorf("%w: invalid pack entry path %q", ErrInvalidInput, e.Path)
	}
	tarName := strings.TrimPrefix(e.Path, "/")
	if tarName == "" && e.Kind != TarEntryDir && e.Kind != TarEntryOpaqueDir {
		return fmt.Errorf("%w: non-directory entry cannot have root path", ErrInvalidInput)
	}

	modTime := e.ModTime.UTC()
	if modTime.IsZero() {
		modTime = time.Unix(0, 0).UTC()
	}

	hdr := &tar.Header{
		Format:  tar.FormatPAX,
		Mode:    int64(e.Mode & 0o7777),
		Uid:     int(e.UID),
		Gid:     int(e.GID),
		ModTime: modTime,
	}
	if len(e.Xattrs) > 0 {
		hdr.PAXRecords = make(map[string]string, len(e.Xattrs))
		keys := make([]string, 0, len(e.Xattrs))
		for k := range e.Xattrs {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			hdr.PAXRecords[xattrPAXPrefix+k] = string(e.Xattrs[k])
		}
	}

	switch e.Kind {
	case TarEntryWhiteout:
		dir := strings.TrimPrefix(path.Dir(e.Path), "/")
		base := whiteoutPrefix + path.Base(e.Path)
		if dir == "" || dir == "." {
			hdr.Name = base
		} else {
			hdr.Name = dir + "/" + base
		}
		hdr.Typeflag = tar.TypeReg
		hdr.Mode = 0o644
		hdr.Size = 0
		return tw.WriteHeader(hdr)
	case TarEntryOpaqueDir:
		if tarName == "" {
			hdr.Name = whiteoutOpaque
		} else {
			hdr.Name = tarName + "/" + whiteoutOpaque
		}
		hdr.Typeflag = tar.TypeReg
		hdr.Mode = 0o644
		hdr.Size = 0
		return tw.WriteHeader(hdr)
	case TarEntryDir:
		if tarName == "" {
			hdr.Name = "./"
		} else {
			hdr.Name = tarName + "/"
		}
		hdr.Typeflag = tar.TypeDir
		hdr.Size = 0
		return tw.WriteHeader(hdr)
	case TarEntryRegular:
		if e.Size < 0 {
			return fmt.Errorf("%w: negative size on %q", ErrInvalidInput, e.Path)
		}
		hdr.Name = tarName
		hdr.Typeflag = tar.TypeReg
		hdr.Size = e.Size
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if e.Size == 0 {
			return nil
		}
		if e.Open == nil {
			return fmt.Errorf("%w: missing content reader for %q", ErrInvalidInput, e.Path)
		}
		rc, err := e.Open()
		if err != nil {
			return err
		}
		n, copyErr := io.Copy(tw, io.LimitReader(rc, e.Size))
		closeErr := rc.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
		if n != e.Size {
			return fmt.Errorf("%w: short read on %q (%d != %d)", ErrIntegrityMismatch, e.Path, n, e.Size)
		}
		return nil
	case TarEntrySymlink:
		hdr.Name = tarName
		hdr.Typeflag = tar.TypeSymlink
		hdr.Linkname = e.LinkTarget
		hdr.Size = 0
		return tw.WriteHeader(hdr)
	case TarEntryHardlink:
		if !isCanonicalAbsPOSIXPath(e.LinkTarget) {
			return fmt.Errorf("%w: invalid hardlink target %q", ErrInvalidInput, e.LinkTarget)
		}
		hdr.Name = tarName
		hdr.Typeflag = tar.TypeLink
		hdr.Linkname = strings.TrimPrefix(e.LinkTarget, "/")
		hdr.Size = 0
		return tw.WriteHeader(hdr)
	case TarEntryFIFO:
		hdr.Name = tarName
		hdr.Typeflag = tar.TypeFifo
		hdr.Size = 0
		return tw.WriteHeader(hdr)
	case TarEntryChar:
		hdr.Name = tarName
		hdr.Typeflag = tar.TypeChar
		hdr.Devmajor = e.DevMajor
		hdr.Devminor = e.DevMinor
		hdr.Size = 0
		return tw.WriteHeader(hdr)
	case TarEntryBlock:
		hdr.Name = tarName
		hdr.Typeflag = tar.TypeBlock
		hdr.Devmajor = e.DevMajor
		hdr.Devminor = e.DevMinor
		hdr.Size = 0
		return tw.WriteHeader(hdr)
	default:
		return fmt.Errorf("%w: unsupported pack entry kind %d", ErrInvalidInput, e.Kind)
	}
}

func packOrderGroup(kind SanitizedEntryKind) uint8 {
	switch kind {
	case TarEntryOpaqueDir:
		return 0
	case TarEntryWhiteout:
		return 1
	case TarEntryHardlink:
		return 3
	default:
		return 2
	}
}

func packSortKey(e PackEntry) string {
	switch e.Kind {
	case TarEntryOpaqueDir:
		return path.Join(e.Path, whiteoutOpaque)
	case TarEntryWhiteout:
		return path.Join(path.Dir(e.Path), whiteoutPrefix+path.Base(e.Path))
	default:
		return e.Path
	}
}

func DetectDynamicLinkerABI(absPath string) ABI {
	if !isCanonicalAbsPOSIXPath(absPath) {
		return ""
	}
	inLibDir := hasPathPrefix(absPath, "/lib") ||
		hasPathPrefix(absPath, "/lib32") ||
		hasPathPrefix(absPath, "/lib64") ||
		hasPathPrefix(absPath, "/libx32") ||
		hasPathPrefix(absPath, "/usr/lib") ||
		hasPathPrefix(absPath, "/usr/lib32") ||
		hasPathPrefix(absPath, "/usr/lib64") ||
		hasPathPrefix(absPath, "/usr/libx32")
	if !inLibDir {
		return ""
	}
	base := path.Base(absPath)
	if strings.HasPrefix(base, "ld-musl-") && strings.Contains(base, ".so") {
		return ABIMusl
	}
	if strings.HasPrefix(base, "ld-linux") && strings.Contains(base, ".so") {
		return ABIGlibc
	}
	return ""
}

func cleanTarPath(raw string) (string, error) {
	if !utf8.ValidString(raw) || strings.IndexByte(raw, 0) >= 0 {
		return "", fmt.Errorf("%w: invalid tar path %q", ErrPolicyViolation, raw)
	}
	parts := strings.Split(raw, "/")
	cleaned := make([]string, 0, len(parts))
	for _, seg := range parts {
		switch seg {
		case "", ".":
			continue
		case "..":
			return "", fmt.Errorf("%w: path traversal in tar entry %q", ErrPolicyViolation, raw)
		default:
			cleaned = append(cleaned, seg)
		}
	}
	if len(cleaned) == 0 {
		return "/", nil
	}
	return "/" + strings.Join(cleaned, "/"), nil
}

func isStrictAncestor(p, target string) bool {
	if p == target {
		return false
	}
	if p == "/" {
		return target != "/"
	}
	return strings.HasPrefix(target, p+"/")
}

func remapPrefix(p, sourcePrefix, targetPrefix string) (string, bool) {
	if !hasPathPrefix(p, sourcePrefix) {
		return "", false
	}
	if sourcePrefix == targetPrefix {
		return p, true
	}
	if sourcePrefix == "/" {
		if p == "/" {
			return targetPrefix, true
		}
		return path.Join(targetPrefix, strings.TrimPrefix(p, "/")), true
	}
	if p == sourcePrefix {
		return targetPrefix, true
	}
	rel := strings.TrimPrefix(p, sourcePrefix+"/")
	if targetPrefix == "/" {
		return "/" + rel, true
	}
	return targetPrefix + "/" + rel, true
}

func extractPAXXattrs(records map[string]string) map[string][]byte {
	if len(records) == 0 {
		return nil
	}
	var out map[string][]byte
	for k, v := range records {
		if !strings.HasPrefix(k, xattrPAXPrefix) {
			continue
		}
		name := strings.TrimPrefix(k, xattrPAXPrefix)
		if name == "" {
			continue
		}
		if out == nil {
			out = make(map[string][]byte)
		}
		out[name] = []byte(v)
	}
	return out
}

func openTarDecompressor(r io.Reader, mediaType string) (io.Reader, func() error, error) {
	switch mediaType {
	case MediaTypeLayerTarZstd:
		dec, err := zstd.NewReader(r)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: open zstd reader: %w", ErrInvalidInput, err)
		}
		return dec, func() error {
			dec.Close()
			return nil
		}, nil
	case MediaTypeLayerTarGzip, MediaTypeDockerLayerTarGzip:
		gr, err := gzip.NewReader(r)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: open gzip reader: %w", ErrInvalidInput, err)
		}
		return gr, gr.Close, nil
	case MediaTypeLayerTar:
		return r, func() error { return nil }, nil
	default:
		return nil, nil, fmt.Errorf("%w: unsupported tar layer mediaType %q", ErrInvalidInput, mediaType)
	}
}

func openTarCompressor(w io.Writer, compression string) (io.Writer, func() error, error) {
	switch compression {
	case "zstd":
		enc, err := zstd.NewWriter(w, zstd.WithEncoderConcurrency(1))
		if err != nil {
			return nil, nil, fmt.Errorf("layer: open zstd writer: %w", err)
		}
		return enc, enc.Close, nil
	case "gzip":
		gw := gzip.NewWriter(w)
		gw.ModTime = time.Time{}
		return gw, gw.Close, nil
	default:
		return nil, nil, fmt.Errorf("%w: unsupported compression %q", ErrInvalidInput, compression)
	}
}

func compressionToMediaType(compression string) (string, error) {
	switch compression {
	case "", "zstd":
		return MediaTypeLayerTarZstd, nil
	case "gzip":
		return MediaTypeLayerTarGzip, nil
	default:
		return "", fmt.Errorf("%w: unsupported compression %q", ErrInvalidInput, compression)
	}
}
