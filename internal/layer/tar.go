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
	xattrCapability  = "security.capability"

	tarZstdMaxWindow = 128 << 20
	tarZstdMaxMemory = 256 << 20
)

type tarLimits struct {
	maxUncompressedBytes int64
	maxFileSize          int64
	maxEntries           int
	maxPathLen           int
	maxLinkLen           int
	maxXattrsPerEntry    int
	maxXattrBytes        int
}

var defaultTarLimits = tarLimits{
	maxUncompressedBytes: 16 << 30,
	maxFileSize:          8 << 30,
	maxEntries:           2_000_000,
	maxPathLen:           4096,
	maxLinkLen:           4096,
	maxXattrsPerEntry:    64,
	maxXattrBytes:        64 << 10,
}

type TarEntryKind uint8

const (
	TarEntryRegular TarEntryKind = iota + 1
	TarEntryDir
	TarEntrySymlink
	TarEntryHardlink
	TarEntryFIFO
	TarEntryChar
	TarEntryBlock
	TarEntryWhiteout
	TarEntryOpaqueDir
)

type TarEntry struct {
	Path       string
	Kind       TarEntryKind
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

func EnforceEntryPolicy(
	kind Kind,
	sourcePrefix string,
	targetPrefix string,
	allowWhiteouts bool,
	entry TarEntry,
) (remappedPath string, remappedLinkTarget string, skip bool, err error) {
	isRootfs := kind == KindRootfs
	if isRootfs {
		sourcePrefix = "/"
		targetPrefix = "/"
		allowWhiteouts = true
	} else {
		if sourcePrefix == "" {
			sourcePrefix = "/"
		}
		if targetPrefix == "" {
			targetPrefix = sourcePrefix
		}
		allowWhiteouts = kind == KindData && allowWhiteouts
	}

	if !isCanonicalAbsPOSIXPath(sourcePrefix) {
		return "", "", false, fmt.Errorf("%w: invalid source prefix %q", ErrInvalidInput, sourcePrefix)
	}
	if !isCanonicalAbsPOSIXPath(targetPrefix) {
		return "", "", false, fmt.Errorf("%w: invalid target prefix %q", ErrInvalidInput, targetPrefix)
	}
	if !isCanonicalAbsPOSIXPath(entry.Path) {
		return "", "", false, fmt.Errorf("%w: invalid entry path %q", ErrInvalidInput, entry.Path)
	}

	switch entry.Kind {
	case TarEntryWhiteout:
		if !allowWhiteouts {
			return "", "", false, fmt.Errorf("%w: whiteout entry %q is forbidden for %s layer", ErrPolicyViolation, entry.Path, kind)
		}
		remapped, ok := remapPrefix(entry.Path, sourcePrefix, targetPrefix)
		if !ok {
			return "", "", false, fmt.Errorf("%w: whiteout target %q escapes prefix %q", ErrPolicyViolation, entry.Path, sourcePrefix)
		}
		return remapped, "", false, nil

	case TarEntryOpaqueDir:
		if !allowWhiteouts {
			return "", "", false, fmt.Errorf("%w: opaque whiteout %q is forbidden for %s layer", ErrPolicyViolation, entry.Path, kind)
		}
		remapped, ok := remapPrefix(entry.Path, sourcePrefix, targetPrefix)
		if !ok {
			return "", "", false, fmt.Errorf("%w: opaque whiteout %q escapes prefix %q", ErrPolicyViolation, entry.Path, sourcePrefix)
		}
		return remapped, "", false, nil
	}

	if sourcePrefix != "/" && isStrictAncestor(entry.Path, sourcePrefix) {
		if entry.Kind != TarEntryDir {
			return "", "", false, fmt.Errorf("%w: non-directory entry %q outside prefix %q", ErrPolicyViolation, entry.Path, sourcePrefix)
		}
		return "", "", true, nil
	}

	remapped, ok := remapPrefix(entry.Path, sourcePrefix, targetPrefix)
	if !ok {
		return "", "", false, fmt.Errorf("%w: entry %q escapes prefix %q", ErrPolicyViolation, entry.Path, sourcePrefix)
	}

	if !isRootfs {
		mode := entry.Mode & 0o7777
		if (mode & (0o4000 | 0o2000)) != 0 {
			return "", "", false, fmt.Errorf("%w: entry %q has forbidden setuid/setgid mode %04o", ErrPolicyViolation, entry.Path, mode)
		}
		if _, hasCap := entry.Xattrs[xattrCapability]; hasCap {
			return "", "", false, fmt.Errorf("%w: entry %q has forbidden %s xattr for %s layer", ErrPolicyViolation, entry.Path, xattrCapability, kind)
		}
		if entry.Kind == TarEntryChar || entry.Kind == TarEntryBlock {
			return "", "", false, fmt.Errorf("%w: device node %q is forbidden for %s layer", ErrPolicyViolation, entry.Path, kind)
		}
	}

	switch entry.Kind {
	case TarEntrySymlink:
		if err := validateSymlinkTarget(entry.Path, entry.LinkTarget, defaultTarLimits.maxLinkLen); err != nil {
			return "", "", false, err
		}
	case TarEntryHardlink:
		if !isCanonicalAbsPOSIXPath(entry.LinkTarget) {
			return "", "", false, fmt.Errorf("%w: invalid hardlink target %q on %q", ErrInvalidInput, entry.LinkTarget, entry.Path)
		}
		linkRemapped, ok := remapPrefix(entry.LinkTarget, sourcePrefix, targetPrefix)
		if !ok {
			return "", "", false, fmt.Errorf("%w: hardlink target %q on %q escapes prefix %q", ErrPolicyViolation, entry.LinkTarget, entry.Path, sourcePrefix)
		}
		return remapped, linkRemapped, false, nil
	}

	return remapped, "", false, nil
}

func StreamTar(
	ctx context.Context,
	r io.Reader,
	mediaType string,
	visit func(entry TarEntry, body io.Reader) error,
) (diffID digest.Digest, detectedABI ABI, err error) {
	return streamTar(ctx, r, mediaType, defaultTarLimits, visit)
}

func streamTar(
	ctx context.Context,
	r io.Reader,
	mediaType string,
	limits tarLimits,
	visit func(entry TarEntry, body io.Reader) error,
) (digest.Digest, ABI, error) {
	if ctx == nil {
		return "", "", ErrNilContext
	}
	if r == nil {
		return "", "", fmt.Errorf("%w: tar reader must not be nil", ErrInvalidInput)
	}
	if visit == nil {
		return "", "", fmt.Errorf("%w: visit callback must not be nil", ErrInvalidInput)
	}

	tarStream, closeStream, err := openTarDecompressor(r, mediaType)
	if err != nil {
		return "", "", err
	}
	closed := false
	defer func() {
		if !closed {
			_ = closeStream()
		}
	}()

	bounded := &maxBytesReader{
		r:     tarStream,
		limit: limits.maxUncompressedBytes,
	}
	digester := digest.SHA256.Digester()
	tee := io.TeeReader(bounded, digester.Hash())
	tr := tar.NewReader(tee)

	detectedABI := ABIUnknown
	entryCount := 0

	for {
		if err := ctx.Err(); err != nil {
			return "", "", err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if errors.Is(err, ErrPolicyViolation) {
				return "", "", err
			}
			return "", "", fmt.Errorf("%w: read tar header: %w", ErrInvalidInput, err)
		}
		if hdr.Typeflag == tar.TypeXGlobalHeader || hdr.Typeflag == tar.TypeXHeader || hdr.Typeflag == tar.TypeGNULongName || hdr.Typeflag == tar.TypeGNULongLink {
			continue
		}

		entryCount++
		if entryCount > limits.maxEntries {
			return "", "", fmt.Errorf("%w: tar entry count exceeds limit of %d", ErrPolicyViolation, limits.maxEntries)
		}

		cleaned, err := cleanTarPath(hdr.Name, limits.maxPathLen)
		if err != nil {
			return "", "", err
		}

		if whKind, whTarget, isWhiteout, err := parseWhiteoutPath(cleaned); isWhiteout {
			if err != nil {
				return "", "", err
			}
			entry := TarEntry{
				Path: whTarget,
				Kind: whKind,
			}
			if err := visit(entry, nil); err != nil {
				return "", "", err
			}
			continue
		}

		xattrs, err := extractPAXXattrs(hdr.PAXRecords, limits.maxXattrsPerEntry, limits.maxXattrBytes)
		if err != nil {
			return "", "", err
		}

		entry := TarEntry{
			Path:     cleaned,
			Mode:     uint32(hdr.Mode) & 0o7777,
			UID:      uint32(max(hdr.Uid, 0)),
			GID:      uint32(max(hdr.Gid, 0)),
			Size:     hdr.Size,
			ModTime:  hdr.ModTime.UTC(),
			DevMajor: hdr.Devmajor,
			DevMinor: hdr.Devminor,
			Xattrs:   xattrs,
		}

		switch hdr.Typeflag {
		case tar.TypeReg, tar.TypeRegA:
			if hdr.Size < 0 {
				return "", "", fmt.Errorf("%w: negative size on %q", ErrInvalidInput, cleaned)
			}
			if hdr.Size > limits.maxFileSize {
				return "", "", fmt.Errorf("%w: file %q size %d exceeds limit of %d bytes", ErrPolicyViolation, cleaned, hdr.Size, limits.maxFileSize)
			}
			entry.Kind = TarEntryRegular
		case tar.TypeDir:
			entry.Kind = TarEntryDir
			entry.Size = 0
		case tar.TypeSymlink:
			if err := validateSymlinkTarget(cleaned, hdr.Linkname, limits.maxLinkLen); err != nil {
				return "", "", err
			}
			entry.Kind = TarEntrySymlink
			entry.LinkTarget = hdr.Linkname
			entry.Size = 0
		case tar.TypeLink:
			linkClean, err := cleanTarPath(hdr.Linkname, limits.maxPathLen)
			if err != nil {
				return "", "", fmt.Errorf("hardlink target on %q: %w", cleaned, err)
			}
			entry.Kind = TarEntryHardlink
			entry.LinkTarget = linkClean
			entry.Size = 0
		case tar.TypeFifo:
			entry.Kind = TarEntryFIFO
			entry.Size = 0
		case tar.TypeChar:
			entry.Kind = TarEntryChar
			entry.Size = 0
		case tar.TypeBlock:
			entry.Kind = TarEntryBlock
			entry.Size = 0
		default:
			return "", "", fmt.Errorf("%w: unsupported tar entry type %q on %q", ErrInvalidInput, hdr.Typeflag, cleaned)
		}

		if entry.Kind == TarEntryRegular || entry.Kind == TarEntrySymlink || entry.Kind == TarEntryHardlink {
			if abi := DetectDynamicLinkerABI(cleaned); abi != "" {
				detectedABI = abi
			}
		}

		var body io.Reader
		if entry.Kind == TarEntryRegular {
			body = tr
		}
		if err := visit(entry, body); err != nil {
			return "", "", err
		}
	}

	if _, err := io.Copy(io.Discard, tee); err != nil {
		if errors.Is(err, ErrPolicyViolation) {
			return "", "", err
		}
		return "", "", fmt.Errorf("%w: drain tar stream: %w", ErrInvalidInput, err)
	}
	closed = true
	if err := closeStream(); err != nil {
		return "", "", fmt.Errorf("%w: close tar stream: %w", ErrInvalidInput, err)
	}
	return digester.Digest(), detectedABI, nil
}

func WriteDeterministicTar(
	ctx context.Context,
	w io.Writer,
	compression string,
	entries []TarEntry,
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
	slices.SortFunc(sorted, func(a, b TarEntry) int {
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
		if err := writeTarEntry(tw, e); err != nil {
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

func writeTarEntry(tw *tar.Writer, e TarEntry) error {
	if !isCanonicalAbsPOSIXPath(e.Path) {
		return fmt.Errorf("%w: invalid tar entry path %q", ErrInvalidInput, e.Path)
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
		return fmt.Errorf("%w: unsupported tar entry kind %d", ErrInvalidInput, e.Kind)
	}
}

func packOrderGroup(kind TarEntryKind) uint8 {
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

func packSortKey(e TarEntry) string {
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

func parseWhiteoutPath(cleaned string) (kind TarEntryKind, target string, isWhiteout bool, err error) {
	base := path.Base(cleaned)
	if !strings.HasPrefix(base, whiteoutPrefix) {
		return 0, "", false, nil
	}
	dir := path.Dir(cleaned)
	if base == whiteoutOpaque {
		return TarEntryOpaqueDir, dir, true, nil
	}
	targetName := strings.TrimPrefix(base, whiteoutPrefix)
	if targetName == "" || targetName == "." || targetName == ".." || strings.HasPrefix(base, whiteoutMetaPref) {
		return 0, "", true, fmt.Errorf("%w: invalid whiteout marker %q", ErrPolicyViolation, cleaned)
	}
	return TarEntryWhiteout, path.Join(dir, targetName), true, nil
}

func cleanTarPath(raw string, maxLen int) (string, error) {
	if !utf8.ValidString(raw) || strings.IndexByte(raw, 0) >= 0 {
		return "", fmt.Errorf("%w: invalid tar path %q", ErrPolicyViolation, raw)
	}
	if maxLen > 0 && len(raw) > maxLen {
		return "", fmt.Errorf("%w: tar path length %d exceeds limit of %d", ErrPolicyViolation, len(raw), maxLen)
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
	out := "/" + strings.Join(cleaned, "/")
	if maxLen > 0 && len(out) > maxLen {
		return "", fmt.Errorf("%w: tar path length %d exceeds limit of %d", ErrPolicyViolation, len(out), maxLen)
	}
	return out, nil
}

func validateSymlinkTarget(entryPath, target string, maxLen int) error {
	if len(target) == 0 || strings.IndexByte(target, 0) >= 0 || !utf8.ValidString(target) {
		return fmt.Errorf("%w: invalid symlink target on %q", ErrInvalidInput, entryPath)
	}
	if maxLen > 0 && len(target) > maxLen {
		return fmt.Errorf("%w: symlink target length %d on %q exceeds limit of %d", ErrPolicyViolation, len(target), entryPath, maxLen)
	}
	return nil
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

func extractPAXXattrs(records map[string]string, maxCount, maxBytes int) (map[string][]byte, error) {
	if len(records) == 0 {
		return nil, nil
	}
	var out map[string][]byte
	totalBytes := 0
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
		if maxCount > 0 && len(out) >= maxCount {
			return nil, fmt.Errorf("%w: xattr count exceeds limit of %d", ErrPolicyViolation, maxCount)
		}
		totalBytes += len(name) + len(v)
		if maxBytes > 0 && totalBytes > maxBytes {
			return nil, fmt.Errorf("%w: xattr bytes %d exceeds limit of %d", ErrPolicyViolation, totalBytes, maxBytes)
		}
		out[name] = []byte(v)
	}
	return out, nil
}

type maxBytesReader struct {
	r     io.Reader
	limit int64
	read  int64
}

func (m *maxBytesReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	rem := m.limit - m.read
	if rem <= 0 {
		var probe [1]byte
		n, err := m.r.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("%w: uncompressed tar stream exceeds limit of %d bytes", ErrPolicyViolation, m.limit)
		}
		return 0, err
	}
	if int64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := m.r.Read(p)
	m.read += int64(n)
	return n, err
}

func openTarDecompressor(r io.Reader, mediaType string) (io.Reader, func() error, error) {
	switch mediaType {
	case MediaTypeLayerTarZstd:
		dec, err := zstd.NewReader(
			r,
			zstd.WithDecoderMaxWindow(tarZstdMaxWindow),
			zstd.WithDecoderMaxMemory(tarZstdMaxMemory),
		)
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
