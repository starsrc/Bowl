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

	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
)

const (
	whiteoutPrefix   = ".wh."
	whiteoutOpaque   = ".wh..wh..opq"
	whiteoutMetaPref = ".wh..wh."
	xattrPAXPrefix   = "SCHILY.xattr."
	xattrCapability  = "security.capability"
)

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
	sourcePrefix, targetPrefix string,
	allowWhiteouts bool,
	entry TarEntry,
) (remappedPath, remappedLinkTarget string, skip bool, err error) {
	isRootfs := kind == KindRootfs
	if isRootfs {
		sourcePrefix, targetPrefix, allowWhiteouts = "/", "/", true
	} else {
		allowWhiteouts = kind == KindData && allowWhiteouts
	}

	if entry.Kind == TarEntryWhiteout || entry.Kind == TarEntryOpaqueDir {
		if !allowWhiteouts {
			return "", "", false, fmt.Errorf("%w: whiteout %q is forbidden for %s layer", ErrPolicyViolation, entry.Path, kind)
		}
		remapped, ok := remapPrefix(entry.Path, sourcePrefix, targetPrefix)
		if !ok {
			return "", "", false, fmt.Errorf("%w: whiteout %q escapes prefix %q", ErrPolicyViolation, entry.Path, sourcePrefix)
		}
		return remapped, "", false, nil
	}

	if sourcePrefix != "/" && entry.Path != sourcePrefix && (entry.Path == "/" || strings.HasPrefix(sourcePrefix, entry.Path+"/")) {
		if entry.Kind != TarEntryDir {
			return "", "", false, fmt.Errorf("%w: non-directory %q outside prefix %q", ErrPolicyViolation, entry.Path, sourcePrefix)
		}
		return "", "", true, nil
	}

	remapped, ok := remapPrefix(entry.Path, sourcePrefix, targetPrefix)
	if !ok {
		return "", "", false, fmt.Errorf("%w: entry %q escapes prefix %q", ErrPolicyViolation, entry.Path, sourcePrefix)
	}

	if !isRootfs {
		if entry.Mode&(0o4000|0o2000) != 0 {
			return "", "", false, fmt.Errorf("%w: entry %q has forbidden setuid/setgid mode", ErrPolicyViolation, entry.Path)
		}
		if _, hasCap := entry.Xattrs[xattrCapability]; hasCap {
			return "", "", false, fmt.Errorf("%w: entry %q has forbidden %s xattr", ErrPolicyViolation, entry.Path, xattrCapability)
		}
		if entry.Kind == TarEntryChar || entry.Kind == TarEntryBlock {
			return "", "", false, fmt.Errorf("%w: device node %q is forbidden for %s layer", ErrPolicyViolation, entry.Path, kind)
		}
	}

	if entry.Kind == TarEntryHardlink {
		linkRemapped, ok := remapPrefix(entry.LinkTarget, sourcePrefix, targetPrefix)
		if !ok {
			return "", "", false, fmt.Errorf("%w: hardlink target %q escapes prefix %q", ErrPolicyViolation, entry.LinkTarget, sourcePrefix)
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
) (digest.Digest, ABI, error) {
	var (
		tarStream   io.Reader
		closeStream func() error
	)
	switch mediaType {
	case MediaTypeLayerTarZstd:
		dec, err := zstd.NewReader(r)
		if err != nil {
			return "", "", fmt.Errorf("%w: open zstd reader: %w", ErrInvalidInput, err)
		}
		tarStream, closeStream = dec, func() error { dec.Close(); return nil }
	case MediaTypeLayerTarGzip, MediaTypeDockerLayerTarGzip:
		gr, err := gzip.NewReader(r)
		if err != nil {
			return "", "", fmt.Errorf("%w: open gzip reader: %w", ErrInvalidInput, err)
		}
		tarStream, closeStream = gr, gr.Close
	case MediaTypeLayerTar:
		tarStream, closeStream = r, func() error { return nil }
	default:
		return "", "", fmt.Errorf("%w: unsupported tar mediaType %q", ErrInvalidInput, mediaType)
	}
	defer closeStream()

	digester := digest.SHA256.Digester()
	tee := io.TeeReader(tarStream, digester.Hash())
	tr := tar.NewReader(tee)
	detectedABI := ABIUnknown

	for {
		if err := ctx.Err(); err != nil {
			return "", "", err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", "", fmt.Errorf("%w: read tar header: %w", ErrInvalidInput, err)
		}

		cleaned, err := cleanTarPath(hdr.Name)
		if err != nil {
			return "", "", err
		}
		if whKind, whTarget, isWhiteout, err := parseWhiteoutPath(cleaned); isWhiteout {
			if err != nil {
				return "", "", err
			}
			if err := visit(TarEntry{Path: whTarget, Kind: whKind}, nil); err != nil {
				return "", "", err
			}
			continue
		}

		var xattrs map[string][]byte
		for k, v := range hdr.PAXRecords {
			if name, ok := strings.CutPrefix(k, xattrPAXPrefix); ok && name != "" {
				if xattrs == nil {
					xattrs = make(map[string][]byte)
				}
				xattrs[name] = []byte(v)
			}
		}

		entry := TarEntry{
			Path:     cleaned,
			Mode:     uint32(hdr.Mode) & 0o7777,
			UID:      uint32(max(hdr.Uid, 0)),
			GID:      uint32(max(hdr.Gid, 0)),
			ModTime:  hdr.ModTime.UTC(),
			DevMajor: hdr.Devmajor,
			DevMinor: hdr.Devminor,
			Xattrs:   xattrs,
		}
		var body io.Reader
		switch hdr.Typeflag {
		case tar.TypeReg, tar.TypeRegA:
			entry.Kind = TarEntryRegular
			entry.Size = hdr.Size
			body = tr
		case tar.TypeDir:
			entry.Kind = TarEntryDir
		case tar.TypeSymlink:
			entry.Kind = TarEntrySymlink
			entry.LinkTarget = hdr.Linkname
		case tar.TypeLink:
			linkClean, err := cleanTarPath(hdr.Linkname)
			if err != nil {
				return "", "", err
			}
			entry.Kind = TarEntryHardlink
			entry.LinkTarget = linkClean
		case tar.TypeFifo:
			entry.Kind = TarEntryFIFO
		case tar.TypeChar:
			entry.Kind = TarEntryChar
		case tar.TypeBlock:
			entry.Kind = TarEntryBlock
		default:
			return "", "", fmt.Errorf("%w: unsupported tar entry type %q on %q", ErrInvalidInput, hdr.Typeflag, cleaned)
		}

		if entry.Kind == TarEntryRegular || entry.Kind == TarEntrySymlink || entry.Kind == TarEntryHardlink {
			if abi := DetectDynamicLinkerABI(cleaned); abi != "" {
				detectedABI = abi
			}
		}
		if err := visit(entry, body); err != nil {
			return "", "", err
		}
	}

	if _, err := io.Copy(io.Discard, tee); err != nil {
		return "", "", fmt.Errorf("%w: drain tar stream: %w", ErrInvalidInput, err)
	}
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
	var (
		compWriter io.Writer
		closeComp  func() error
	)
	switch compression {
	case "zstd":
		enc, err := zstd.NewWriter(w, zstd.WithEncoderConcurrency(1))
		if err != nil {
			return "", err
		}
		compWriter, closeComp = enc, enc.Close
	case "gzip":
		gw := gzip.NewWriter(w)
		gw.ModTime = time.Time{}
		compWriter, closeComp = gw, gw.Close
	default:
		return "", fmt.Errorf("%w: unsupported compression %q", ErrInvalidInput, compression)
	}

	digester := digest.SHA256.Digester()
	tw := tar.NewWriter(io.MultiWriter(compWriter, digester.Hash()))
	defer closeComp()

	orderGroup := func(k TarEntryKind) uint8 {
		switch k {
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
	sortKey := func(e TarEntry) string {
		switch e.Kind {
		case TarEntryOpaqueDir:
			return path.Join(e.Path, whiteoutOpaque)
		case TarEntryWhiteout:
			return path.Join(path.Dir(e.Path), whiteoutPrefix+path.Base(e.Path))
		default:
			return e.Path
		}
	}

	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b TarEntry) int {
		if c := cmp.Compare(orderGroup(a.Kind), orderGroup(b.Kind)); c != 0 {
			return c
		}
		if c := cmp.Compare(sortKey(a), sortKey(b)); c != 0 {
			return c
		}
		return cmp.Compare(a.Kind, b.Kind)
	})

	for _, e := range sorted {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		tarName := strings.TrimPrefix(e.Path, "/")
		modTime := e.ModTime.UTC()
		if modTime.IsZero() {
			modTime = time.Unix(0, 0).UTC()
		}
		hdr := &tar.Header{
			Format:   tar.FormatPAX,
			Name:     tarName,
			Mode:     int64(e.Mode & 0o7777),
			Uid:      int(e.UID),
			Gid:      int(e.GID),
			ModTime:  modTime,
			Devmajor: e.DevMajor,
			Devminor: e.DevMinor,
		}
		if len(e.Xattrs) > 0 {
			hdr.PAXRecords = make(map[string]string, len(e.Xattrs))
			for k, v := range e.Xattrs {
				hdr.PAXRecords[xattrPAXPrefix+k] = string(v)
			}
		}

		switch e.Kind {
		case TarEntryWhiteout, TarEntryOpaqueDir:
			hdr.Name = strings.TrimPrefix(sortKey(e), "/")
			hdr.Typeflag = tar.TypeReg
			hdr.Mode = 0o644
		case TarEntryDir:
			if tarName == "" {
				hdr.Name = "./"
			} else {
				hdr.Name = tarName + "/"
			}
			hdr.Typeflag = tar.TypeDir
		case TarEntryRegular:
			hdr.Typeflag = tar.TypeReg
			hdr.Size = e.Size
		case TarEntrySymlink:
			hdr.Typeflag = tar.TypeSymlink
			hdr.Linkname = e.LinkTarget
		case TarEntryHardlink:
			hdr.Typeflag = tar.TypeLink
			hdr.Linkname = strings.TrimPrefix(e.LinkTarget, "/")
		case TarEntryFIFO:
			hdr.Typeflag = tar.TypeFifo
		case TarEntryChar:
			hdr.Typeflag = tar.TypeChar
		case TarEntryBlock:
			hdr.Typeflag = tar.TypeBlock
		default:
			return "", fmt.Errorf("%w: unsupported tar entry kind %d", ErrInvalidInput, e.Kind)
		}

		if err := tw.WriteHeader(hdr); err != nil {
			return "", err
		}
		if e.Kind == TarEntryRegular && e.Size > 0 {
			rc, err := e.Open()
			if err != nil {
				return "", err
			}
			_, err = io.CopyN(tw, rc, e.Size)
			_ = rc.Close()
			if err != nil {
				return "", err
			}
		}
	}

	if err := tw.Close(); err != nil {
		return "", err
	}
	if err := closeComp(); err != nil {
		return "", err
	}
	return digester.Digest(), nil
}

func DetectDynamicLinkerABI(absPath string) ABI {
	base := path.Base(absPath)
	var abi ABI
	switch {
	case strings.HasPrefix(base, "ld-musl-") && strings.Contains(base, ".so"):
		abi = ABIMusl
	case strings.HasPrefix(base, "ld-linux") && strings.Contains(base, ".so"):
		abi = ABIGlibc
	default:
		return ""
	}
	for _, dir := range []string{"/lib", "/lib32", "/lib64", "/libx32", "/usr/lib", "/usr/lib32", "/usr/lib64", "/usr/libx32"} {
		if hasPathPrefix(absPath, dir) {
			return abi
		}
	}
	return ""
}

func cleanTarPath(raw string) (string, error) {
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
	return "/" + strings.Join(cleaned, "/"), nil
}

func parseWhiteoutPath(cleaned string) (TarEntryKind, string, bool, error) {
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

func remapPrefix(p, src, dst string) (string, bool) {
	if !hasPathPrefix(p, src) {
		return "", false
	}
	if src == dst {
		return p, true
	}
	return path.Join(dst, strings.TrimPrefix(p, src)), true
}
