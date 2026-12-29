package ext4meta

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/objectstore"
)

const (
	codecVersionV1 uint8 = 1
	codecVersionV2 uint8 = 2

	rawTreeMagic      = "BRAW"
	bundleMagic       = "BEX4"
	baseManifestMagic = "BMAN"

	maxCodecSliceCount = 1 << 24
	maxCodecBytesLen   = 1 << 20
)

var zstdEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
})

func encodeFrame(magic string, version uint8, capDiv int, writeBody func(*codecWriter) error) ([]byte, int64, error) {
	w := &codecWriter{
		buf: make([]byte, 0, 256),
	}
	w.buf = append(w.buf, magic...)
	w.buf = append(w.buf, version)
	if err := writeBody(w); err != nil {
		return nil, 0, err
	}

	enc, err := zstdEncoder()
	if err != nil {
		return nil, 0, fmt.Errorf("ext4meta: init zstd encoder: %w", err)
	}
	compressed := enc.EncodeAll(w.buf, make([]byte, 0, len(w.buf)/capDiv))
	return compressed, int64(len(w.buf)), nil
}

func decodeFrame(r io.Reader, magic string, minVersion, maxVersion uint8, readBody func(*codecReader, uint8) error) error {
	if r == nil {
		return fmt.Errorf("%w: nil reader", ErrInvalidFormat)
	}
	dec, err := zstd.NewReader(r)
	if err != nil {
		return fmt.Errorf("%w: init zstd decoder: %w", ErrInvalidFormat, err)
	}
	defer dec.Close()

	cr := &codecReader{br: bufio.NewReader(dec)}
	var hdr [5]byte
	cr.full(hdr[:], "header")
	if cr.err != nil {
		return cr.err
	}
	if string(hdr[:4]) != magic {
		return fmt.Errorf("%w: magic mismatch", ErrInvalidFormat)
	}
	version := hdr[4]
	if version < minVersion || version > maxVersion {
		return fmt.Errorf("%w: unsupported codec version %d", ErrInvalidFormat, version)
	}
	if err := readBody(cr, version); err != nil {
		return err
	}
	return cr.err
}

type codecWriter struct {
	buf []byte
}

func (w *codecWriter) uvarint(v uint64) {
	w.buf = binary.AppendUvarint(w.buf, v)
}

func (w *codecWriter) varint(v int64) {
	w.buf = binary.AppendVarint(w.buf, v)
}

func (w *codecWriter) byte(b byte) {
	w.buf = append(w.buf, b)
}

func (w *codecWriter) raw(b []byte) {
	w.buf = append(w.buf, b...)
}

func (w *codecWriter) string(s string) {
	w.uvarint(uint64(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *codecWriter) bytes(b []byte) {
	w.uvarint(uint64(len(b)))
	w.buf = append(w.buf, b...)
}

func (w *codecWriter) attr(a fstree.Attr) {
	w.uvarint(uint64(a.Ino))
	w.byte(byte(a.Kind))
	w.uvarint(uint64(a.Mode))
	w.uvarint(uint64(a.UID))
	w.uvarint(uint64(a.GID))
	w.uvarint(uint64(a.Nlink))
	w.varint(a.Size)
	w.uvarint(a.Rdev)
	w.varint(a.Atime.UTC().UnixNano())
	w.varint(a.Mtime.UTC().UnixNano())
	w.varint(a.Ctime.UTC().UnixNano())
}

func (w *codecWriter) xattrs(xattrs map[string][]byte) {
	w.uvarint(uint64(len(xattrs)))
	if len(xattrs) == 0 {
		return
	}
	for _, k := range slices.Sorted(maps.Keys(xattrs)) {
		w.string(k)
		w.bytes(xattrs[k])
	}
}

func (w *codecWriter) fileExtent(ext fstree.FileExtent) {
	w.varint(ext.FileOffset)
	w.varint(ext.Length)
	w.string(string(ext.Key))
	w.varint(ext.ObjectOffset)
}

func (w *codecWriter) fileExtents(extents []fstree.FileExtent) {
	w.uvarint(uint64(len(extents)))
	for _, ext := range extents {
		w.fileExtent(ext)
	}
}

func (w *codecWriter) extentLeaves(leaves []ExtentLeaf) {
	w.uvarint(uint64(len(leaves)))
	for _, lf := range leaves {
		w.uvarint(uint64(lf.LogicalBlock))
		w.uvarint(uint64(lf.Length))
		if lf.Unwritten {
			w.byte(1)
		} else {
			w.byte(0)
		}
		w.uvarint(lf.PhysicalBlock)
	}
}

func (w *codecWriter) metaLBAs(lbas []uint64) {
	w.uvarint(uint64(len(lbas)))
	for _, lba := range lbas {
		w.uvarint(lba)
	}
}

func (w *codecWriter) dirEntries(entries []fstree.DirEntry) {
	w.uvarint(uint64(len(entries)))
	for _, e := range entries {
		w.string(e.Name)
		w.uvarint(uint64(e.Ino))
		w.byte(byte(e.Kind))
	}
}

type codecReader struct {
	br  *bufio.Reader
	err error
}

func (r *codecReader) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *codecReader) uvarint(field string) uint64 {
	if r.err != nil {
		return 0
	}
	v, err := binary.ReadUvarint(r.br)
	if err != nil {
		r.fail(fmt.Errorf("%w: read %s: %w", ErrInvalidFormat, field, err))
		return 0
	}
	return v
}

func (r *codecReader) varint(field string) int64 {
	if r.err != nil {
		return 0
	}
	v, err := binary.ReadVarint(r.br)
	if err != nil {
		r.fail(fmt.Errorf("%w: read %s: %w", ErrInvalidFormat, field, err))
		return 0
	}
	return v
}

func (r *codecReader) byte(field string) byte {
	if r.err != nil {
		return 0
	}
	b, err := r.br.ReadByte()
	if err != nil {
		r.fail(fmt.Errorf("%w: read %s: %w", ErrInvalidFormat, field, err))
		return 0
	}
	return b
}

func (r *codecReader) full(dst []byte, field string) {
	if r.err != nil {
		return
	}
	if _, err := io.ReadFull(r.br, dst); err != nil {
		r.fail(fmt.Errorf("%w: read %s: %w", ErrInvalidFormat, field, err))
	}
}

func (r *codecReader) count(field string) int {
	v := r.uvarint(field)
	if r.err != nil {
		return 0
	}
	if v > maxCodecSliceCount {
		r.fail(fmt.Errorf("%w: %s %d exceeds limit", ErrInvalidFormat, field, v))
		return 0
	}
	return int(v)
}

func (r *codecReader) string(field string) string {
	n := r.uvarint(field + " length")
	if r.err != nil {
		return ""
	}
	if n > maxCodecBytesLen {
		r.fail(fmt.Errorf("%w: %s length %d exceeds limit", ErrInvalidFormat, field, n))
		return ""
	}
	if n == 0 {
		return ""
	}
	b := make([]byte, n)
	r.full(b, field)
	if r.err != nil {
		return ""
	}
	return string(b)
}

func (r *codecReader) bytes(field string) []byte {
	n := r.uvarint(field + " length")
	if r.err != nil {
		return nil
	}
	if n > maxCodecBytesLen {
		r.fail(fmt.Errorf("%w: %s length %d exceeds limit", ErrInvalidFormat, field, n))
		return nil
	}
	b := make([]byte, n)
	if n > 0 {
		r.full(b, field)
		if r.err != nil {
			return nil
		}
	}
	return b
}

func (r *codecReader) attr() fstree.Attr {
	ino := r.uvarint("ino")
	kindByte := r.byte("kind")
	mode := r.uvarint("mode")
	uid := r.uvarint("uid")
	gid := r.uvarint("gid")
	nlink := r.uvarint("nlink")
	size := r.varint("size")
	rdev := r.uvarint("rdev")
	atimeNS := r.varint("atime")
	mtimeNS := r.varint("mtime")
	ctimeNS := r.varint("ctime")
	if r.err != nil {
		return fstree.Attr{}
	}
	return fstree.Attr{
		Ino:   fstree.Ino(ino),
		Kind:  fstree.Kind(kindByte),
		Mode:  uint32(mode),
		UID:   uint32(uid),
		GID:   uint32(gid),
		Nlink: uint32(nlink),
		Size:  size,
		Rdev:  rdev,
		Atime: time.Unix(0, atimeNS).UTC(),
		Mtime: time.Unix(0, mtimeNS).UTC(),
		Ctime: time.Unix(0, ctimeNS).UTC(),
	}
}

func (r *codecReader) xattrs() map[string][]byte {
	n := r.count("xattr count")
	if r.err != nil || n == 0 {
		return nil
	}
	out := make(map[string][]byte, n)
	for range n {
		k := r.string("xattr key")
		v := r.bytes("xattr value")
		if r.err != nil {
			return nil
		}
		out[k] = v
	}
	return out
}

func (r *codecReader) fileExtent() fstree.FileExtent {
	fileOff := r.varint("extent file offset")
	length := r.varint("extent length")
	key := r.string("extent object key")
	objOff := r.varint("extent object offset")
	if r.err != nil {
		return fstree.FileExtent{}
	}
	return fstree.FileExtent{
		FileOffset:   fileOff,
		Length:       length,
		Key:          objectstore.ObjectKey(key),
		ObjectOffset: objOff,
	}
}

func (r *codecReader) fileExtents(nonNilEmpty bool) []fstree.FileExtent {
	n := r.count("extent count")
	if r.err != nil {
		return nil
	}
	if n == 0 {
		if nonNilEmpty {
			return []fstree.FileExtent{}
		}
		return nil
	}
	out := make([]fstree.FileExtent, n)
	for i := range n {
		out[i] = r.fileExtent()
		if r.err != nil {
			return nil
		}
	}
	return out
}

func (r *codecReader) extentLeaves() []ExtentLeaf {
	n := r.count("extent leaf count")
	if r.err != nil || n == 0 {
		return nil
	}
	out := make([]ExtentLeaf, n)
	for i := range n {
		logicalBlk := r.uvarint("extent leaf logical block")
		if r.err != nil {
			return nil
		}
		if logicalBlk > math.MaxUint32 {
			r.fail(fmt.Errorf("%w: extent leaf logical block %d overflows uint32", ErrInvalidFormat, logicalBlk))
			return nil
		}
		length := r.uvarint("extent leaf length")
		if r.err != nil {
			return nil
		}
		if length > math.MaxUint16 {
			r.fail(fmt.Errorf("%w: extent leaf length %d overflows uint16", ErrInvalidFormat, length))
			return nil
		}
		unwrittenByte := r.byte("extent leaf unwritten")
		if r.err != nil {
			return nil
		}
		if unwrittenByte > 1 {
			r.fail(fmt.Errorf("%w: invalid extent leaf unwritten flag %d", ErrInvalidFormat, unwrittenByte))
			return nil
		}
		physBlk := r.uvarint("extent leaf physical block")
		if r.err != nil {
			return nil
		}
		out[i] = ExtentLeaf{
			LogicalBlock:  uint32(logicalBlk),
			Length:        uint16(length),
			Unwritten:     unwrittenByte == 1,
			PhysicalBlock: physBlk,
		}
	}
	return out
}

func (r *codecReader) metaLBAs() []uint64 {
	n := r.count("meta lba count")
	if r.err != nil || n == 0 {
		return nil
	}
	out := make([]uint64, n)
	for i := range n {
		out[i] = r.uvarint("meta lba")
		if r.err != nil {
			return nil
		}
	}
	return out
}

func (r *codecReader) dirEntries(nonNilEmpty bool) []fstree.DirEntry {
	n := r.count("dir entry count")
	if r.err != nil {
		return nil
	}
	if n == 0 {
		if nonNilEmpty {
			return []fstree.DirEntry{}
		}
		return nil
	}
	out := make([]fstree.DirEntry, n)
	for i := range n {
		name := r.string("dir entry name")
		ino := r.uvarint("dir entry ino")
		kindByte := r.byte("dir entry kind")
		if r.err != nil {
			return nil
		}
		out[i] = fstree.DirEntry{
			Name: name,
			Ino:  fstree.Ino(ino),
			Kind: fstree.Kind(kindByte),
		}
	}
	return out
}
