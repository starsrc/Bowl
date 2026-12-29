package ext4meta

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/starsrc/bowl/internal/objectstore"
)

const (
	bundleMagic        = "BEX4"
	bundleCodecVersion = uint8(1)

	maxCodecSliceCount = 1 << 24
	maxCodecBytesLen   = 1 << 20
)

var zstdEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
})

func EncodeBundle(bundle *Bundle) ([]byte, int64, error) {
	if bundle == nil {
		return nil, 0, fmt.Errorf("%w: nil bundle", ErrInvalidFormat)
	}
	if bundle.DiskSizeBytes <= 0 {
		return nil, 0, fmt.Errorf("%w: invalid disk size %d", ErrInvalidFormat, bundle.DiskSizeBytes)
	}
	if bundle.BlockSize != BlockSize {
		return nil, 0, fmt.Errorf("%w: invalid block size %d", ErrInvalidFormat, bundle.BlockSize)
	}

	w := &codecWriter{buf: make([]byte, 0, 256)}
	w.buf = append(w.buf, bundleMagic...)
	w.buf = append(w.buf, bundleCodecVersion)

	w.varint(bundle.DiskSizeBytes)
	w.uvarint(uint64(bundle.BlockSize))

	w.uvarint(uint64(len(bundle.MetaBlocks)))
	for _, mb := range bundle.MetaBlocks {
		if len(mb.Data) != int(bundle.BlockSize) {
			return nil, 0, fmt.Errorf("%w: meta block %d length %d != block size %d", ErrInvalidFormat, mb.LBA, len(mb.Data), bundle.BlockSize)
		}
		w.uvarint(mb.LBA)
		w.raw(mb.Data)
	}

	w.uvarint(uint64(len(bundle.DataRuns)))
	for _, dr := range bundle.DataRuns {
		if dr.BlockOffset >= BlockSize {
			return nil, 0, fmt.Errorf("%w: invalid data run block offset %d", ErrInvalidFormat, dr.BlockOffset)
		}
		w.uvarint(dr.StartLBA)
		w.uvarint(dr.BlockCount)
		w.fileExtent(dr.Extent)
		w.uvarint(dr.ValidBytes)
		w.uvarint(uint64(dr.BlockOffset))
	}

	enc, err := zstdEncoder()
	if err != nil {
		return nil, 0, fmt.Errorf("ext4meta: init zstd encoder: %w", err)
	}
	compressed := enc.EncodeAll(w.buf, make([]byte, 0, len(w.buf)/4))
	return compressed, int64(len(w.buf)), nil
}

func DecodeBundle(r io.Reader) (*Bundle, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrInvalidFormat)
	}
	dec, err := zstd.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("%w: init zstd decoder: %w", ErrInvalidFormat, err)
	}
	defer dec.Close()

	cr := &codecReader{br: bufio.NewReader(dec)}
	var hdr [5]byte
	cr.full(hdr[:], "header")
	if cr.err != nil {
		return nil, cr.err
	}
	if string(hdr[:4]) != bundleMagic {
		return nil, fmt.Errorf("%w: magic mismatch", ErrInvalidFormat)
	}
	if hdr[4] != bundleCodecVersion {
		return nil, fmt.Errorf("%w: unsupported codec version %d", ErrInvalidFormat, hdr[4])
	}

	diskSize := cr.varint("disk size")
	if cr.err != nil {
		return nil, cr.err
	}
	if diskSize <= 0 {
		return nil, fmt.Errorf("%w: invalid disk size %d", ErrInvalidFormat, diskSize)
	}

	blockSize64 := cr.uvarint("block size")
	if cr.err != nil {
		return nil, cr.err
	}
	if blockSize64 != BlockSize {
		return nil, fmt.Errorf("%w: invalid block size %d", ErrInvalidFormat, blockSize64)
	}

	metaBlocks := readMetaBlocks(cr, blockSize64)
	if cr.err != nil {
		return nil, cr.err
	}

	dataRuns := readDataRuns(cr)
	if cr.err != nil {
		return nil, cr.err
	}

	return &Bundle{
		DiskSizeBytes: diskSize,
		BlockSize:     uint32(blockSize64),
		MetaBlocks:    metaBlocks,
		DataRuns:      dataRuns,
	}, nil
}

func readMetaBlocks(cr *codecReader, blockSize uint64) []MetaBlock {
	count := cr.count("meta block count")
	if cr.err != nil {
		return nil
	}
	out := make([]MetaBlock, count)
	for i := range count {
		lba := cr.uvarint("meta block lba")
		if cr.err != nil {
			return nil
		}
		data := make([]byte, blockSize)
		cr.full(data, "meta block data")
		if cr.err != nil {
			return nil
		}
		out[i] = MetaBlock{LBA: lba, Data: data}
	}
	return out
}

func readDataRuns(cr *codecReader) []DataRun {
	count := cr.count("data run count")
	if cr.err != nil {
		return nil
	}
	out := make([]DataRun, count)
	for i := range count {
		startLBA := cr.uvarint("data run lba")
		blockCount := cr.uvarint("data run block count")
		ext := cr.fileExtent()
		validBytes := cr.uvarint("data run valid bytes")
		blkOff := cr.uvarint("data run block offset")
		if cr.err != nil {
			return nil
		}
		if blkOff >= BlockSize {
			cr.fail(fmt.Errorf("%w: invalid data run block offset %d", ErrInvalidFormat, blkOff))
			return nil
		}
		out[i] = DataRun{
			StartLBA:    startLBA,
			BlockCount:  blockCount,
			Extent:      ext,
			ValidBytes:  validBytes,
			BlockOffset: uint32(blkOff),
		}
	}
	return out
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

func (w *codecWriter) raw(b []byte) {
	w.buf = append(w.buf, b...)
}

func (w *codecWriter) string(s string) {
	w.uvarint(uint64(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *codecWriter) fileExtent(ext FileExtent) {
	w.varint(ext.FileOffset)
	w.varint(ext.Length)
	w.string(string(ext.Key))
	w.varint(ext.ObjectOffset)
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

func (r *codecReader) fileExtent() FileExtent {
	fileOff := r.varint("extent file offset")
	length := r.varint("extent length")
	key := r.string("extent object key")
	objOff := r.varint("extent object offset")
	if r.err != nil {
		return FileExtent{}
	}
	return FileExtent{
		FileOffset:   fileOff,
		Length:       length,
		Key:          objectstore.ObjectKey(key),
		ObjectOffset: objOff,
	}
}
