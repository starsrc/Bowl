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
)

var zstdEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
})

func EncodeBundle(bundle *Bundle) ([]byte, error) {
	buf := make([]byte, 0, 256)
	buf = append(buf, bundleMagic...)
	buf = append(buf, bundleCodecVersion)
	buf = binary.AppendVarint(buf, bundle.DiskSizeBytes)
	buf = binary.AppendUvarint(buf, uint64(bundle.BlockSize))

	buf = binary.AppendUvarint(buf, uint64(len(bundle.MetaBlocks)))
	for _, mb := range bundle.MetaBlocks {
		buf = binary.AppendUvarint(buf, mb.LBA)
		buf = append(buf, mb.Data...)
	}

	buf = binary.AppendUvarint(buf, uint64(len(bundle.DataRuns)))
	for _, dr := range bundle.DataRuns {
		buf = binary.AppendUvarint(buf, dr.StartLBA)
		buf = binary.AppendUvarint(buf, dr.BlockCount)
		buf = binary.AppendVarint(buf, dr.Extent.FileOffset)
		buf = binary.AppendVarint(buf, dr.Extent.Length)
		buf = binary.AppendUvarint(buf, uint64(len(dr.Extent.Key)))
		buf = append(buf, dr.Extent.Key...)
		buf = binary.AppendVarint(buf, dr.Extent.ObjectOffset)
		buf = binary.AppendUvarint(buf, dr.ValidBytes)
		buf = binary.AppendUvarint(buf, uint64(dr.BlockOffset))
	}

	enc, err := zstdEncoder()
	if err != nil {
		return nil, fmt.Errorf("ext4meta: init zstd encoder: %w", err)
	}
	return enc.EncodeAll(buf, make([]byte, 0, len(buf)/4)), nil
}

func DecodeBundle(r io.Reader) (*Bundle, error) {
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
	if string(hdr[:4]) != bundleMagic || hdr[4] != bundleCodecVersion {
		return nil, fmt.Errorf("%w: invalid bundle header", ErrInvalidFormat)
	}

	diskSize := cr.varint("disk size")
	blockSize64 := cr.uvarint("block size")
	if cr.err != nil {
		return nil, cr.err
	}
	if diskSize <= 0 || blockSize64 != BlockSize {
		return nil, fmt.Errorf("%w: invalid disk/block size (%d, %d)", ErrInvalidFormat, diskSize, blockSize64)
	}

	metaCount := cr.uvarint("meta block count")
	if cr.err != nil {
		return nil, cr.err
	}
	metaBlocks := make([]MetaBlock, metaCount)
	for i := range metaBlocks {
		lba := cr.uvarint("meta block lba")
		data := make([]byte, BlockSize)
		cr.full(data, "meta block data")
		if cr.err != nil {
			return nil, cr.err
		}
		metaBlocks[i] = MetaBlock{LBA: lba, Data: data}
	}

	runCount := cr.uvarint("data run count")
	if cr.err != nil {
		return nil, cr.err
	}
	dataRuns := make([]DataRun, runCount)
	for i := range dataRuns {
		startLBA := cr.uvarint("data run lba")
		blockCount := cr.uvarint("data run block count")
		fileOff := cr.varint("extent file offset")
		length := cr.varint("extent length")
		keyLen := cr.uvarint("extent key length")
		if cr.err != nil {
			return nil, cr.err
		}
		keyBuf := make([]byte, keyLen)
		cr.full(keyBuf, "extent object key")
		objOff := cr.varint("extent object offset")
		validBytes := cr.uvarint("data run valid bytes")
		blkOff := cr.uvarint("data run block offset")
		if cr.err != nil {
			return nil, cr.err
		}
		dataRuns[i] = DataRun{
			StartLBA:   startLBA,
			BlockCount: blockCount,
			Extent: FileExtent{
				FileOffset:   fileOff,
				Length:       length,
				Key:          objectstore.ObjectKey(keyBuf),
				ObjectOffset: objOff,
			},
			ValidBytes:  validBytes,
			BlockOffset: uint32(blkOff),
		}
	}

	return &Bundle{
		DiskSizeBytes: diskSize,
		BlockSize:     BlockSize,
		MetaBlocks:    metaBlocks,
		DataRuns:      dataRuns,
	}, nil
}

type codecReader struct {
	br  *bufio.Reader
	err error
}

func (r *codecReader) uvarint(field string) uint64 {
	if r.err != nil {
		return 0
	}
	v, err := binary.ReadUvarint(r.br)
	if err != nil {
		r.err = fmt.Errorf("%w: read %s: %w", ErrInvalidFormat, field, err)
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
		r.err = fmt.Errorf("%w: read %s: %w", ErrInvalidFormat, field, err)
		return 0
	}
	return v
}

func (r *codecReader) full(dst []byte, field string) {
	if r.err != nil {
		return
	}
	if _, err := io.ReadFull(r.br, dst); err != nil {
		r.err = fmt.Errorf("%w: read %s: %w", ErrInvalidFormat, field, err)
	}
}
