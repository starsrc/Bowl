package ext4meta

import (
	"fmt"
	"io"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

func EncodeRawTree(inodes []fstree.ExportedInode) ([]byte, int64, error) {
	return encodeFrame(rawTreeMagic, codecVersionV1, 2, func(w *codecWriter) error {
		w.uvarint(uint64(len(inodes)))
		for i := range inodes {
			writeExportedInode(w, &inodes[i])
		}
		return nil
	})
}

func DecodeRawTree(r io.Reader) ([]fstree.ExportedInode, error) {
	var out []fstree.ExportedInode
	err := decodeFrame(r, rawTreeMagic, codecVersionV1, codecVersionV1, func(cr *codecReader, _ uint8) error {
		count := cr.count("inode count")
		if cr.err != nil {
			return cr.err
		}
		out = make([]fstree.ExportedInode, count)
		for i := range count {
			out[i] = readExportedInode(cr)
			if cr.err != nil {
				return cr.err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func manifestEncodeVersion(m *BaseManifest) uint8 {
	if m != nil && m.FormatVersion == ManifestFormatV1 {
		return codecVersionV1
	}
	return codecVersionV2
}

func EncodeBundle(bundle *Bundle) ([]byte, int64, error) {
	if bundle == nil {
		return nil, 0, fmt.Errorf("%w: nil bundle", ErrInvalidFormat)
	}
	version := manifestEncodeVersion(&bundle.BaseManifest)
	return encodeFrame(bundleMagic, version, 4, func(w *codecWriter) error {
		w.varint(bundle.DiskSizeBytes)
		w.uvarint(uint64(bundle.BlockSize))

		w.uvarint(uint64(len(bundle.MetaBlocks)))
		for _, mb := range bundle.MetaBlocks {
			if len(mb.Data) != int(bundle.BlockSize) {
				return fmt.Errorf("%w: meta block %d length %d != block size %d", ErrInvalidFormat, mb.LBA, len(mb.Data), bundle.BlockSize)
			}
			w.uvarint(mb.LBA)
			w.raw(mb.Data)
		}

		w.uvarint(uint64(len(bundle.DataRuns)))
		for _, dr := range bundle.DataRuns {
			w.uvarint(dr.StartLBA)
			w.uvarint(dr.BlockCount)
			w.fileExtent(dr.Extent)
			w.uvarint(dr.ValidBytes)
			w.uvarint(uint64(dr.BlockOffset))
		}

		writeBaseManifest(w, &bundle.BaseManifest, version)
		return nil
	})
}

func DecodeBundle(r io.Reader) (*Bundle, error) {
	var bundle *Bundle
	err := decodeFrame(r, bundleMagic, codecVersionV1, codecVersionV2, func(cr *codecReader, version uint8) error {
		diskSize := cr.varint("disk size")
		if cr.err != nil {
			return cr.err
		}
		if diskSize <= 0 {
			return fmt.Errorf("%w: invalid disk size %d", ErrInvalidFormat, diskSize)
		}

		blockSize64 := cr.uvarint("block size")
		if cr.err != nil {
			return cr.err
		}
		if blockSize64 != BlockSize {
			return fmt.Errorf("%w: invalid block size %d", ErrInvalidFormat, blockSize64)
		}

		metaBlocks := readMetaBlocks(cr, blockSize64)
		if cr.err != nil {
			return cr.err
		}

		dataRuns := readDataRuns(cr)
		if cr.err != nil {
			return cr.err
		}

		baseManifest := readBaseManifest(cr, version)
		if cr.err != nil {
			return cr.err
		}

		bundle = &Bundle{
			DiskSizeBytes: diskSize,
			BlockSize:     uint32(blockSize64),
			MetaBlocks:    metaBlocks,
			DataRuns:      dataRuns,
			BaseManifest:  baseManifest,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return bundle, nil
}

func EncodeBaseManifest(m *BaseManifest) ([]byte, int64, error) {
	if m == nil {
		return nil, 0, fmt.Errorf("%w: nil base manifest", ErrInvalidFormat)
	}
	version := manifestEncodeVersion(m)
	return encodeFrame(baseManifestMagic, version, 4, func(w *codecWriter) error {
		writeBaseManifest(w, m, version)
		return nil
	})
}

func DecodeBaseManifest(r io.Reader) (*BaseManifest, error) {
	var m BaseManifest
	err := decodeFrame(r, baseManifestMagic, codecVersionV1, codecVersionV2, func(cr *codecReader, version uint8) error {
		m = readBaseManifest(cr, version)
		return cr.err
	})
	if err != nil {
		return nil, err
	}
	return &m, nil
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

func writeBaseManifest(w *codecWriter, m *BaseManifest, version uint8) {
	w.uvarint(uint64(len(m.Entries)))
	for i := range m.Entries {
		e := &m.Entries[i]
		w.uvarint(uint64(e.Ext4Ino))
		w.uvarint(uint64(e.TreeIno))
		w.attr(e.Attr)
		w.string(e.SymlinkTarget)
		w.xattrs(e.Xattrs)
		w.extentLeaves(e.Ext4Leaves)
		if version >= codecVersionV2 {
			w.metaLBAs(e.MetaLBAs)
		}
		w.dirEntries(e.Entries)
	}
}

func readBaseManifest(cr *codecReader, version uint8) BaseManifest {
	count := cr.count("manifest entry count")
	if cr.err != nil {
		return BaseManifest{}
	}
	entries := make([]ManifestEntry, count)
	for i := range count {
		ext4Ino := cr.uvarint("manifest ext4 ino")
		layerIno := cr.uvarint("manifest layer ino")
		attr := cr.attr()
		symlinkTarget := cr.string("manifest symlink target")
		xattrs := cr.xattrs()
		ext4Leaves := cr.extentLeaves()
		var metaLBAs []uint64
		if version >= codecVersionV2 {
			metaLBAs = cr.metaLBAs()
		}
		dirEntries := cr.dirEntries(attr.Kind == fstree.KindDir)
		if cr.err != nil {
			return BaseManifest{}
		}
		entries[i] = ManifestEntry{
			Ext4Ino:       uint32(ext4Ino),
			TreeIno:      fstree.Ino(layerIno),
			Attr:          attr,
			SymlinkTarget: symlinkTarget,
			Xattrs:        xattrs,
			Ext4Leaves:    ext4Leaves,
			MetaLBAs:      metaLBAs,
			Entries:       dirEntries,
		}
	}
	return BaseManifest{
		FormatVersion: version,
		Entries:       entries,
	}
}

func writeExportedInode(w *codecWriter, ino *fstree.ExportedInode) {
	w.attr(ino.Attr)
	w.uvarint(uint64(ino.ParentIno))
	w.string(ino.SymlinkTarget)
	w.xattrs(ino.Xattrs)
	w.fileExtents(ino.Extents)
	w.dirEntries(ino.Entries)
}

func readExportedInode(cr *codecReader) fstree.ExportedInode {
	attr := cr.attr()
	parentIno := cr.uvarint("parent ino")
	symlinkTarget := cr.string("symlink target")
	xattrs := cr.xattrs()
	extents := cr.fileExtents(attr.Kind == fstree.KindRegular)
	entries := cr.dirEntries(attr.Kind == fstree.KindDir)
	if cr.err != nil {
		return fstree.ExportedInode{}
	}
	return fstree.ExportedInode{
		Attr:          attr,
		ParentIno:     fstree.Ino(parentIno),
		SymlinkTarget: symlinkTarget,
		Xattrs:        xattrs,
		Extents:       extents,
		Entries:       entries,
	}
}
