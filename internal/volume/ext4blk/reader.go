package ext4blk

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const (
	maxLogBlockSize   = 6
	minBlockSize      = 1024
	blockPtrSize      = 4
	directBlockCount  = 12
	singleIndirectOff = 48
	doubleIndirectOff = 52
	tripleIndirectOff = 56
)

type ParsedDirEntry struct {
	Name    string
	Ext4Ino uint32
	Kind    fstree.Kind
}

type ParsedInode struct {
	Ext4Ino       uint32
	Kind          fstree.Kind
	Mode          uint32
	UID           uint32
	GID           uint32
	Nlink         uint32
	Size          int64
	Rdev          uint64
	Atime         time.Time
	Mtime         time.Time
	Ctime         time.Time
	SymlinkTarget string
	Xattrs        map[string][]byte
	Leaves        []ext4meta.ExtentLeaf
	MetaLBAs      []uint64
	Entries       []ParsedDirEntry
	Paths         []string
}

type ParsedFS struct {
	reader    io.ReaderAt
	blockSize uint64
	ByExt4Ino map[uint32]*ParsedInode
	ByPath    map[string]*ParsedInode
	Root      *ParsedInode
}

type fsReader struct {
	r              io.ReaderAt
	inodesCount    uint32
	inodesPerGroup uint32
	blockSize      uint64
	inodeSize      int
	inodeTables    []uint64
	inodeBuf       []byte
}

type dirQueueItem struct {
	ino  *ParsedInode
	path string
}

func ReadFS(r io.ReaderAt) (*ParsedFS, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: reader must not be nil", ErrInvalidInput)
	}
	er, err := openFSReader(r)
	if err != nil {
		return nil, err
	}

	parsed := &ParsedFS{
		reader:    r,
		blockSize: er.blockSize,
		ByExt4Ino: make(map[uint32]*ParsedInode),
		ByPath:    make(map[string]*ParsedInode),
	}

	rootIno, err := er.readInode(ext4meta.RootIno)
	if err != nil {
		return nil, err
	}
	if rootIno.Kind != fstree.KindDir {
		return nil, fmt.Errorf("%w: root inode is not a directory", ErrInvalidFormat)
	}

	parsed.Root = rootIno
	parsed.ByExt4Ino[ext4meta.RootIno] = rootIno
	parsed.ByPath["/"] = rootIno
	rootIno.Paths = []string{"/"}

	visitedDirs := map[uint32]bool{ext4meta.RootIno: true}
	queue := []dirQueueItem{{ino: rootIno, path: "/"}}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]

		nextDirs, err := er.populateDir(parsed, cur.ino, cur.path, visitedDirs)
		if err != nil {
			return nil, err
		}
		queue = append(queue, nextDirs...)
	}

	for _, ino := range parsed.ByExt4Ino {
		slices.Sort(ino.Paths)
	}
	return parsed, nil
}

func (er *fsReader) populateDir(
	parsed *ParsedFS,
	dir *ParsedInode,
	dirPath string,
	visitedDirs map[uint32]bool,
) ([]dirQueueItem, error) {
	rawEntries, err := er.readDirEntries(dir)
	if err != nil {
		return nil, err
	}

	entries := make([]ParsedDirEntry, 0, len(rawEntries))
	seenNames := make(map[string]bool, len(rawEntries))
	var nextDirs []dirQueueItem

	for _, rawEntry := range rawEntries {
		if rawEntry.Name == "." || rawEntry.Name == ".." {
			continue
		}
		if err := validateEntryName(rawEntry.Name); err != nil {
			return nil, err
		}
		if seenNames[rawEntry.Name] {
			continue
		}
		seenNames[rawEntry.Name] = true

		child, ok := parsed.ByExt4Ino[rawEntry.Inode]
		if !ok {
			child, err = er.readInode(rawEntry.Inode)
			if err != nil {
				return nil, err
			}
			parsed.ByExt4Ino[rawEntry.Inode] = child
		}

		childPath := "/" + rawEntry.Name
		if dirPath != "/" {
			childPath = dirPath + "/" + rawEntry.Name
		}
		child.Paths = append(child.Paths, childPath)
		parsed.ByPath[childPath] = child
		entries = append(entries, ParsedDirEntry{
			Name:    rawEntry.Name,
			Ext4Ino: child.Ext4Ino,
			Kind:    child.Kind,
		})

		if child.Kind == fstree.KindDir && !visitedDirs[child.Ext4Ino] {
			visitedDirs[child.Ext4Ino] = true
			nextDirs = append(nextDirs, dirQueueItem{ino: child, path: childPath})
		}
	}

	slices.SortFunc(entries, func(a, b ParsedDirEntry) int {
		return cmp.Compare(a.Name, b.Name)
	})
	dir.Entries = entries
	return nextDirs, nil
}

func (fs *ParsedFS) BlockSize() uint64 {
	return fs.blockSize
}

func (fs *ParsedFS) OpenFile(ino *ParsedInode) io.Reader {
	if ino == nil {
		return fs.OpenFileRange(nil, 0, 0)
	}
	return fs.OpenFileRange(ino, 0, ino.Size)
}

func (fs *ParsedFS) OpenFileRange(ino *ParsedInode, off, size int64) io.Reader {
	if ino == nil || ino.Size <= 0 || size <= 0 {
		return &inodeReader{
			r:         fs.reader,
			blockSize: fs.blockSize,
		}
	}
	if off < 0 {
		off = 0
	}
	if off >= ino.Size {
		return &inodeReader{
			r:         fs.reader,
			blockSize: fs.blockSize,
			leaves:    ino.Leaves,
			off:       ino.Size,
			end:       ino.Size,
		}
	}
	end := ino.Size
	if size < ino.Size-off {
		end = off + size
	}
	return &inodeReader{
		r:         fs.reader,
		blockSize: fs.blockSize,
		leaves:    ino.Leaves,
		off:       off,
		end:       end,
	}
}

func (fs *ParsedFS) ReadFile(ino *ParsedInode) ([]byte, error) {
	if ino == nil {
		return nil, fmt.Errorf("%w: inode must not be nil", ErrInvalidInput)
	}
	if ino.Size == 0 {
		return nil, nil
	}
	out := make([]byte, ino.Size)
	if _, err := io.ReadFull(fs.OpenFile(ino), out); err != nil {
		return nil, err
	}
	return out, nil
}

func openFSReader(r io.ReaderAt) (*fsReader, error) {
	sbBuf := make([]byte, ext4meta.SuperblockSize)
	if err := readExactAt(r, sbBuf, ext4meta.SuperblockOffset); err != nil {
		return nil, fmt.Errorf("%w: read superblock: %w", ErrInvalidFormat, err)
	}
	sb, err := ext4meta.DecodeSuperblock(sbBuf)
	if err != nil {
		return nil, fmt.Errorf("%w: decode superblock: %w", ErrInvalidFormat, err)
	}
	if sb.LogBlockSize > maxLogBlockSize {
		return nil, fmt.Errorf("%w: unsupported log block size %d", ErrInvalidFormat, sb.LogBlockSize)
	}
	blockSize := uint64(minBlockSize) << sb.LogBlockSize
	if sb.BlocksPerGroup == 0 || sb.InodesPerGroup == 0 || sb.BlocksCount == 0 || sb.InodesCount == 0 {
		return nil, fmt.Errorf("%w: invalid superblock geometry", ErrInvalidFormat)
	}

	inodeSize := int(sb.InodeSize)
	if inodeSize == 0 {
		inodeSize = ext4meta.GoodOldInodeSize
	}
	if inodeSize < ext4meta.GoodOldInodeSize || uint64(inodeSize) > blockSize {
		return nil, fmt.Errorf("%w: invalid inode size %d", ErrInvalidFormat, inodeSize)
	}

	descSize := max(int(sb.DescSize), ext4meta.GroupDescSize)
	numGroups := divCeil(uint64(sb.BlocksCount), uint64(sb.BlocksPerGroup))
	gdtBlock := uint64(sb.FirstDataBlock) + 1
	gdtBuf := make([]byte, numGroups*uint64(descSize))
	if err := readExactAt(r, gdtBuf, int64(gdtBlock*blockSize)); err != nil {
		return nil, fmt.Errorf("%w: read group descriptor table: %w", ErrInvalidFormat, err)
	}

	inodeTables := make([]uint64, numGroups)
	gdLen := ext4meta.GroupDescSize
	if (sb.FeatureIncompat&ext4meta.FeatureIncompat64Bit) != 0 && descSize >= ext4meta.GroupDesc64Size {
		gdLen = ext4meta.GroupDesc64Size
	}
	for g := range numGroups {
		off := int(g) * descSize
		gd, err := ext4meta.DecodeGroupDesc(gdtBuf[off : off+gdLen])
		if err != nil {
			return nil, fmt.Errorf("%w: decode group descriptor %d: %w", ErrInvalidFormat, g, err)
		}
		inodeTables[g] = gd.InodeTable()
	}

	return &fsReader{
		r:              r,
		inodesCount:    sb.InodesCount,
		inodesPerGroup: sb.InodesPerGroup,
		blockSize:      blockSize,
		inodeSize:      inodeSize,
		inodeTables:    inodeTables,
		inodeBuf:       make([]byte, inodeSize),
	}, nil
}

func (er *fsReader) readRawInode(ext4Ino uint32) (ext4meta.RawInode, error) {
	if ext4Ino == 0 || ext4Ino > er.inodesCount {
		return ext4meta.RawInode{}, fmt.Errorf("%w: inode %d out of range", ErrInvalidFormat, ext4Ino)
	}
	group := (ext4Ino - 1) / er.inodesPerGroup
	local := (ext4Ino - 1) % er.inodesPerGroup
	if int(group) >= len(er.inodeTables) {
		return ext4meta.RawInode{}, fmt.Errorf("%w: inode %d group %d out of range", ErrInvalidFormat, ext4Ino, group)
	}

	inodeOff := int64(er.inodeTables[group]*er.blockSize) + int64(local)*int64(er.inodeSize)
	if err := readExactAt(er.r, er.inodeBuf, inodeOff); err != nil {
		return ext4meta.RawInode{}, fmt.Errorf("%w: read inode %d: %w", ErrInvalidFormat, ext4Ino, err)
	}
	raw, err := ext4meta.DecodeInode(er.inodeBuf)
	if err != nil {
		return ext4meta.RawInode{}, fmt.Errorf("%w: decode inode %d: %w", ErrInvalidFormat, ext4Ino, err)
	}
	return raw, nil
}

func (er *fsReader) readInode(ext4Ino uint32) (*ParsedInode, error) {
	raw, err := er.readRawInode(ext4Ino)
	if err != nil {
		return nil, err
	}
	return er.decodeParsedInode(ext4Ino, raw)
}

func (er *fsReader) decodeParsedInode(ext4Ino uint32, raw ext4meta.RawInode) (*ParsedInode, error) {
	kind := ext4meta.ModeToLayerKind(raw.Mode)
	if kind == 0 {
		return nil, fmt.Errorf("%w: inode %d has unsupported mode 0x%04x", ErrInvalidFormat, ext4Ino, raw.Mode)
	}

	xattrs, err := er.readXattrs(raw)
	if err != nil {
		return nil, err
	}

	var metaLBAs []uint64
	if raw.FileACLLo != 0 {
		metaLBAs = append(metaLBAs, uint64(raw.FileACLLo))
	}

	ino := &ParsedInode{
		Ext4Ino: ext4Ino,
		Kind:    kind,
		Mode:    uint32(raw.Mode & ext4meta.ModePermMask),
		UID:     raw.UID,
		GID:     raw.GID,
		Nlink:   uint32(raw.LinksCount),
		Size:    int64(raw.Size),
		Atime:   raw.Atime,
		Mtime:   raw.Mtime,
		Ctime:   raw.Ctime,
		Xattrs:  xattrs,
	}

	switch kind {
	case fstree.KindRegular, fstree.KindDir:
		leaves, dataMetaLBAs, err := er.readDataMapping(raw)
		if err != nil {
			return nil, err
		}
		ino.Leaves = leaves
		metaLBAs = append(metaLBAs, dataMetaLBAs...)
	case fstree.KindSymlink:
		target, leaves, symMetaLBAs, err := er.readSymlinkTarget(raw)
		if err != nil {
			return nil, err
		}
		if err := validateSymlinkTarget(target); err != nil {
			return nil, err
		}
		ino.SymlinkTarget = target
		ino.Leaves = leaves
		metaLBAs = append(metaLBAs, symMetaLBAs...)
	case fstree.KindChar, fstree.KindBlock:
		ino.Rdev = ext4meta.DecodeRdev(raw.Block)
	}

	if len(metaLBAs) > 1 {
		slices.Sort(metaLBAs)
		metaLBAs = slices.Compact(metaLBAs)
	}
	ino.MetaLBAs = metaLBAs

	return ino, nil
}

func (er *fsReader) readXattrs(raw ext4meta.RawInode) (map[string][]byte, error) {
	inlineMap, err := ext4meta.ParseInlineXattrs(raw.InlineBody)
	if err != nil {
		return nil, fmt.Errorf("%w: parse inline xattr: %w", ErrInvalidFormat, err)
	}
	var extMap map[string][]byte
	if raw.FileACLLo != 0 {
		blk := make([]byte, er.blockSize)
		if err := readExactAt(er.r, blk, int64(uint64(raw.FileACLLo)*er.blockSize)); err != nil {
			return nil, fmt.Errorf("%w: read external xattr block %d: %w", ErrInvalidFormat, raw.FileACLLo, err)
		}
		extMap, err = ext4meta.ParseExternalXattrBlock(blk)
		if err != nil {
			return nil, fmt.Errorf("%w: parse external xattr: %w", ErrInvalidFormat, err)
		}
	}
	if len(inlineMap) == 0 && len(extMap) == 0 {
		return nil, nil
	}
	merged := make(map[string][]byte, len(inlineMap)+len(extMap))
	for _, src := range [2]map[string][]byte{extMap, inlineMap} {
		for k, v := range src {
			if err := fstree.ValidateXattrName(k); err != nil {
				return nil, fmt.Errorf("%w: xattr %q: %w", ErrInvalidInput, k, err)
			}
			merged[k] = v
		}
	}
	return merged, nil
}

func (er *fsReader) readDataMapping(raw ext4meta.RawInode) ([]ext4meta.ExtentLeaf, []uint64, error) {
	if (raw.Flags & ext4meta.InodeFlagExtents) != 0 {
		return er.readExtentTree(raw.Block[:])
	}
	return er.readIndirectBlocks(raw)
}

func (er *fsReader) readExtentTree(rootBuf []byte) ([]ext4meta.ExtentLeaf, []uint64, error) {
	leaves, metaLBAs, err := er.walkExtentNode(rootBuf, 0, false, nil, nil)
	if err != nil {
		return nil, nil, err
	}
	slices.SortFunc(leaves, func(a, b ext4meta.ExtentLeaf) int {
		return cmp.Compare(a.LogicalBlock, b.LogicalBlock)
	})
	return leaves, metaLBAs, nil
}

func (er *fsReader) walkExtentNode(
	buf []byte,
	expectedDepth int,
	checkDepth bool,
	leaves []ext4meta.ExtentLeaf,
	metaLBAs []uint64,
) ([]ext4meta.ExtentLeaf, []uint64, error) {
	hdr, err := ext4meta.DecodeExtentHeader(buf)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: decode extent header: %w", ErrInvalidFormat, err)
	}
	if hdr.Depth > ext4meta.ExtentMaxDepth {
		return nil, nil, fmt.Errorf("%w: extent depth %d exceeds max %d", ErrInvalidFormat, hdr.Depth, ext4meta.ExtentMaxDepth)
	}
	if checkDepth && int(hdr.Depth) != expectedDepth {
		return nil, nil, fmt.Errorf("%w: extent depth %d != expected %d", ErrInvalidFormat, hdr.Depth, expectedDepth)
	}
	if hdr.Entries > hdr.Max {
		return nil, nil, fmt.Errorf("%w: extent entries %d > max %d", ErrInvalidFormat, hdr.Entries, hdr.Max)
	}
	needed := ext4meta.ExtentHeaderSize + int(hdr.Entries)*ext4meta.ExtentEntrySize
	if needed > len(buf) {
		return nil, nil, fmt.Errorf("%w: extent entries overflow buffer", ErrInvalidFormat)
	}

	if hdr.Depth == 0 {
		for i := range int(hdr.Entries) {
			off := ext4meta.ExtentHeaderSize + i*ext4meta.ExtentEntrySize
			leaf, err := ext4meta.DecodeExtentLeaf(buf[off : off+ext4meta.ExtentEntrySize])
			if err != nil {
				return nil, nil, fmt.Errorf("%w: decode extent leaf %d: %w", ErrInvalidFormat, i, err)
			}
			if leaf.Length > 0 {
				leaves = append(leaves, leaf)
			}
		}
		return leaves, metaLBAs, nil
	}

	childBuf := make([]byte, er.blockSize)
	for i := range int(hdr.Entries) {
		off := ext4meta.ExtentHeaderSize + i*ext4meta.ExtentEntrySize
		idx, err := ext4meta.DecodeExtentIndex(buf[off : off+ext4meta.ExtentEntrySize])
		if err != nil {
			return nil, nil, fmt.Errorf("%w: decode extent index %d: %w", ErrInvalidFormat, i, err)
		}
		metaLBAs = append(metaLBAs, idx.LeafBlock)
		if err := readExactAt(er.r, childBuf, int64(idx.LeafBlock*er.blockSize)); err != nil {
			return nil, nil, fmt.Errorf("%w: read extent block %d: %w", ErrInvalidFormat, idx.LeafBlock, err)
		}
		leaves, metaLBAs, err = er.walkExtentNode(childBuf, int(hdr.Depth)-1, true, leaves, metaLBAs)
		if err != nil {
			return nil, nil, err
		}
	}
	return leaves, metaLBAs, nil
}

type indirectBlockCollector struct {
	er           *fsReader
	totalBlocks  uint64
	ptrsPerBlock uint64
	curLogical   uint64
	leaves       []ext4meta.ExtentLeaf
	metaLBAs     []uint64
	levelBufs    [3][]byte
}

func (c *indirectBlockCollector) appendBlock(logicalBlock uint32, physBlock uint64) {
	if physBlock == 0 {
		return
	}
	if n := len(c.leaves); n > 0 {
		prev := &c.leaves[n-1]
		if !prev.Unwritten &&
			uint64(prev.LogicalBlock)+uint64(prev.Length) == uint64(logicalBlock) &&
			prev.PhysicalBlock+uint64(prev.Length) == physBlock &&
			uint32(prev.Length) < ext4meta.ExtentMaxInitLen {
			prev.Length++
			return
		}
	}
	c.leaves = append(c.leaves, ext4meta.ExtentLeaf{
		LogicalBlock:  logicalBlock,
		Length:        1,
		PhysicalBlock: physBlock,
	})
}

func (c *indirectBlockCollector) walk(blockNum uint64, depth int) error {
	if c.curLogical >= c.totalBlocks {
		return nil
	}
	if blockNum == 0 {
		skip := uint64(1)
		for range depth {
			skip *= c.ptrsPerBlock
		}
		c.curLogical += skip
		return nil
	}
	c.metaLBAs = append(c.metaLBAs, blockNum)
	buf := c.levelBufs[depth-1]
	if buf == nil {
		buf = make([]byte, c.er.blockSize)
		c.levelBufs[depth-1] = buf
	}
	if err := readExactAt(c.er.r, buf, int64(blockNum*c.er.blockSize)); err != nil {
		return fmt.Errorf("%w: read indirect block %d: %w", ErrInvalidFormat, blockNum, err)
	}
	for i := range c.ptrsPerBlock {
		if c.curLogical >= c.totalBlocks {
			return nil
		}
		entry := uint64(binary.LittleEndian.Uint32(buf[i*blockPtrSize : (i+1)*blockPtrSize]))
		if depth == 1 {
			c.appendBlock(uint32(c.curLogical), entry)
			c.curLogical++
			continue
		}
		if err := c.walk(entry, depth-1); err != nil {
			return err
		}
	}
	return nil
}

func (er *fsReader) readIndirectBlocks(raw ext4meta.RawInode) ([]ext4meta.ExtentLeaf, []uint64, error) {
	if raw.Size == 0 {
		return nil, nil, nil
	}
	c := &indirectBlockCollector{
		er:           er,
		totalBlocks:  divCeil(raw.Size, er.blockSize),
		ptrsPerBlock: er.blockSize / blockPtrSize,
	}

	for i := range directBlockCount {
		if c.curLogical >= c.totalBlocks {
			return c.leaves, c.metaLBAs, nil
		}
		physBlock := uint64(binary.LittleEndian.Uint32(raw.Block[i*blockPtrSize : (i+1)*blockPtrSize]))
		c.appendBlock(uint32(c.curLogical), physBlock)
		c.curLogical++
	}

	indirects := [3]struct {
		off   int
		depth int
	}{
		{off: singleIndirectOff, depth: 1},
		{off: doubleIndirectOff, depth: 2},
		{off: tripleIndirectOff, depth: 3},
	}
	for _, ind := range indirects {
		blockNum := uint64(binary.LittleEndian.Uint32(raw.Block[ind.off : ind.off+blockPtrSize]))
		if err := c.walk(blockNum, ind.depth); err != nil {
			return nil, nil, err
		}
	}
	return c.leaves, c.metaLBAs, nil
}

func (er *fsReader) readSymlinkTarget(raw ext4meta.RawInode) (string, []ext4meta.ExtentLeaf, []uint64, error) {
	if raw.Size == 0 {
		return "", nil, nil, nil
	}
	if (raw.Flags&ext4meta.InodeFlagExtents) == 0 && raw.Blocks512 == 0 && raw.Size <= ext4meta.FastSymlinkMaxLen {
		return string(raw.Block[:raw.Size]), nil, nil, nil
	}
	leaves, metaLBAs, err := er.readDataMapping(raw)
	if err != nil {
		return "", nil, nil, err
	}
	buf := make([]byte, raw.Size)
	ir := &inodeReader{
		r:         er.r,
		blockSize: er.blockSize,
		leaves:    leaves,
		end:       int64(raw.Size),
	}
	if _, err := io.ReadFull(ir, buf); err != nil {
		return "", nil, nil, fmt.Errorf("%w: read symlink target: %w", ErrInvalidFormat, err)
	}
	return string(buf), leaves, metaLBAs, nil
}

func (er *fsReader) readDirEntries(dir *ParsedInode) ([]ext4meta.RawDirEntry, error) {
	if dir.Size <= 0 {
		return nil, nil
	}
	numBlocks := divCeil(uint64(dir.Size), er.blockSize)
	var all []ext4meta.RawDirEntry
	blkBuf := make([]byte, er.blockSize)
	for logicalBlock := range numBlocks {
		leaf, found := findExtentLeaf(dir.Leaves, uint32(logicalBlock))
		if !found || leaf.Unwritten {
			continue
		}
		physLBA := leaf.PhysicalBlock + uint64(uint32(logicalBlock)-leaf.LogicalBlock)
		if err := readExactAt(er.r, blkBuf, int64(physLBA*er.blockSize)); err != nil {
			return nil, fmt.Errorf("%w: read dir block %d: %w", ErrInvalidFormat, physLBA, err)
		}
		entries, err := ext4meta.ParseDirBlock(blkBuf)
		if err != nil {
			return nil, fmt.Errorf("%w: parse dir inode %d block %d: %w", ErrInvalidFormat, dir.Ext4Ino, logicalBlock, err)
		}
		all = append(all, entries...)
	}
	return all, nil
}

type inodeReader struct {
	r         io.ReaderAt
	blockSize uint64
	leaves    []ext4meta.ExtentLeaf
	off       int64
	end       int64
}

func (ir *inodeReader) Read(p []byte) (int, error) {
	if ir.off >= ir.end {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	rem := ir.end - ir.off
	if int64(len(p)) > rem {
		p = p[:rem]
	}

	blockSize := int64(ir.blockSize)
	done := 0
	for done < len(p) {
		curOff := ir.off + int64(done)
		logicalBlock := uint32(curOff / blockSize)
		inBlkOff := curOff % blockSize
		take := min(int64(len(p)-done), blockSize-inBlkOff)
		dst := p[done : done+int(take)]

		leaf, found := findExtentLeaf(ir.leaves, logicalBlock)
		if !found || leaf.Unwritten {
			clear(dst)
			done += int(take)
			continue
		}
		physLBA := leaf.PhysicalBlock + uint64(logicalBlock-leaf.LogicalBlock)
		if err := readExactAt(ir.r, dst, int64(physLBA*ir.blockSize)+inBlkOff); err != nil {
			ir.off += int64(done)
			return done, err
		}
		done += int(take)
	}
	ir.off += int64(done)
	if ir.off >= ir.end {
		return done, io.EOF
	}
	return done, nil
}

func findExtentLeaf(leaves []ext4meta.ExtentLeaf, logicalBlock uint32) (ext4meta.ExtentLeaf, bool) {
	target := uint64(logicalBlock)
	i, ok := slices.BinarySearchFunc(leaves, target, func(leaf ext4meta.ExtentLeaf, blk uint64) int {
		start := uint64(leaf.LogicalBlock)
		end := start + uint64(leaf.Length)
		if blk < start {
			return 1
		}
		if blk >= end {
			return -1
		}
		return 0
	})
	if !ok {
		return ext4meta.ExtentLeaf{}, false
	}
	return leaves[i], true
}

func divCeil(n, d uint64) uint64 {
	q := n / d
	if n%d != 0 {
		q++
	}
	return q
}

func readExactAt(r io.ReaderAt, dst []byte, off int64) error {
	n, err := r.ReadAt(dst, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if n < len(dst) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func validateEntryName(name string) error {
	if err := fstree.ValidateEntryName(name); err != nil {
		return fmt.Errorf("%w: entry name %q: %w", ErrInvalidInput, name, err)
	}
	return nil
}

func validateSymlinkTarget(target string) error {
	if !utf8.ValidString(target) {
		return fmt.Errorf("%w: symlink target is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(target, 0) >= 0 {
		return fmt.Errorf("%w: symlink target contains NUL byte", ErrInvalidInput)
	}
	return nil
}
