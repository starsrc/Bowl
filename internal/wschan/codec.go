package wschan

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/fsmodel"
)

const maxControlInodeListLen = 8192

func normalizeInodes(in []uint64) []uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make([]uint64, 0, len(in))
	for _, ino := range in {
		if ino != 0 {
			out = append(out, ino)
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Compact(out)
}

type binWriter struct {
	buf []byte
}

func newBinWriter(capHint int) binWriter {
	return binWriter{buf: make([]byte, 0, capHint)}
}

func (w *binWriter) boolVal(v bool) {
	if v {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

func (w *binWriter) u32(v uint32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, v)
}

func (w *binWriter) u64(v uint64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, v)
}

func (w *binWriter) i64(v int64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(v))
}

func (w *binWriter) uuidVal(id uuid.UUID) {
	w.buf = append(w.buf, id[:]...)
}

func (w *binWriter) bytes32(b []byte) {
	w.u32(uint32(len(b)))
	w.buf = append(w.buf, b...)
}

func (w *binWriter) str32(s string) {
	w.u32(uint32(len(s)))
	w.buf = append(w.buf, s...)
}

type binReader struct {
	raw []byte
	off int
}

func newBinReader(raw []byte) binReader {
	return binReader{raw: raw}
}

func (r *binReader) remaining() int {
	return len(r.raw) - r.off
}

func (r *binReader) u8() (uint8, error) {
	if r.remaining() < 1 {
		return 0, ErrProtocol
	}
	v := r.raw[r.off]
	r.off++
	return v, nil
}

func (r *binReader) boolVal() (bool, error) {
	v, err := r.u8()
	if err != nil {
		return false, err
	}
	switch v {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		return false, ErrProtocol
	}
}

func (r *binReader) u32() (uint32, error) {
	if r.remaining() < 4 {
		return 0, ErrProtocol
	}
	v := binary.BigEndian.Uint32(r.raw[r.off : r.off+4])
	r.off += 4
	return v, nil
}

func (r *binReader) u64() (uint64, error) {
	if r.remaining() < 8 {
		return 0, ErrProtocol
	}
	v := binary.BigEndian.Uint64(r.raw[r.off : r.off+8])
	r.off += 8
	return v, nil
}

func (r *binReader) i64() (int64, error) {
	v, err := r.u64()
	if err != nil {
		return 0, err
	}
	return int64(v), nil
}

func (r *binReader) uuidVal() (uuid.UUID, error) {
	if r.remaining() < 16 {
		return uuid.Nil, ErrProtocol
	}
	var id uuid.UUID
	copy(id[:], r.raw[r.off:r.off+16])
	r.off += 16
	return id, nil
}

func (r *binReader) bytes32Slice() ([]byte, error) {
	n, err := r.u32()
	if err != nil {
		return nil, err
	}
	if uint64(n) > uint64(r.remaining()) {
		return nil, ErrProtocol
	}
	out := r.raw[r.off : r.off+int(n)]
	r.off += int(n)
	return out, nil
}

func (r *binReader) bytes32Copy() ([]byte, error) {
	s, err := r.bytes32Slice()
	if err != nil {
		return nil, err
	}
	if len(s) == 0 {
		return nil, nil
	}
	return append([]byte(nil), s...), nil
}

func (r *binReader) str32() (string, error) {
	s, err := r.bytes32Slice()
	if err != nil {
		return "", err
	}
	return string(s), nil
}

type HelloResponse struct {
	MaxFramePayload  uint32
	MaxInFlightReqs  uint32
	MaxInFlightBytes uint32
	LeaseTTLNs       int64
}

func encodeHelloResp(v HelloResponse) []byte {
	w := newBinWriter(20)
	w.u32(v.MaxFramePayload)
	w.u32(v.MaxInFlightReqs)
	w.u32(v.MaxInFlightBytes)
	w.i64(v.LeaseTTLNs)
	return w.buf
}

func decodeHelloResp(raw []byte) (HelloResponse, error) {
	r := newBinReader(raw)
	maxFrame, err := r.u32()
	if err != nil {
		return HelloResponse{}, err
	}
	maxReqs, err := r.u32()
	if err != nil {
		return HelloResponse{}, err
	}
	maxBytes, err := r.u32()
	if err != nil {
		return HelloResponse{}, err
	}
	ttlNs, err := r.i64()
	if err != nil {
		return HelloResponse{}, err
	}
	if r.remaining() != 0 {
		return HelloResponse{}, ErrProtocol
	}
	return HelloResponse{
		MaxFramePayload:  maxFrame,
		MaxInFlightReqs:  maxReqs,
		MaxInFlightBytes: maxBytes,
		LeaseTTLNs:       ttlNs,
	}, nil
}

func encodeMountReq(req MountRequest) []byte {
	w := newBinWriter(32 + len(req.Branch) + len(req.Token))
	w.uuidVal(req.DiskID)
	w.str32(req.Branch)
	w.boolVal(req.ReadOnly)
	w.boolVal(req.Force)
	w.str32(req.Token)
	return w.buf
}

func decodeMountReq(raw []byte) (MountRequest, error) {
	r := newBinReader(raw)
	diskID, err := r.uuidVal()
	if err != nil {
		return MountRequest{}, err
	}
	branch, err := r.str32()
	if err != nil {
		return MountRequest{}, err
	}
	readOnly, err := r.boolVal()
	if err != nil {
		return MountRequest{}, err
	}
	force, err := r.boolVal()
	if err != nil {
		return MountRequest{}, err
	}
	token, err := r.str32()
	if err != nil {
		return MountRequest{}, err
	}
	if r.remaining() != 0 {
		return MountRequest{}, ErrProtocol
	}
	return MountRequest{
		DiskID:   diskID,
		Branch:   branch,
		ReadOnly: readOnly,
		Force:    force,
		Token:    token,
	}, nil
}

type mountResp struct {
	Result     fsmodel.MountBranchResult
	LeaseTTLNs int64
}

func encodeMountResp(resp mountResp) ([]byte, error) {
	mountRaw := fsmodel.EncodeMountMeta(resp.Result.Mount)
	rootRaw, err := fsmodel.EncodeInode(resp.Result.RootInode)
	if err != nil {
		return nil, err
	}
	w := newBinWriter(32 + len(mountRaw) + len(rootRaw))
	w.bytes32(mountRaw)
	w.bytes32(rootRaw)
	w.i64(resp.LeaseTTLNs)
	return w.buf, nil
}

func decodeMountResp(raw []byte) (mountResp, error) {
	r := newBinReader(raw)
	mountRaw, err := r.bytes32Slice()
	if err != nil {
		return mountResp{}, err
	}
	rootRaw, err := r.bytes32Slice()
	if err != nil {
		return mountResp{}, err
	}
	ttlNs, err := r.i64()
	if err != nil {
		return mountResp{}, err
	}
	if r.remaining() != 0 {
		return mountResp{}, ErrProtocol
	}
	mm, err := fsmodel.DecodeMountMeta(mountRaw)
	if err != nil {
		return mountResp{}, err
	}
	rootIno, err := fsmodel.DecodeInode(rootRaw)
	if err != nil {
		return mountResp{}, err
	}
	return mountResp{
		Result: fsmodel.MountBranchResult{
			Mount:     mm,
			RootInode: rootIno,
		},
		LeaseTTLNs: ttlNs,
	}, nil
}

func (w *binWriter) u64Slice(vals []uint64) {
	w.u32(uint32(len(vals)))
	for _, v := range vals {
		w.u64(v)
	}
}

func (r *binReader) u64Slice(maxLen int) ([]uint64, error) {
	n, err := r.u32()
	if err != nil {
		return nil, err
	}
	if int(n) > maxLen || uint64(n)*8 > uint64(r.remaining()) {
		return nil, ErrProtocol
	}
	if n == 0 {
		return nil, nil
	}
	out := make([]uint64, n)
	for i := range out {
		v, decErr := r.u64()
		if decErr != nil {
			return nil, decErr
		}
		out[i] = v
	}
	return out, nil
}

func encodeQuiesceReq(req QuiesceRequest) []byte {
	inos := normalizeInodes(req.PinnedOpenInos)
	w := newBinWriter(5 + len(inos)*8)
	w.boolVal(req.Quiesce)
	w.u64Slice(inos)
	return w.buf
}

func decodeQuiesceReq(raw []byte) (QuiesceRequest, error) {
	r := newBinReader(raw)
	quiesce, err := r.boolVal()
	if err != nil {
		return QuiesceRequest{}, err
	}
	inos, err := r.u64Slice(maxControlInodeListLen)
	if err != nil {
		return QuiesceRequest{}, err
	}
	if r.remaining() != 0 {
		return QuiesceRequest{}, ErrProtocol
	}
	return QuiesceRequest{
		Quiesce:        quiesce,
		PinnedOpenInos: normalizeInodes(inos),
	}, nil
}

func encodeQuiesceResp(resp QuiesceResponse) []byte {
	inos := normalizeInodes(resp.PinnedOpenInos)
	w := newBinWriter(17 + len(resp.Branch) + len(inos)*8)
	w.boolVal(resp.Quiesced)
	w.str32(resp.Branch)
	w.u64(resp.WriterEpoch)
	w.u64Slice(inos)
	return w.buf
}

func decodeQuiesceResp(raw []byte) (QuiesceResponse, error) {
	r := newBinReader(raw)
	quiesced, err := r.boolVal()
	if err != nil {
		return QuiesceResponse{}, err
	}
	branch, err := r.str32()
	if err != nil {
		return QuiesceResponse{}, err
	}
	epoch, err := r.u64()
	if err != nil {
		return QuiesceResponse{}, err
	}
	inos, err := r.u64Slice(maxControlInodeListLen)
	if err != nil {
		return QuiesceResponse{}, err
	}
	if r.remaining() != 0 {
		return QuiesceResponse{}, ErrProtocol
	}
	return QuiesceResponse{
		Quiesced:       quiesced,
		Branch:         branch,
		WriterEpoch:    epoch,
		PinnedOpenInos: normalizeInodes(inos),
	}, nil
}

func encodeRebindBranchReq(req RebindBranchRequest) []byte {
	inos := normalizeInodes(req.PinnedOpenInos)
	w := newBinWriter(53 + len(req.Branch) + len(req.Token) + len(inos)*8)
	w.uuidVal(req.DiskID)
	w.str32(req.Branch)
	w.boolVal(req.ReadOnly)
	w.str32(req.Token)
	w.uuidVal(req.SandboxInstanceUID)
	w.u64(req.WriterEpoch)
	w.u64Slice(inos)
	return w.buf
}

func decodeRebindBranchReq(raw []byte) (RebindBranchRequest, error) {
	r := newBinReader(raw)
	diskID, err := r.uuidVal()
	if err != nil {
		return RebindBranchRequest{}, err
	}
	branch, err := r.str32()
	if err != nil {
		return RebindBranchRequest{}, err
	}
	readOnly, err := r.boolVal()
	if err != nil {
		return RebindBranchRequest{}, err
	}
	token, err := r.str32()
	if err != nil {
		return RebindBranchRequest{}, err
	}
	sandboxUID, err := r.uuidVal()
	if err != nil {
		return RebindBranchRequest{}, err
	}
	writerEpoch, err := r.u64()
	if err != nil {
		return RebindBranchRequest{}, err
	}
	inos, err := r.u64Slice(maxControlInodeListLen)
	if err != nil {
		return RebindBranchRequest{}, err
	}
	if r.remaining() != 0 {
		return RebindBranchRequest{}, ErrProtocol
	}
	return RebindBranchRequest{
		DiskID:             diskID,
		Branch:             branch,
		ReadOnly:           readOnly,
		Token:              token,
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        writerEpoch,
		PinnedOpenInos:     normalizeInodes(inos),
	}, nil
}

func encodeLookupReq(parentIno uint64, name string) []byte {
	w := newBinWriter(12 + len(name))
	w.u64(parentIno)
	w.str32(name)
	return w.buf
}

func decodeLookupReq(raw []byte) (parentIno uint64, name string, err error) {
	r := newBinReader(raw)
	parentIno, err = r.u64()
	if err != nil {
		return 0, "", err
	}
	name, err = r.str32()
	if err != nil {
		return 0, "", err
	}
	if r.remaining() != 0 {
		return 0, "", ErrProtocol
	}
	return parentIno, name, nil
}

func encodeLookupResp(ent fsmodel.Entry, inode fsmodel.Inode) ([]byte, error) {
	entRaw := fsmodel.EncodeEntry(ent)
	inoRaw, err := fsmodel.EncodeInode(inode)
	if err != nil {
		return nil, err
	}
	w := newBinWriter(8 + len(entRaw) + len(inoRaw))
	w.bytes32(entRaw)
	w.bytes32(inoRaw)
	return w.buf, nil
}

func decodeLookupResp(raw []byte) (fsmodel.Entry, fsmodel.Inode, error) {
	r := newBinReader(raw)
	entRaw, err := r.bytes32Slice()
	if err != nil {
		return fsmodel.Entry{}, fsmodel.Inode{}, err
	}
	inoRaw, err := r.bytes32Slice()
	if err != nil {
		return fsmodel.Entry{}, fsmodel.Inode{}, err
	}
	if r.remaining() != 0 {
		return fsmodel.Entry{}, fsmodel.Inode{}, ErrProtocol
	}
	ent, err := fsmodel.DecodeEntry(entRaw)
	if err != nil {
		return fsmodel.Entry{}, fsmodel.Inode{}, err
	}
	ino, err := fsmodel.DecodeInode(inoRaw)
	if err != nil {
		return fsmodel.Entry{}, fsmodel.Inode{}, err
	}
	return ent, ino, nil
}

func encodeInoReq(ino uint64) []byte {
	var out [8]byte
	binary.BigEndian.PutUint64(out[:], ino)
	return out[:]
}

func decodeInoReq(raw []byte) (uint64, error) {
	if len(raw) != 8 {
		return 0, ErrProtocol
	}
	return binary.BigEndian.Uint64(raw), nil
}

const (
	setAttrHasMode uint32 = 1 << iota
	setAttrHasUID
	setAttrHasGID
	setAttrHasSize
	setAttrHasAtime
	setAttrHasMtime
	setAttrHasCtime
	setAttrHasFlags
	setAttrAtimeNow
	setAttrMtimeNow
	setAttrCtimeNow
	setAttrKillSUIDGID
	setAttrExplicitKillPriv
)

func encodeSetAttrReq(ino uint64, req fsmodel.SetAttrReq) []byte {
	var mask uint32
	if req.Mode != nil {
		mask |= setAttrHasMode
	}
	if req.UID != nil {
		mask |= setAttrHasUID
	}
	if req.GID != nil {
		mask |= setAttrHasGID
	}
	if req.Size != nil {
		mask |= setAttrHasSize
	}
	if req.Atime != nil {
		mask |= setAttrHasAtime
	}
	if req.Mtime != nil {
		mask |= setAttrHasMtime
	}
	if req.Ctime != nil {
		mask |= setAttrHasCtime
	}
	if req.Flags != nil {
		mask |= setAttrHasFlags
	}
	if req.AtimeNow {
		mask |= setAttrAtimeNow
	}
	if req.MtimeNow {
		mask |= setAttrMtimeNow
	}
	if req.CtimeNow {
		mask |= setAttrCtimeNow
	}
	if req.KillSUIDGID {
		mask |= setAttrKillSUIDGID
	}
	if req.ExplicitKillPriv {
		mask |= setAttrExplicitKillPriv
	}
	w := newBinWriter(64)
	w.u64(ino)
	w.u32(mask)
	if req.Mode != nil {
		w.u32(*req.Mode)
	}
	if req.UID != nil {
		w.u32(*req.UID)
	}
	if req.GID != nil {
		w.u32(*req.GID)
	}
	if req.Size != nil {
		w.u64(*req.Size)
	}
	if req.Atime != nil {
		w.i64(*req.Atime)
	}
	if req.Mtime != nil {
		w.i64(*req.Mtime)
	}
	if req.Ctime != nil {
		w.i64(*req.Ctime)
	}
	if req.Flags != nil {
		w.u32(*req.Flags)
	}
	return w.buf
}

func decodeSetAttrReq(raw []byte) (uint64, fsmodel.SetAttrReq, error) {
	r := newBinReader(raw)
	ino, err := r.u64()
	if err != nil {
		return 0, fsmodel.SetAttrReq{}, err
	}
	mask, err := r.u32()
	if err != nil {
		return 0, fsmodel.SetAttrReq{}, err
	}
	req := fsmodel.SetAttrReq{
		AtimeNow:         mask&setAttrAtimeNow != 0,
		MtimeNow:         mask&setAttrMtimeNow != 0,
		CtimeNow:         mask&setAttrCtimeNow != 0,
		KillSUIDGID:      mask&setAttrKillSUIDGID != 0,
		ExplicitKillPriv: mask&setAttrExplicitKillPriv != 0,
	}
	if mask&setAttrHasMode != 0 {
		v, decErr := r.u32()
		if decErr != nil {
			return 0, fsmodel.SetAttrReq{}, decErr
		}
		req.Mode = &v
	}
	if mask&setAttrHasUID != 0 {
		v, decErr := r.u32()
		if decErr != nil {
			return 0, fsmodel.SetAttrReq{}, decErr
		}
		req.UID = &v
	}
	if mask&setAttrHasGID != 0 {
		v, decErr := r.u32()
		if decErr != nil {
			return 0, fsmodel.SetAttrReq{}, decErr
		}
		req.GID = &v
	}
	if mask&setAttrHasSize != 0 {
		v, decErr := r.u64()
		if decErr != nil {
			return 0, fsmodel.SetAttrReq{}, decErr
		}
		req.Size = &v
	}
	if mask&setAttrHasAtime != 0 {
		v, decErr := r.i64()
		if decErr != nil {
			return 0, fsmodel.SetAttrReq{}, decErr
		}
		req.Atime = &v
	}
	if mask&setAttrHasMtime != 0 {
		v, decErr := r.i64()
		if decErr != nil {
			return 0, fsmodel.SetAttrReq{}, decErr
		}
		req.Mtime = &v
	}
	if mask&setAttrHasCtime != 0 {
		v, decErr := r.i64()
		if decErr != nil {
			return 0, fsmodel.SetAttrReq{}, decErr
		}
		req.Ctime = &v
	}
	if mask&setAttrHasFlags != 0 {
		v, decErr := r.u32()
		if decErr != nil {
			return 0, fsmodel.SetAttrReq{}, decErr
		}
		req.Flags = &v
	}
	if r.remaining() != 0 {
		return 0, fsmodel.SetAttrReq{}, ErrProtocol
	}
	return ino, req, nil
}

type createReq struct {
	parentIno uint64
	name      string
	mode      uint32
	uid       uint32
	gid       uint32
}

func encodeCreateReq(parentIno uint64, name string, mode, uid, gid uint32) []byte {
	w := newBinWriter(24 + len(name))
	w.u64(parentIno)
	w.str32(name)
	w.u32(mode)
	w.u32(uid)
	w.u32(gid)
	return w.buf
}

func decodeCreateReq(raw []byte) (createReq, error) {
	r := newBinReader(raw)
	var req createReq
	var err error
	if req.parentIno, err = r.u64(); err != nil {
		return createReq{}, err
	}
	if req.name, err = r.str32(); err != nil {
		return createReq{}, err
	}
	if req.mode, err = r.u32(); err != nil {
		return createReq{}, err
	}
	if req.uid, err = r.u32(); err != nil {
		return createReq{}, err
	}
	if req.gid, err = r.u32(); err != nil {
		return createReq{}, err
	}
	if r.remaining() != 0 {
		return createReq{}, ErrProtocol
	}
	return req, nil
}

type createTmpfileReq struct {
	parentIno uint64
	mode      uint32
	uid       uint32
	gid       uint32
	exclusive bool
}

func encodeCreateTmpfileReq(parentIno uint64, mode, uid, gid uint32, exclusive bool) []byte {
	w := newBinWriter(21)
	w.u64(parentIno)
	w.u32(mode)
	w.u32(uid)
	w.u32(gid)
	w.boolVal(exclusive)
	return w.buf
}

func decodeCreateTmpfileReq(raw []byte) (createTmpfileReq, error) {
	r := newBinReader(raw)
	var req createTmpfileReq
	var err error
	if req.parentIno, err = r.u64(); err != nil {
		return createTmpfileReq{}, err
	}
	if req.mode, err = r.u32(); err != nil {
		return createTmpfileReq{}, err
	}
	if req.uid, err = r.u32(); err != nil {
		return createTmpfileReq{}, err
	}
	if req.gid, err = r.u32(); err != nil {
		return createTmpfileReq{}, err
	}
	if req.exclusive, err = r.boolVal(); err != nil {
		return createTmpfileReq{}, err
	}
	if r.remaining() != 0 {
		return createTmpfileReq{}, ErrProtocol
	}
	return req, nil
}

type mknodReq struct {
	parentIno uint64
	name      string
	mode      uint32
	uid       uint32
	gid       uint32
	rdev      uint32
}

func encodeMknodReq(parentIno uint64, name string, mode, uid, gid, rdev uint32) []byte {
	w := newBinWriter(28 + len(name))
	w.u64(parentIno)
	w.str32(name)
	w.u32(mode)
	w.u32(uid)
	w.u32(gid)
	w.u32(rdev)
	return w.buf
}

func decodeMknodReq(raw []byte) (mknodReq, error) {
	r := newBinReader(raw)
	var req mknodReq
	var err error
	if req.parentIno, err = r.u64(); err != nil {
		return mknodReq{}, err
	}
	if req.name, err = r.str32(); err != nil {
		return mknodReq{}, err
	}
	if req.mode, err = r.u32(); err != nil {
		return mknodReq{}, err
	}
	if req.uid, err = r.u32(); err != nil {
		return mknodReq{}, err
	}
	if req.gid, err = r.u32(); err != nil {
		return mknodReq{}, err
	}
	if req.rdev, err = r.u32(); err != nil {
		return mknodReq{}, err
	}
	if r.remaining() != 0 {
		return mknodReq{}, ErrProtocol
	}
	return req, nil
}

type symlinkReq struct {
	parentIno uint64
	name      string
	target    string
	uid       uint32
	gid       uint32
}

func encodeSymlinkReq(parentIno uint64, name, target string, uid, gid uint32) []byte {
	w := newBinWriter(24 + len(name) + len(target))
	w.u64(parentIno)
	w.str32(name)
	w.str32(target)
	w.u32(uid)
	w.u32(gid)
	return w.buf
}

func decodeSymlinkReq(raw []byte) (symlinkReq, error) {
	r := newBinReader(raw)
	var req symlinkReq
	var err error
	if req.parentIno, err = r.u64(); err != nil {
		return symlinkReq{}, err
	}
	if req.name, err = r.str32(); err != nil {
		return symlinkReq{}, err
	}
	if req.target, err = r.str32(); err != nil {
		return symlinkReq{}, err
	}
	if req.uid, err = r.u32(); err != nil {
		return symlinkReq{}, err
	}
	if req.gid, err = r.u32(); err != nil {
		return symlinkReq{}, err
	}
	if r.remaining() != 0 {
		return symlinkReq{}, ErrProtocol
	}
	return req, nil
}

func encodeLinkReq(ino, newParentIno uint64, newName string) []byte {
	w := newBinWriter(20 + len(newName))
	w.u64(ino)
	w.u64(newParentIno)
	w.str32(newName)
	return w.buf
}

func decodeLinkReq(raw []byte) (ino, newParentIno uint64, newName string, err error) {
	r := newBinReader(raw)
	if ino, err = r.u64(); err != nil {
		return
	}
	if newParentIno, err = r.u64(); err != nil {
		return
	}
	if newName, err = r.str32(); err != nil {
		return
	}
	if r.remaining() != 0 {
		err = ErrProtocol
	}
	return
}

func encodeUnlinkReq(parentIno uint64, name string, openInClient bool) []byte {
	w := newBinWriter(13 + len(name))
	w.u64(parentIno)
	w.str32(name)
	w.boolVal(openInClient)
	return w.buf
}

func decodeUnlinkReq(raw []byte) (parentIno uint64, name string, openInClient bool, err error) {
	r := newBinReader(raw)
	if parentIno, err = r.u64(); err != nil {
		return
	}
	if name, err = r.str32(); err != nil {
		return
	}
	if openInClient, err = r.boolVal(); err != nil {
		return
	}
	if r.remaining() != 0 {
		err = ErrProtocol
	}
	return
}

func encodeRenameReq(req fsmodel.RenameReq) []byte {
	w := newBinWriter(32 + len(req.OldName) + len(req.NewName))
	w.u64(req.OldParentIno)
	w.str32(req.OldName)
	w.u64(req.NewParentIno)
	w.str32(req.NewName)
	w.u32(req.Flags)
	w.boolVal(req.TargetOpenInClient)
	return w.buf
}

func decodeRenameReq(raw []byte) (fsmodel.RenameReq, error) {
	r := newBinReader(raw)
	var req fsmodel.RenameReq
	var err error
	if req.OldParentIno, err = r.u64(); err != nil {
		return fsmodel.RenameReq{}, err
	}
	if req.OldName, err = r.str32(); err != nil {
		return fsmodel.RenameReq{}, err
	}
	if req.NewParentIno, err = r.u64(); err != nil {
		return fsmodel.RenameReq{}, err
	}
	if req.NewName, err = r.str32(); err != nil {
		return fsmodel.RenameReq{}, err
	}
	if req.Flags, err = r.u32(); err != nil {
		return fsmodel.RenameReq{}, err
	}
	if req.TargetOpenInClient, err = r.boolVal(); err != nil {
		return fsmodel.RenameReq{}, err
	}
	if r.remaining() != 0 {
		return fsmodel.RenameReq{}, ErrProtocol
	}
	return req, nil
}

func encodeReadReq(ino uint64, offset int64, size int) []byte {
	w := newBinWriter(20)
	w.u64(ino)
	w.i64(offset)
	w.u32(uint32(size))
	return w.buf
}

func decodeReadReq(raw []byte) (ino uint64, offset int64, size int, err error) {
	r := newBinReader(raw)
	if ino, err = r.u64(); err != nil {
		return
	}
	if offset, err = r.i64(); err != nil {
		return
	}
	var sz uint32
	if sz, err = r.u32(); err != nil {
		return
	}
	if r.remaining() != 0 || sz > MaxDataPayloadBytes {
		err = ErrProtocol
		return
	}
	size = int(sz)
	return
}

const writeMetaHeaderSize = 21

func encodeWriteMetaHeader(dst []byte, ino uint64, offset int64, opts fsmodel.WriteOptions, dataLen uint32) {
	binary.BigEndian.PutUint64(dst[0:8], ino)
	binary.BigEndian.PutUint64(dst[8:16], uint64(offset))
	var flags byte
	if opts.WriteCache {
		flags |= 1 << 0
	}
	if opts.KillSUIDGID {
		flags |= 1 << 1
	}
	if opts.ExplicitKillPriv {
		flags |= 1 << 2
	}
	if opts.Append {
		flags |= 1 << 3
	}
	dst[16] = flags
	binary.BigEndian.PutUint32(dst[17:21], dataLen)
}

func decodeWriteReq(raw []byte) (ino uint64, offset int64, opts fsmodel.WriteOptions, data []byte, err error) {
	if len(raw) < writeMetaHeaderSize {
		err = ErrProtocol
		return
	}
	ino = binary.BigEndian.Uint64(raw[0:8])
	offset = int64(binary.BigEndian.Uint64(raw[8:16]))
	flags := raw[16]
	if flags&^byte(0x0f) != 0 {
		err = ErrProtocol
		return
	}
	opts = fsmodel.WriteOptions{
		WriteCache:       flags&(1<<0) != 0,
		KillSUIDGID:      flags&(1<<1) != 0,
		ExplicitKillPriv: flags&(1<<2) != 0,
		Append:           flags&(1<<3) != 0,
	}
	dataLen := binary.BigEndian.Uint32(raw[17:21])
	if dataLen > MaxDataPayloadBytes {
		err = ErrFrameTooLarge
		return
	}
	if len(raw)-writeMetaHeaderSize != int(dataLen) {
		err = ErrProtocol
		return
	}
	data = raw[writeMetaHeaderSize:]
	return
}

func encodeWriteResp(written int, inode fsmodel.Inode) ([]byte, error) {
	inoRaw, err := fsmodel.EncodeInode(inode)
	if err != nil {
		return nil, err
	}
	w := newBinWriter(8 + len(inoRaw))
	w.u32(uint32(written))
	w.bytes32(inoRaw)
	return w.buf, nil
}

func decodeWriteResp(raw []byte) (int, fsmodel.Inode, error) {
	r := newBinReader(raw)
	n, err := r.u32()
	if err != nil {
		return 0, fsmodel.Inode{}, err
	}
	inoRaw, err := r.bytes32Slice()
	if err != nil {
		return 0, fsmodel.Inode{}, err
	}
	if r.remaining() != 0 {
		return 0, fsmodel.Inode{}, ErrProtocol
	}
	ino, err := fsmodel.DecodeInode(inoRaw)
	if err != nil {
		return 0, fsmodel.Inode{}, err
	}
	return int(n), ino, nil
}

func encodeFallocateReq(ino, offset, length uint64, mode uint32) []byte {
	w := newBinWriter(28)
	w.u64(ino)
	w.u64(offset)
	w.u64(length)
	w.u32(mode)
	return w.buf
}

func decodeFallocateReq(raw []byte) (ino, offset, length uint64, mode uint32, err error) {
	r := newBinReader(raw)
	if ino, err = r.u64(); err != nil {
		return
	}
	if offset, err = r.u64(); err != nil {
		return
	}
	if length, err = r.u64(); err != nil {
		return
	}
	if mode, err = r.u32(); err != nil {
		return
	}
	if r.remaining() != 0 {
		err = ErrProtocol
	}
	return
}

func encodeReadDirPlusAfterReq(parentIno uint64, startAfter string, limit uint32) []byte {
	w := newBinWriter(16 + len(startAfter))
	w.u64(parentIno)
	w.str32(startAfter)
	w.u32(limit)
	return w.buf
}

func decodeReadDirPlusAfterReq(raw []byte) (parentIno uint64, startAfter string, limit uint32, err error) {
	r := newBinReader(raw)
	if parentIno, err = r.u64(); err != nil {
		return
	}
	if startAfter, err = r.str32(); err != nil {
		return
	}
	if limit, err = r.u32(); err != nil {
		return
	}
	if r.remaining() != 0 {
		err = ErrProtocol
	}
	return
}

func encodeDirEntryPlusList(entries []fsmodel.DirEntryPlus) ([]byte, error) {
	w := newBinWriter(4 + len(entries)*128)
	w.u32(uint32(len(entries)))
	for i := range entries {
		ent := &entries[i]
		inoRaw, err := fsmodel.EncodeInode(ent.Inode)
		if err != nil {
			return nil, err
		}
		w.str32(ent.Name)
		w.u64(ent.Ino)
		w.u32(ent.Mode)
		w.u64(ent.NextOffset)
		w.bytes32(inoRaw)
	}
	return w.buf, nil
}

func decodeDirEntryPlusList(raw []byte) ([]fsmodel.DirEntryPlus, error) {
	r := newBinReader(raw)
	count, err := r.u32()
	if err != nil {
		return nil, err
	}
	if uint64(count) > uint64(fsmodel.MaxReadDirLimit) {
		return nil, ErrProtocol
	}
	out := make([]fsmodel.DirEntryPlus, 0, count)
	for range count {
		name, nErr := r.str32()
		if nErr != nil {
			return nil, nErr
		}
		inoNum, iErr := r.u64()
		if iErr != nil {
			return nil, iErr
		}
		mode, mErr := r.u32()
		if mErr != nil {
			return nil, mErr
		}
		nextOff, oErr := r.u64()
		if oErr != nil {
			return nil, oErr
		}
		inoRaw, bErr := r.bytes32Slice()
		if bErr != nil {
			return nil, bErr
		}
		inode, dErr := fsmodel.DecodeInode(inoRaw)
		if dErr != nil {
			return nil, dErr
		}
		out = append(out, fsmodel.DirEntryPlus{
			Name:       name,
			Ino:        inoNum,
			Mode:       mode,
			NextOffset: nextOff,
			Inode:      inode,
		})
	}
	if r.remaining() != 0 {
		return nil, ErrProtocol
	}
	return out, nil
}

func encodeStatFSResp(res fsmodel.StatFSResult) []byte {
	w := newBinWriter(76)
	w.u64(res.TotalBytes)
	w.u64(res.UsedBytes)
	w.u64(res.AvailBytes)
	w.u32(res.Bsize)
	w.u32(res.Frsize)
	w.u64(res.Blocks)
	w.u64(res.Bfree)
	w.u64(res.Bavail)
	w.u64(res.Files)
	w.u64(res.Ffree)
	w.u32(res.Namelen)
	return w.buf
}

func decodeStatFSResp(raw []byte) (fsmodel.StatFSResult, error) {
	r := newBinReader(raw)
	var res fsmodel.StatFSResult
	var err error
	if res.TotalBytes, err = r.u64(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if res.UsedBytes, err = r.u64(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if res.AvailBytes, err = r.u64(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if res.Bsize, err = r.u32(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if res.Frsize, err = r.u32(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if res.Blocks, err = r.u64(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if res.Bfree, err = r.u64(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if res.Bavail, err = r.u64(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if res.Files, err = r.u64(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if res.Ffree, err = r.u64(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if res.Namelen, err = r.u32(); err != nil {
		return fsmodel.StatFSResult{}, err
	}
	if r.remaining() != 0 {
		return fsmodel.StatFSResult{}, ErrProtocol
	}
	return res, nil
}

func encodeSetXattrReq(ino uint64, name string, value []byte, flags uint32) []byte {
	w := newBinWriter(20 + len(name) + len(value))
	w.u64(ino)
	w.str32(name)
	w.bytes32(value)
	w.u32(flags)
	return w.buf
}

func decodeSetXattrReq(raw []byte) (ino uint64, name string, value []byte, flags uint32, err error) {
	r := newBinReader(raw)
	if ino, err = r.u64(); err != nil {
		return
	}
	if name, err = r.str32(); err != nil {
		return
	}
	if value, err = r.bytes32Copy(); err != nil {
		return
	}
	if flags, err = r.u32(); err != nil {
		return
	}
	if r.remaining() != 0 {
		err = ErrProtocol
	}
	return
}

func encodeStringList(items []string) []byte {
	w := newBinWriter(4 + len(items)*32)
	w.u32(uint32(len(items)))
	for _, s := range items {
		w.str32(s)
	}
	return w.buf
}

func decodeStringList(raw []byte) ([]string, error) {
	r := newBinReader(raw)
	count, err := r.u32()
	if err != nil {
		return nil, err
	}
	if uint64(count) > math.MaxUint16 {
		return nil, ErrProtocol
	}
	out := make([]string, 0, count)
	for range count {
		s, sErr := r.str32()
		if sErr != nil {
			return nil, sErr
		}
		out = append(out, s)
	}
	if r.remaining() != 0 {
		return nil, ErrProtocol
	}
	return out, nil
}
