package wschan

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/fsmodel"
)

const (
	FrameMagic           uint16 = 0x4257
	ProtocolVersion      uint8  = 1
	FrameHeaderSize             = 20
	MaxDataPayloadBytes         = 4 << 20
	MaxMetaOverheadBytes        = 4096
	MaxFramePayloadBytes        = MaxDataPayloadBytes + MaxMetaOverheadBytes

	DefaultMaxInFlightRequests = 64
	DefaultMaxInFlightBytes    = 16 << 20
	DefaultMaxInFlightControl  = 8
	DefaultReadTimeout         = 30 * time.Second
	DefaultWriteTimeout        = 15 * time.Second
	DefaultAuthTimeout         = 10 * time.Second
	DefaultReconnectTimeout    = 5 * time.Second

	maxControlPayloadBytes  = 64 << 10
	defaultMaxPreAuthFrames = 16
)

const (
	FlagResponse     uint16 = 1 << 0
	FlagError        uint16 = 1 << 1
	FlagHighPriority uint16 = 1 << 2
	validFlagsMask   uint16 = FlagResponse | FlagError | FlagHighPriority
)

const (
	OpHello            uint8 = 0x01
	OpMount            uint8 = 0x02
	OpRenew            uint8 = 0x03
	OpUnmount          uint8 = 0x04
	OpFence            uint8 = 0x05
	OpQuiesce          uint8 = 0x06
	OpRebindBranch     uint8 = 0x07
	OpLookup           uint8 = 0x10
	OpGetAttr          uint8 = 0x11
	OpSetAttr          uint8 = 0x12
	OpCreate           uint8 = 0x13
	OpCreateTmpfile    uint8 = 0x14
	OpMkdir            uint8 = 0x15
	OpMknod            uint8 = 0x16
	OpSymlink          uint8 = 0x17
	OpReadlink         uint8 = 0x18
	OpLink             uint8 = 0x19
	OpUnlink           uint8 = 0x1A
	OpRmdir            uint8 = 0x1B
	OpRename           uint8 = 0x1C
	OpRead             uint8 = 0x1D
	OpWrite            uint8 = 0x1E
	OpFsync            uint8 = 0x1F
	OpFsyncDir         uint8 = 0x20
	OpFallocate        uint8 = 0x21
	OpReadDirPlusAfter uint8 = 0x22
	OpStatFS           uint8 = 0x23
	OpGetXattr         uint8 = 0x24
	OpListXattr        uint8 = 0x25
	OpSetXattr         uint8 = 0x26
	OpRemoveXattr      uint8 = 0x27
	OpPurgeOrphanInode uint8 = 0x28
	OpSync             uint8 = 0x29
	OpBranchInfo       uint8 = 0x2A
)

func isControlOp(op uint8) bool {
	switch op {
	case OpHello, OpMount, OpRenew, OpUnmount, OpFence, OpQuiesce, OpRebindBranch:
		return true
	default:
		return false
	}
}

func isValidOp(op uint8) bool {
	return isControlOp(op) || (op >= OpLookup && op <= OpBranchInfo)
}

type FrameHeader struct {
	Magic      uint16
	Version    uint8
	Op         uint8
	Flags      uint16
	PayloadLen uint32
	ReqID      uint64
}

func EncodeFrameHeader(dst []byte, h FrameHeader) {
	if len(dst) < FrameHeaderSize {
		return
	}
	binary.BigEndian.PutUint16(dst[0:2], h.Magic)
	dst[2] = h.Version
	dst[3] = h.Op
	binary.BigEndian.PutUint16(dst[4:6], h.Flags)
	binary.BigEndian.PutUint16(dst[6:8], 0)
	binary.BigEndian.PutUint32(dst[8:12], h.PayloadLen)
	binary.BigEndian.PutUint64(dst[12:20], h.ReqID)
}

func DecodeFrameHeader(src []byte) (FrameHeader, error) {
	if len(src) < FrameHeaderSize {
		return FrameHeader{}, ErrProtocol
	}
	h := FrameHeader{
		Magic:      binary.BigEndian.Uint16(src[0:2]),
		Version:    src[2],
		Op:         src[3],
		Flags:      binary.BigEndian.Uint16(src[4:6]),
		PayloadLen: binary.BigEndian.Uint32(src[8:12]),
		ReqID:      binary.BigEndian.Uint64(src[12:20]),
	}
	reserved := binary.BigEndian.Uint16(src[6:8])
	if h.Magic != FrameMagic || h.Version != ProtocolVersion || reserved != 0 {
		return FrameHeader{}, ErrProtocol
	}
	if !isValidOp(h.Op) || h.Flags&^validFlagsMask != 0 {
		return FrameHeader{}, ErrProtocol
	}
	if h.PayloadLen > MaxFramePayloadBytes {
		return FrameHeader{}, ErrFrameTooLarge
	}
	return h, nil
}

const (
	errCodeUnknown          uint16 = 1
	errCodeNotFound         uint16 = 2
	errCodeExist            uint16 = 3
	errCodeNotDir           uint16 = 4
	errCodeIsDir            uint16 = 5
	errCodeNotEmpty         uint16 = 6
	errCodeInvalid          uint16 = 7
	errCodePerm             uint16 = 8
	errCodeNotSupported     uint16 = 9
	errCodeNoData           uint16 = 10
	errCodeNoSpace          uint16 = 11
	errCodeStaleEpoch       uint16 = 12
	errCodeNameTooLong      uint16 = 13
	errCodeTooManyLinks     uint16 = 14
	errCodeFileTooLarge     uint16 = 15
	errCodeInodeExhausted   uint16 = 16
	errCodeDiskMounted      uint16 = 17
	errCodeDiskInGC         uint16 = 18
	errCodeDiskInSync       uint16 = 19
	errCodeClosed           uint16 = 20
	errCodeCanceled         uint16 = 21
	errCodeDeadlineExceeded uint16 = 22
	errCodeAuthFailed       uint16 = 23
	errCodeAuthExpired      uint16 = 24
	errCodeAuthDenied       uint16 = 25
	errCodeForceDenied      uint16 = 26
	errCodeProtocol         uint16 = 27
	errCodeFrameTooLarge    uint16 = 28
	errCodeNotMounted       uint16 = 29
	errCodeAlreadyMounted   uint16 = 30
	errCodeSessionClosed    uint16 = 31
	errCodeTokenReplayed    uint16 = 32
	errCodePeerMismatch     uint16 = 33
	errCodeServerClosed     uint16 = 34
)

func errorToCode(err error) uint16 {
	switch {
	case errors.Is(err, fsmodel.ErrNotFound):
		return errCodeNotFound
	case errors.Is(err, fsmodel.ErrExist):
		return errCodeExist
	case errors.Is(err, fsmodel.ErrNotDir):
		return errCodeNotDir
	case errors.Is(err, fsmodel.ErrIsDir):
		return errCodeIsDir
	case errors.Is(err, fsmodel.ErrNotEmpty):
		return errCodeNotEmpty
	case errors.Is(err, fsmodel.ErrInvalid), errors.Is(err, fsmodel.ErrInvalidKey), errors.Is(err, fsmodel.ErrInvalidValue):
		return errCodeInvalid
	case errors.Is(err, fsmodel.ErrPerm):
		return errCodePerm
	case errors.Is(err, fsmodel.ErrNotSupported):
		return errCodeNotSupported
	case errors.Is(err, fsmodel.ErrNoData):
		return errCodeNoData
	case errors.Is(err, fsmodel.ErrNoSpace):
		return errCodeNoSpace
	case errors.Is(err, fsmodel.ErrStaleEpoch):
		return errCodeStaleEpoch
	case errors.Is(err, fsmodel.ErrNameTooLong):
		return errCodeNameTooLong
	case errors.Is(err, fsmodel.ErrTooManyLinks):
		return errCodeTooManyLinks
	case errors.Is(err, fsmodel.ErrFileTooLarge):
		return errCodeFileTooLarge
	case errors.Is(err, fsmodel.ErrInodeExhausted):
		return errCodeInodeExhausted
	case errors.Is(err, fsmodel.ErrDiskMounted):
		return errCodeDiskMounted
	case errors.Is(err, fsmodel.ErrDiskInGC):
		return errCodeDiskInGC
	case errors.Is(err, fsmodel.ErrDiskInSync):
		return errCodeDiskInSync
	case errors.Is(err, fsmodel.ErrClosed):
		return errCodeClosed
	case errors.Is(err, context.Canceled):
		return errCodeCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return errCodeDeadlineExceeded
	case errors.Is(err, ErrAuthFailed):
		return errCodeAuthFailed
	case errors.Is(err, ErrAuthExpired):
		return errCodeAuthExpired
	case errors.Is(err, ErrTokenReplayed):
		return errCodeTokenReplayed
	case errors.Is(err, ErrPeerMismatch):
		return errCodePeerMismatch
	case errors.Is(err, ErrAuthDenied):
		return errCodeAuthDenied
	case errors.Is(err, ErrForceDenied):
		return errCodeForceDenied
	case errors.Is(err, ErrProtocol):
		return errCodeProtocol
	case errors.Is(err, ErrFrameTooLarge):
		return errCodeFrameTooLarge
	case errors.Is(err, ErrNotMounted):
		return errCodeNotMounted
	case errors.Is(err, ErrAlreadyMounted):
		return errCodeAlreadyMounted
	case errors.Is(err, ErrSessionClosed):
		return errCodeSessionClosed
	case errors.Is(err, ErrServerClosed):
		return errCodeServerClosed
	default:
		return errCodeUnknown
	}
}

func codeToError(code uint16, msg string) error {
	var base error
	switch code {
	case errCodeNotFound:
		base = fsmodel.ErrNotFound
	case errCodeExist:
		base = fsmodel.ErrExist
	case errCodeNotDir:
		base = fsmodel.ErrNotDir
	case errCodeIsDir:
		base = fsmodel.ErrIsDir
	case errCodeNotEmpty:
		base = fsmodel.ErrNotEmpty
	case errCodeInvalid:
		base = fsmodel.ErrInvalid
	case errCodePerm:
		base = fsmodel.ErrPerm
	case errCodeNotSupported:
		base = fsmodel.ErrNotSupported
	case errCodeNoData:
		base = fsmodel.ErrNoData
	case errCodeNoSpace:
		base = fsmodel.ErrNoSpace
	case errCodeStaleEpoch:
		base = fsmodel.ErrStaleEpoch
	case errCodeNameTooLong:
		base = fsmodel.ErrNameTooLong
	case errCodeTooManyLinks:
		base = fsmodel.ErrTooManyLinks
	case errCodeFileTooLarge:
		base = fsmodel.ErrFileTooLarge
	case errCodeInodeExhausted:
		base = fsmodel.ErrInodeExhausted
	case errCodeDiskMounted:
		base = fsmodel.ErrDiskMounted
	case errCodeDiskInGC:
		base = fsmodel.ErrDiskInGC
	case errCodeDiskInSync:
		base = fsmodel.ErrDiskInSync
	case errCodeClosed:
		base = fsmodel.ErrClosed
	case errCodeCanceled:
		base = context.Canceled
	case errCodeDeadlineExceeded:
		base = context.DeadlineExceeded
	case errCodeAuthFailed:
		base = ErrAuthFailed
	case errCodeAuthExpired:
		base = ErrAuthExpired
	case errCodeTokenReplayed:
		base = ErrTokenReplayed
	case errCodePeerMismatch:
		base = ErrPeerMismatch
	case errCodeAuthDenied:
		base = ErrAuthDenied
	case errCodeForceDenied:
		base = ErrForceDenied
	case errCodeProtocol:
		base = ErrProtocol
	case errCodeFrameTooLarge:
		base = ErrFrameTooLarge
	case errCodeNotMounted:
		base = ErrNotMounted
	case errCodeAlreadyMounted:
		base = ErrAlreadyMounted
	case errCodeSessionClosed:
		base = ErrSessionClosed
	case errCodeServerClosed:
		base = ErrServerClosed
	default:
		if msg == "" {
			return errors.New("wschan: remote error")
		}
		return errors.New(msg)
	}
	if msg == "" || msg == base.Error() {
		return base
	}
	return fmt.Errorf("%w: %s", base, msg)
}

func encodeErrorPayload(err error) []byte {
	code := errorToCode(err)
	msg := ""
	if err != nil {
		msg = err.Error()
		if len(msg) > 1024 {
			msg = msg[:1024]
		}
	}
	out := make([]byte, 4+len(msg))
	binary.BigEndian.PutUint16(out[0:2], code)
	binary.BigEndian.PutUint16(out[2:4], uint16(len(msg)))
	copy(out[4:], msg)
	return out
}

func decodeErrorPayload(raw []byte) error {
	if len(raw) < 4 {
		return ErrProtocol
	}
	code := binary.BigEndian.Uint16(raw[0:2])
	msgLen := int(binary.BigEndian.Uint16(raw[2:4]))
	if 4+msgLen > len(raw) {
		return ErrProtocol
	}
	return codeToError(code, string(raw[4:4+msgLen]))
}

const (
	poolTierSmall  = 64 << 10
	poolTierMedium = 512 << 10
	poolTierLarge  = MaxFramePayloadBytes
)

var (
	smallBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, poolTierSmall)
			return &b
		},
	}
	mediumBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, poolTierMedium)
			return &b
		},
	}
	largeBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, poolTierLarge)
			return &b
		},
	}
)

type pooledBuf struct {
	pool *sync.Pool
	raw  *[]byte
	data []byte
}

func getPooledBuf(size int) pooledBuf {
	if size == 0 {
		return pooledBuf{}
	}
	var pool *sync.Pool
	switch {
	case size <= poolTierSmall:
		pool = &smallBufPool
	case size <= poolTierMedium:
		pool = &mediumBufPool
	case size <= poolTierLarge:
		pool = &largeBufPool
	default:
		return pooledBuf{data: make([]byte, size)}
	}
	ptr, ok := pool.Get().(*[]byte)
	if !ok || ptr == nil || cap(*ptr) < size {
		return pooledBuf{data: make([]byte, size)}
	}
	return pooledBuf{
		pool: pool,
		raw:  ptr,
		data: (*ptr)[:size],
	}
}

func (b *pooledBuf) release() {
	if b.pool != nil && b.raw != nil {
		b.pool.Put(b.raw)
	}
	b.pool = nil
	b.raw = nil
	b.data = nil
}
