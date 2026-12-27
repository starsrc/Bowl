package ext4blk

import (
	"fmt"
	"io"
	"os"
	"sync"
	"unsafe"
)

const (
	directIOAlign      = 4096
	directIOBounceSize = 1 << 20
)

var (
	rmwBufPool = sync.Pool{
		New: func() any {
			b := allocAligned4K(directIOAlign)
			return &b
		},
	}
	bounceBufPool = sync.Pool{
		New: func() any {
			b := allocAligned4K(directIOBounceSize)
			return &b
		},
	}
)

type rmwBuffer struct {
	poolPtr *[]byte
	buf     []byte
}

func (r *rmwBuffer) get(blockSize int64) []byte {
	if r.buf != nil {
		return r.buf
	}
	if blockSize == directIOAlign {
		r.poolPtr = rmwBufPool.Get().(*[]byte)
		r.buf = *r.poolPtr
		return r.buf
	}
	r.buf = allocAligned4K(int(blockSize))
	return r.buf
}

func (r *rmwBuffer) release() {
	if r.poolPtr != nil {
		rmwBufPool.Put(r.poolPtr)
		r.poolPtr = nil
	}
	r.buf = nil
}

func isAligned4K(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	return (uintptr(unsafe.Pointer(&b[0])) & (directIOAlign - 1)) == 0
}

func allocAligned4K(size int) []byte {
	if size <= 0 {
		return nil
	}
	raw := make([]byte, size+directIOAlign)
	rem := int(uintptr(unsafe.Pointer(&raw[0])) & (directIOAlign - 1))
	off := 0
	if rem != 0 {
		off = directIOAlign - rem
	}
	return raw[off : off+size : off+size]
}

func createTempDeltaFile(dir, prefix string, directIO bool) (*os.File, error) {
	f, err := os.CreateTemp(dir, prefix+"-*.delta")
	if err != nil {
		return nil, fmt.Errorf("create temp delta file: %w", err)
	}
	if !directIO {
		return f, nil
	}
	if err := enableDirectIO(f); err != nil {
		name := f.Name()
		_ = f.Close()
		_ = os.Remove(name)
		return nil, fmt.Errorf("enable direct io on delta file %s: %w", name, err)
	}
	return f, nil
}

func readDeltaRange(f *os.File, dst []byte, off int64, directIO bool) error {
	if len(dst) == 0 {
		return nil
	}
	if !directIO || isAligned4K(dst) {
		return readExactDelta(f, dst, off)
	}
	if len(dst) <= directIOAlign {
		ptr := rmwBufPool.Get().(*[]byte)
		defer rmwBufPool.Put(ptr)
		buf := (*ptr)[:len(dst)]
		if err := readExactDelta(f, buf, off); err != nil {
			return err
		}
		copy(dst, buf)
		return nil
	}
	ptr := bounceBufPool.Get().(*[]byte)
	defer bounceBufPool.Put(ptr)
	bounce := *ptr
	for done := 0; done < len(dst); {
		chunk := min(len(dst)-done, len(bounce))
		if err := readExactDelta(f, bounce[:chunk], off+int64(done)); err != nil {
			return err
		}
		copy(dst[done:done+chunk], bounce[:chunk])
		done += chunk
	}
	return nil
}

func writeDeltaRange(f *os.File, src []byte, off int64, directIO bool) error {
	if len(src) == 0 {
		return nil
	}
	if !directIO || isAligned4K(src) {
		return writeExactDelta(f, src, off)
	}
	if len(src) <= directIOAlign {
		ptr := rmwBufPool.Get().(*[]byte)
		defer rmwBufPool.Put(ptr)
		buf := (*ptr)[:len(src)]
		copy(buf, src)
		return writeExactDelta(f, buf, off)
	}
	ptr := bounceBufPool.Get().(*[]byte)
	defer bounceBufPool.Put(ptr)
	bounce := *ptr
	for done := 0; done < len(src); {
		chunk := min(len(src)-done, len(bounce))
		copy(bounce[:chunk], src[done:done+chunk])
		if err := writeExactDelta(f, bounce[:chunk], off+int64(done)); err != nil {
			return err
		}
		done += chunk
	}
	return nil
}

func readExactDelta(f *os.File, buf []byte, off int64) error {
	n, err := f.ReadAt(buf, off)
	if err != nil {
		return err
	}
	if n != len(buf) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func writeExactDelta(f *os.File, buf []byte, off int64) error {
	n, err := f.WriteAt(buf, off)
	if err != nil {
		return err
	}
	if n != len(buf) {
		return io.ErrShortWrite
	}
	return nil
}
