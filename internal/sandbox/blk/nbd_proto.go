package blk

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
)

const (
	nbdRequestMagic uint32 = 0x25609513
	nbdReplyMagic   uint32 = 0x67446698

	nbdCmdRead  uint16 = 0
	nbdCmdWrite uint16 = 1
	nbdCmdDisc  uint16 = 2
	nbdCmdFlush uint16 = 3
	nbdCmdTrim  uint16 = 4

	nbdErrIO    uint32 = 5
	nbdErrInval uint32 = 22

	nbdWorkersPerConn = 32
)

type nbdReq struct {
	cmd     uint16
	handle  [8]byte
	off     int64
	length  int
	payload []byte
}

func serveNBD(rw io.ReadWriter, disk *COWDisk) error {
	reqCh := make(chan nbdReq, nbdWorkersPerConn)
	var (
		writeMu  sync.Mutex
		writeErr error
		wg       sync.WaitGroup
	)

	for range nbdWorkersPerConn {
		wg.Go(func() {
			buf := make([]byte, 16)
			for r := range reqCh {
				frame := buf[:16]
				var opErr error
				var repErr uint32
				switch r.cmd {
				case nbdCmdRead:
					if cap(buf) < 16+r.length {
						buf = alignSlice(make([]byte, r.length+2*BlockSize), BlockSize+r.length)[BlockSize-16:]
					}
					frame = buf[:16+r.length]
					opErr = disk.ReadAt(frame[16:], r.off)
				case nbdCmdWrite:
					opErr = disk.WriteAt(r.payload, r.off)
				case nbdCmdFlush:
					opErr = disk.Flush()
				case nbdCmdTrim:
					opErr = disk.Discard(r.off, int64(r.length))
				default:
					repErr = nbdErrInval
				}
				if opErr != nil {
					repErr = nbdErrIO
					frame = frame[:16]
				}
				binary.BigEndian.PutUint32(frame[0:4], nbdReplyMagic)
				binary.BigEndian.PutUint32(frame[4:8], repErr)
				copy(frame[8:16], r.handle[:])

				writeMu.Lock()
				if writeErr == nil {
					_, writeErr = rw.Write(frame)
				}
				writeMu.Unlock()
			}
		})
	}

	var reqHdr [28]byte
	var readErr error
	for {
		if _, err := io.ReadFull(rw, reqHdr[:]); err != nil {
			if !errors.Is(err, io.EOF) {
				readErr = err
			}
			break
		}
		if magic := binary.BigEndian.Uint32(reqHdr[0:4]); magic != nbdRequestMagic {
			readErr = fmt.Errorf("blk: invalid nbd request magic 0x%x", magic)
			break
		}
		cmd := binary.BigEndian.Uint16(reqHdr[6:8])
		if cmd == nbdCmdDisc {
			break
		}
		r := nbdReq{
			cmd:    cmd,
			handle: [8]byte(reqHdr[8:16]),
			off:    int64(binary.BigEndian.Uint64(reqHdr[16:24])),
			length: int(binary.BigEndian.Uint32(reqHdr[24:28])),
		}
		if cmd == nbdCmdWrite {
			r.payload = alignSlice(make([]byte, r.length+BlockSize), r.length)
			if _, err := io.ReadFull(rw, r.payload); err != nil {
				readErr = err
				break
			}
		}
		reqCh <- r
	}

	close(reqCh)
	wg.Wait()
	if readErr != nil {
		return readErr
	}
	return writeErr
}
