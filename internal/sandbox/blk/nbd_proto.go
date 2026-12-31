package blk

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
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
)

func serveNBD(rw io.ReadWriter, disk *COWDisk) error {
	var req [28]byte
	var rep [16]byte
	var buf []byte
	binary.BigEndian.PutUint32(rep[0:4], nbdReplyMagic)

	for {
		if _, err := io.ReadFull(rw, req[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if magic := binary.BigEndian.Uint32(req[0:4]); magic != nbdRequestMagic {
			return fmt.Errorf("blk: invalid nbd request magic 0x%x", magic)
		}
		cmd := binary.BigEndian.Uint16(req[6:8])
		if cmd == nbdCmdDisc {
			return nil
		}
		off := int64(binary.BigEndian.Uint64(req[16:24]))
		length := int(binary.BigEndian.Uint32(req[24:28]))
		copy(rep[8:16], req[8:16])

		var opErr error
		var sendData bool
		var repErr uint32
		switch cmd {
		case nbdCmdRead:
			if cap(buf) < length {
				buf = make([]byte, length)
			}
			buf = buf[:length]
			opErr = disk.ReadAt(buf, off)
			sendData = opErr == nil
		case nbdCmdWrite:
			if cap(buf) < length {
				buf = make([]byte, length)
			}
			buf = buf[:length]
			if _, err := io.ReadFull(rw, buf); err != nil {
				return err
			}
			opErr = disk.WriteAt(buf, off)
		case nbdCmdFlush:
			opErr = disk.Flush()
		case nbdCmdTrim:
			opErr = disk.Discard(off, int64(length))
		default:
			repErr = nbdErrInval
		}

		if opErr != nil {
			repErr = nbdErrIO
		}
		binary.BigEndian.PutUint32(rep[4:8], repErr)
		if _, err := rw.Write(rep[:]); err != nil {
			return err
		}
		if sendData {
			if _, err := rw.Write(buf); err != nil {
				return err
			}
		}
	}
}
