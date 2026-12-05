package guestproto

import (
	"encoding/binary"
	"fmt"
	"io"
)

const (
	magicByte0 = 'B'
	magicByte1 = 'G'
)

type Frame struct {
	Version  uint8
	Type     FrameType
	Flags    uint16
	StreamID uint64
	Payload  []byte
}

type Codec struct {
	MaxFrameBytes int
}

func NewCodec(maxFrameBytes int) *Codec {
	if maxFrameBytes <= 0 || maxFrameBytes > MaxFrameBytes {
		maxFrameBytes = MaxFrameBytes
	}
	return &Codec{MaxFrameBytes: maxFrameBytes}
}

func (c *Codec) effectiveMaxBytes() int {
	if c == nil || c.MaxFrameBytes <= 0 || c.MaxFrameBytes > MaxFrameBytes {
		return MaxFrameBytes
	}
	return c.MaxFrameBytes
}

func (c *Codec) WriteFrame(w io.Writer, f Frame) error {
	maxBytes := c.effectiveMaxBytes()
	if len(f.Payload) > maxBytes {
		return fmt.Errorf("%w: payload %d exceeds cap %d", ErrFrameTooLarge, len(f.Payload), maxBytes)
	}
	ver := f.Version
	if ver == 0 {
		ver = ProtocolVersion
	}
	if ver != ProtocolVersion {
		return fmt.Errorf("%w: %d", ErrUnsupportedVersion, ver)
	}

	var hdr [HeaderSize]byte
	hdr[0] = magicByte0
	hdr[1] = magicByte1
	hdr[2] = ver
	hdr[3] = byte(f.Type)
	binary.BigEndian.PutUint16(hdr[4:6], f.Flags)
	binary.BigEndian.PutUint16(hdr[6:8], 0)
	binary.BigEndian.PutUint64(hdr[8:16], f.StreamID)
	binary.BigEndian.PutUint32(hdr[16:20], uint32(len(f.Payload)))

	if err := writeAll(w, hdr[:]); err != nil {
		return err
	}
	if len(f.Payload) > 0 {
		if err := writeAll(w, f.Payload); err != nil {
			return err
		}
	}
	return nil
}

func (c *Codec) ReadFrame(r io.Reader) (Frame, error) {
	maxBytes := c.effectiveMaxBytes()
	var hdr [HeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, err
	}
	if hdr[0] != magicByte0 || hdr[1] != magicByte1 {
		return Frame{}, fmt.Errorf("%w: bad magic %q", ErrInvalidFrame, string(hdr[:2]))
	}
	ver := hdr[2]
	if ver != ProtocolVersion {
		return Frame{}, fmt.Errorf("%w: %d", ErrUnsupportedVersion, ver)
	}
	payloadLen := binary.BigEndian.Uint32(hdr[16:20])
	if uint64(payloadLen) > uint64(maxBytes) {
		return Frame{}, fmt.Errorf("%w: payload %d exceeds cap %d", ErrFrameTooLarge, payloadLen, maxBytes)
	}
	var payload []byte
	if payloadLen > 0 {
		payload = make([]byte, payloadLen)
		if _, err := io.ReadFull(r, payload); err != nil {
			return Frame{}, err
		}
	}
	return Frame{
		Version:  ver,
		Type:     FrameType(hdr[3]),
		Flags:    binary.BigEndian.Uint16(hdr[4:6]),
		StreamID: binary.BigEndian.Uint64(hdr[8:16]),
		Payload:  payload,
	}, nil
}

func writeAll(w io.Writer, buf []byte) error {
	for len(buf) > 0 {
		n, err := w.Write(buf)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		buf = buf[n:]
	}
	return nil
}
