package blk

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"path/filepath"
	"testing"
)

func TestCOWDisk_OneByteWriteDeltaUsage(t *testing.T) {
	base := bytes.Repeat([]byte{0xAA}, 16*BlockSize)
	d, err := openCOWDisk(bytes.NewReader(base), int64(len(base)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.WriteAt([]byte{0x55}, BlockSize); err != nil {
		t.Fatal(err)
	}
	usage, err := d.DeltaUsageBytes()
	if err != nil {
		t.Fatal(err)
	}
	if usage != BlockSize {
		t.Fatalf("DeltaUsageBytes() = %d, want %d", usage, BlockSize)
	}

	got := make([]byte, 2*BlockSize)
	if err := d.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	want := append([]byte(nil), base[:2*BlockSize]...)
	want[BlockSize] = 0x55
	if !bytes.Equal(got, want) {
		t.Fatal("ReadAt mismatch after 1-byte write")
	}
}

func TestCOWDisk_DiscardReadsZero(t *testing.T) {
	base := bytes.Repeat([]byte{0xBB}, 4*BlockSize)
	d, err := openCOWDisk(bytes.NewReader(base), int64(len(base)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.WriteAt(bytes.Repeat([]byte{0xCC}, BlockSize), BlockSize); err != nil {
		t.Fatal(err)
	}
	if err := d.Discard(BlockSize, 2*BlockSize); err != nil {
		t.Fatal(err)
	}

	got := make([]byte, len(base))
	if err := d.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	want := append([]byte(nil), base...)
	clear(want[BlockSize : 3*BlockSize])
	if !bytes.Equal(got, want) {
		t.Fatal("ReadAt mismatch after Discard")
	}

	if err := d.WriteAt([]byte{0x77}, BlockSize+10); err != nil {
		t.Fatal(err)
	}
	want[BlockSize+10] = 0x77
	if err := d.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("ReadAt mismatch after partial write on discarded block")
	}
}

func TestCOWDisk_NonAlignedRMW(t *testing.T) {
	base := make([]byte, 4*BlockSize)
	for i := range base {
		base[i] = byte(i % 251)
	}
	d, err := openCOWDisk(bytes.NewReader(base), int64(len(base)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	patch := make([]byte, 9000)
	for i := range patch {
		patch[i] = byte((i * 7) % 253)
	}
	const off = 100
	if err := d.WriteAt(patch, off); err != nil {
		t.Fatal(err)
	}

	want := append([]byte(nil), base...)
	copy(want[off:], patch)

	got := make([]byte, len(base))
	if err := d.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("ReadAt mismatch after non-aligned RMW write")
	}
}

func TestServeNBD_FrameLoop(t *testing.T) {
	base := bytes.Repeat([]byte{0x11}, 4*BlockSize)
	d, err := openCOWDisk(bytes.NewReader(base), int64(len(base)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	errCh := make(chan error, 1)
	go func() { errCh <- serveNBD(server, d) }()

	sendReq := func(cmd uint16, handle, off uint64, payload []byte, length uint32) {
		t.Helper()
		var req [28]byte
		binary.BigEndian.PutUint32(req[0:4], nbdRequestMagic)
		binary.BigEndian.PutUint16(req[6:8], cmd)
		binary.BigEndian.PutUint64(req[8:16], handle)
		binary.BigEndian.PutUint64(req[16:24], off)
		binary.BigEndian.PutUint32(req[24:28], length)
		if _, err := client.Write(req[:]); err != nil {
			t.Fatal(err)
		}
		if len(payload) > 0 {
			if _, err := client.Write(payload); err != nil {
				t.Fatal(err)
			}
		}
	}
	readRep := func(wantHandle uint64, dataLen int) []byte {
		t.Helper()
		var rep [16]byte
		if _, err := io.ReadFull(client, rep[:]); err != nil {
			t.Fatal(err)
		}
		if got := binary.BigEndian.Uint32(rep[0:4]); got != nbdReplyMagic {
			t.Fatalf("reply magic = 0x%x, want 0x%x", got, nbdReplyMagic)
		}
		if got := binary.BigEndian.Uint32(rep[4:8]); got != 0 {
			t.Fatalf("reply error = %d, want 0", got)
		}
		if got := binary.BigEndian.Uint64(rep[8:16]); got != wantHandle {
			t.Fatalf("reply handle = %d, want %d", got, wantHandle)
		}
		if dataLen == 0 {
			return nil
		}
		data := make([]byte, dataLen)
		if _, err := io.ReadFull(client, data); err != nil {
			t.Fatal(err)
		}
		return data
	}

	sendReq(nbdCmdRead, 1, 0, nil, BlockSize)
	if got := readRep(1, BlockSize); !bytes.Equal(got, base[:BlockSize]) {
		t.Fatal("NBD READ base mismatch")
	}

	written := bytes.Repeat([]byte{0x42}, BlockSize)
	sendReq(nbdCmdWrite, 2, BlockSize, written, BlockSize)
	readRep(2, 0)
	sendReq(nbdCmdFlush, 3, 0, nil, 0)
	readRep(3, 0)
	sendReq(nbdCmdRead, 4, BlockSize, nil, BlockSize)
	if got := readRep(4, BlockSize); !bytes.Equal(got, written) {
		t.Fatal("NBD READ after WRITE mismatch")
	}

	sendReq(nbdCmdTrim, 5, BlockSize, nil, BlockSize)
	readRep(5, 0)
	sendReq(nbdCmdRead, 6, BlockSize, nil, BlockSize)
	if got := readRep(6, BlockSize); !bytes.Equal(got, make([]byte, BlockSize)) {
		t.Fatal("NBD READ after TRIM expected zeros")
	}

	sendReq(nbdCmdDisc, 7, 0, nil, 0)
	if err := <-errCh; err != nil {
		t.Fatalf("serveNBD returned error: %v", err)
	}
}
