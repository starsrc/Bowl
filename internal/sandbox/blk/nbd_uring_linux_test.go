//go:build linux

package blk

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func nbdTestPair(t *testing.T) (client, server *os.File) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	client = os.NewFile(uintptr(fds[0]), "nbd-test-client")
	server = os.NewFile(uintptr(fds[1]), "nbd-test-server")
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return client, server
}

func sendNBDReq(t *testing.T, w io.Writer, cmd uint16, handle, off uint64, payload []byte, length uint32) {
	t.Helper()
	var req [28]byte
	binary.BigEndian.PutUint32(req[0:4], nbdRequestMagic)
	binary.BigEndian.PutUint16(req[6:8], cmd)
	binary.BigEndian.PutUint64(req[8:16], handle)
	binary.BigEndian.PutUint64(req[16:24], off)
	binary.BigEndian.PutUint32(req[24:28], length)
	if _, err := w.Write(req[:]); err != nil {
		t.Fatal(err)
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			t.Fatal(err)
		}
	}
}

func readNBDRep(t *testing.T, r io.Reader, dataLen int) (uint64, []byte) {
	t.Helper()
	var rep [16]byte
	if _, err := io.ReadFull(r, rep[:]); err != nil {
		t.Fatal(err)
	}
	if got := binary.BigEndian.Uint32(rep[0:4]); got != nbdReplyMagic {
		t.Fatalf("reply magic = 0x%x, want 0x%x", got, nbdReplyMagic)
	}
	if got := binary.BigEndian.Uint32(rep[4:8]); got != 0 {
		t.Fatalf("reply error = %d, want 0", got)
	}
	handle := binary.BigEndian.Uint64(rep[8:16])
	if dataLen == 0 {
		return handle, nil
	}
	data := make([]byte, dataLen)
	if _, err := io.ReadFull(r, data); err != nil {
		t.Fatal(err)
	}
	return handle, data
}

func TestServeNBDConn_ReadWriteFlushTrimRMW(t *testing.T) {
	const totalBlocks = 128
	base := make([]byte, totalBlocks*BlockSize)
	for i := range base {
		base[i] = byte((i*31 + 7) & 0xff)
	}
	want := append([]byte(nil), base...)

	d, err := openCOWDisk(bytes.NewReader(base), int64(len(base)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	client, server := nbdTestPair(t)
	errCh := make(chan error, 1)
	go func() { errCh <- serveNBDConn(server, d) }()

	sendNBDReq(t, client, nbdCmdRead, 1, 0, nil, BlockSize)
	if h, got := readNBDRep(t, client, BlockSize); h != 1 || !bytes.Equal(got, want[:BlockSize]) {
		t.Fatalf("clean read mismatch: handle=%d", h)
	}

	w1 := bytes.Repeat([]byte{0x42}, BlockSize)
	sendNBDReq(t, client, nbdCmdWrite, 2, BlockSize, w1, BlockSize)
	if h, _ := readNBDRep(t, client, 0); h != 2 {
		t.Fatalf("write handle = %d, want 2", h)
	}
	copy(want[BlockSize:2*BlockSize], w1)

	sendNBDReq(t, client, nbdCmdFlush, 3, 0, nil, 0)
	if h, _ := readNBDRep(t, client, 0); h != 3 {
		t.Fatalf("flush handle = %d, want 3", h)
	}

	sendNBDReq(t, client, nbdCmdRead, 4, BlockSize, nil, BlockSize)
	if h, got := readNBDRep(t, client, BlockSize); h != 4 || !bytes.Equal(got, want[BlockSize:2*BlockSize]) {
		t.Fatalf("dirty read mismatch: handle=%d", h)
	}

	const largeOff = 16 * BlockSize
	const largeLen = 80 * BlockSize
	largeBuf := make([]byte, largeLen)
	for i := range largeBuf {
		largeBuf[i] = byte((i*17 + 3) & 0xff)
	}
	sendNBDReq(t, client, nbdCmdWrite, 5, largeOff, largeBuf, largeLen)
	if h, _ := readNBDRep(t, client, 0); h != 5 {
		t.Fatalf("large write handle = %d, want 5", h)
	}
	copy(want[largeOff:largeOff+largeLen], largeBuf)

	sendNBDReq(t, client, nbdCmdRead, 6, largeOff, nil, largeLen)
	if h, got := readNBDRep(t, client, largeLen); h != 6 || !bytes.Equal(got, want[largeOff:largeOff+largeLen]) {
		t.Fatalf("large dirty read mismatch: handle=%d", h)
	}

	const rmwOff = 2*BlockSize + 123
	rmwPatch := make([]byte, 5000)
	for i := range rmwPatch {
		rmwPatch[i] = byte((i*13 + 9) & 0xff)
	}
	sendNBDReq(t, client, nbdCmdWrite, 7, rmwOff, rmwPatch, uint32(len(rmwPatch)))
	if h, _ := readNBDRep(t, client, 0); h != 7 {
		t.Fatalf("rmw write handle = %d, want 7", h)
	}
	copy(want[rmwOff:rmwOff+len(rmwPatch)], rmwPatch)

	sendNBDReq(t, client, nbdCmdRead, 8, rmwOff, nil, uint32(len(rmwPatch)))
	if h, got := readNBDRep(t, client, len(rmwPatch)); h != 8 || !bytes.Equal(got, want[rmwOff:rmwOff+len(rmwPatch)]) {
		t.Fatalf("unaligned read mismatch: handle=%d", h)
	}

	sendNBDReq(t, client, nbdCmdTrim, 9, 4*BlockSize, nil, 2*BlockSize)
	if h, _ := readNBDRep(t, client, 0); h != 9 {
		t.Fatalf("trim handle = %d, want 9", h)
	}
	clear(want[4*BlockSize : 6*BlockSize])

	sendNBDReq(t, client, nbdCmdRead, 10, 0, nil, 7*BlockSize)
	if h, got := readNBDRep(t, client, 7*BlockSize); h != 10 || !bytes.Equal(got, want[:7*BlockSize]) {
		t.Fatalf("mixed read mismatch: handle=%d", h)
	}

	sendNBDReq(t, client, nbdCmdRead, 11, 0, nil, 0)
	if h, _ := readNBDRep(t, client, 0); h != 11 {
		t.Fatalf("zero read handle = %d, want 11", h)
	}
	sendNBDReq(t, client, nbdCmdWrite, 12, 0, nil, 0)
	if h, _ := readNBDRep(t, client, 0); h != 12 {
		t.Fatalf("zero write handle = %d, want 12", h)
	}

	const batchN = 8
	for i := range batchN {
		off := uint64((16 + i) * BlockSize)
		sendNBDReq(t, client, nbdCmdRead, uint64(100+i), off, nil, BlockSize)
	}
	seen := make(map[uint64]bool, batchN)
	for range batchN {
		h, got := readNBDRep(t, client, BlockSize)
		i := int(h - 100)
		off := (16 + i) * BlockSize
		if !bytes.Equal(got, want[off:off+BlockSize]) {
			t.Fatalf("pipelined read mismatch for handle=%d", h)
		}
		seen[h] = true
	}
	if len(seen) != batchN {
		t.Fatalf("seen %d replies, want %d", len(seen), batchN)
	}

	sendNBDReq(t, client, nbdCmdDisc, 999, 0, nil, 0)
	if err := <-errCh; err != nil {
		t.Fatalf("serveNBDConn returned error: %v", err)
	}
}

func TestServeNBDConn_ShutdownCleanExit(t *testing.T) {
	base := bytes.Repeat([]byte{0xAA}, 8*BlockSize)
	d, err := openCOWDisk(bytes.NewReader(base), int64(len(base)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	client, server := nbdTestPair(t)
	errCh := make(chan error, 1)
	go func() { errCh <- serveNBDConn(server, d) }()

	sendNBDReq(t, client, nbdCmdRead, 1, 0, nil, BlockSize)
	if h, got := readNBDRep(t, client, BlockSize); h != 1 || !bytes.Equal(got, base[:BlockSize]) {
		t.Fatalf("pre-shutdown read mismatch: handle=%d", h)
	}

	if err := unix.Shutdown(int(server.Fd()), unix.SHUT_RDWR); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("serveNBDConn after SHUT_RDWR returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serveNBDConn hung after SHUT_RDWR")
	}
}

func TestServeNBDConn_ConcurrentMultiConn(t *testing.T) {
	base := bytes.Repeat([]byte{0x33}, 64*BlockSize)
	d, err := openCOWDisk(bytes.NewReader(base), int64(len(base)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	var wg sync.WaitGroup
	for c := range 2 {
		client, server := nbdTestPair(t)
		errCh := make(chan error, 1)
		go func() { errCh <- serveNBDConn(server, d) }()

		wg.Go(func() {
			payload := bytes.Repeat([]byte{byte(0x50 + c)}, BlockSize)
			for i := range 16 {
				off := uint64((c*16 + i) * BlockSize)
				sendNBDReq(t, client, nbdCmdWrite, uint64(i+1), off, payload, BlockSize)
				readNBDRep(t, client, 0)
				sendNBDReq(t, client, nbdCmdRead, uint64(i+100), off, nil, BlockSize)
				if _, got := readNBDRep(t, client, BlockSize); !bytes.Equal(got, payload) {
					t.Errorf("conn %d block %d mismatch", c, i)
				}
			}
			sendNBDReq(t, client, nbdCmdFlush, 200, 0, nil, 0)
			readNBDRep(t, client, 0)
			sendNBDReq(t, client, nbdCmdDisc, 201, 0, nil, 0)
			if err := <-errCh; err != nil {
				t.Errorf("conn %d err: %v", c, err)
			}
		})
	}
	wg.Wait()
}
