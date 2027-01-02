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

type blockingReaderAt struct {
	data    []byte
	entered chan struct{}
	release chan struct{}
}

func (b *blockingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off == 0 {
		close(b.entered)
		<-b.release
	}
	return copy(p, b.data[off:]), nil
}

type recordWriteRW struct {
	io.ReadWriter
	sizes []int
}

func (r *recordWriteRW) Write(p []byte) (int, error) {
	r.sizes = append(r.sizes, len(p))
	return r.ReadWriter.Write(p)
}

func TestServeNBD_ConcurrentAndMergedReply(t *testing.T) {
	data := append(bytes.Repeat([]byte{0x11}, BlockSize), bytes.Repeat([]byte{0x22}, BlockSize)...)
	base := &blockingReaderAt{
		data:    data,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	d, err := openCOWDisk(base, int64(len(data)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	rec := &recordWriteRW{ReadWriter: server}
	errCh := make(chan error, 1)
	go func() { errCh <- serveNBD(rec, d) }()

	sendReq := func(cmd uint16, handle, off uint64, length uint32) {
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
	}
	readRep := func() (uint64, []byte) {
		t.Helper()
		buf := make([]byte, 16+BlockSize)
		if _, err := io.ReadFull(client, buf); err != nil {
			t.Fatal(err)
		}
		if got := binary.BigEndian.Uint32(buf[4:8]); got != 0 {
			t.Fatalf("reply error = %d, want 0", got)
		}
		return binary.BigEndian.Uint64(buf[8:16]), buf[16:]
	}

	sendReq(nbdCmdRead, 10, 0, BlockSize)
	<-base.entered
	sendReq(nbdCmdRead, 11, BlockSize, BlockSize)

	handle, got := readRep()
	if handle != 11 || !bytes.Equal(got, data[BlockSize:]) {
		t.Fatalf("first reply handle=%d mismatch", handle)
	}

	close(base.release)
	handle, got = readRep()
	if handle != 10 || !bytes.Equal(got, data[:BlockSize]) {
		t.Fatalf("second reply handle=%d mismatch", handle)
	}

	sendReq(nbdCmdDisc, 0, 0, 0)
	if err := <-errCh; err != nil {
		t.Fatalf("serveNBD returned error: %v", err)
	}

	if len(rec.sizes) != 2 || rec.sizes[0] != 16+BlockSize || rec.sizes[1] != 16+BlockSize {
		t.Fatalf("write sizes = %v, want [%d %d]", rec.sizes, 16+BlockSize, 16+BlockSize)
	}
}

func TestCOWDisk_ConcurrentNonBlockingIO(t *testing.T) {
	data := bytes.Repeat([]byte{0x11}, 3*BlockSize)
	base := &blockingReaderAt{
		data:    data,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	d, err := openCOWDisk(base, int64(len(data)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	buf0 := make([]byte, BlockSize)
	readErrCh := make(chan error, 1)
	go func() { readErrCh <- d.ReadAt(buf0, 0) }()
	<-base.entered

	written := bytes.Repeat([]byte{0x5A}, BlockSize)
	if err := d.WriteAt(written, BlockSize); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if usage, err := d.DeltaUsageBytes(); err != nil || usage == 0 {
		t.Fatalf("DeltaUsageBytes() = %d, %v; want > 0", usage, err)
	}
	got1 := make([]byte, BlockSize)
	if err := d.ReadAt(got1, BlockSize); err != nil || !bytes.Equal(got1, written) {
		t.Fatalf("ReadAt block 1 mismatch: err=%v", err)
	}
	if err := d.Discard(BlockSize, 2*BlockSize); err != nil {
		t.Fatal(err)
	}
	got12 := make([]byte, 2*BlockSize)
	if err := d.ReadAt(got12, BlockSize); err != nil || !bytes.Equal(got12, make([]byte, 2*BlockSize)) {
		t.Fatalf("ReadAt after Discard expected zeros: err=%v", err)
	}

	close(base.release)
	if err := <-readErrCh; err != nil || !bytes.Equal(buf0, data[:BlockSize]) {
		t.Fatalf("ReadAt block 0 mismatch: err=%v", err)
	}
}

func TestCOWDisk_FlushAfterOverwrite(t *testing.T) {
	base := bytes.Repeat([]byte{0x11}, 2*BlockSize)
	d, err := openCOWDisk(bytes.NewReader(base), int64(len(base)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.WriteAt(bytes.Repeat([]byte{0x22}, BlockSize), 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}

	second := bytes.Repeat([]byte{0x33}, BlockSize)
	if err := d.WriteAt(second, 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}

	got := make([]byte, BlockSize)
	if err := d.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, second) {
		t.Fatal("ReadAt mismatch after overwrite + Flush")
	}
}

func TestCOWDisk_ExportDelta(t *testing.T) {
	base := bytes.Repeat([]byte{0x11}, 8*BlockSize)
	d, err := openCOWDisk(bytes.NewReader(base), int64(len(base)), filepath.Join(t.TempDir(), "rootfs.delta"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	blk1 := bytes.Repeat([]byte{0xAA}, BlockSize)
	blk2 := bytes.Repeat([]byte{0xBB}, BlockSize)
	blk5 := bytes.Repeat([]byte{0xCC}, BlockSize)
	if err := d.WriteAt(append(blk1, blk2...), BlockSize); err != nil {
		t.Fatal(err)
	}
	if err := d.Discard(3*BlockSize, BlockSize); err != nil {
		t.Fatal(err)
	}
	if err := d.WriteAt(blk5, 5*BlockSize); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	runs, err := d.ExportDelta(&out)
	if err != nil {
		t.Fatalf("ExportDelta: %v", err)
	}
	wantRuns := []DeltaRun{
		{StartLBA: 1, BlockCount: 2},
		{StartLBA: 3, BlockCount: 1, Zeroed: true},
		{StartLBA: 5, BlockCount: 1},
	}
	if len(runs) != len(wantRuns) {
		t.Fatalf("runs = %+v, want %+v", runs, wantRuns)
	}
	for i := range wantRuns {
		if runs[i] != wantRuns[i] {
			t.Fatalf("run[%d] = %+v, want %+v", i, runs[i], wantRuns[i])
		}
	}
	wantBytes := append(append(bytes.Clone(blk1), blk2...), blk5...)
	if !bytes.Equal(out.Bytes(), wantBytes) {
		t.Fatalf("exported delta bytes mismatch")
	}
}

func TestCOWDisk_SaveAndReopen(t *testing.T) {
	dir := t.TempDir()
	deltaPath := filepath.Join(dir, "rootfs.delta")
	statePath := filepath.Join(dir, "rootfs.bitmap")
	base := bytes.Repeat([]byte{0x11}, 6*BlockSize)

	d, err := openCOWDisk(bytes.NewReader(base), int64(len(base)), deltaPath)
	if err != nil {
		t.Fatal(err)
	}
	blk1 := bytes.Repeat([]byte{0xAA}, BlockSize)
	if err := d.WriteAt(blk1, BlockSize); err != nil {
		t.Fatal(err)
	}
	if err := d.Discard(3*BlockSize, BlockSize); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := d.SaveState(statePath); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := reopenCOWDisk(bytes.NewReader(base), int64(len(base)), deltaPath, statePath)
	if err != nil {
		t.Fatalf("reopenCOWDisk: %v", err)
	}
	defer reopened.Close()

	got := make([]byte, len(base))
	if err := reopened.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	want := bytes.Clone(base)
	copy(want[BlockSize:2*BlockSize], blk1)
	clear(want[3*BlockSize : 4*BlockSize])
	if !bytes.Equal(got, want) {
		t.Fatal("reopened COWDisk contents mismatch")
	}

	blk4 := bytes.Repeat([]byte{0xCC}, BlockSize)
	if err := reopened.WriteAt(blk4, 4*BlockSize); err != nil {
		t.Fatal(err)
	}
	copy(want[4*BlockSize:5*BlockSize], blk4)
	if err := reopened.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("reopened COWDisk write mismatch")
	}
}
