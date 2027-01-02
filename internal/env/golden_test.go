package env

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/starsrc/bowl/internal/objectstore"
)

func TestGoldenSnapshotReadVMStateAndMemPage(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	objects, err := objectstore.New(objectstore.Options{DataDir: filepath.Join(dir, "objects")})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	t.Cleanup(func() { _ = objects.Close() })

	vmPayload := []byte("vmstate-header-and-devices")
	vmPath := filepath.Join(dir, "vmstate")
	if err := os.WriteFile(vmPath, vmPayload, 0o600); err != nil {
		t.Fatalf("write vmstate: %v", err)
	}
	mem := make([]byte, 3*memPageSize)
	copy(mem[0:memPageSize], bytes.Repeat([]byte{0x11}, memPageSize))
	copy(mem[2*memPageSize:3*memPageSize], bytes.Repeat([]byte{0x22}, memPageSize))
	memPath := filepath.Join(dir, "mem")
	if err := os.WriteFile(memPath, mem, 0o600); err != nil {
		t.Fatalf("write mem: %v", err)
	}

	persisted, _, err := persistSnapshotArtifacts(ctx, objects, SnapshotResult{
		KernelID:    "sha256:k1",
		VMStatePath: vmPath,
		MemPath:     memPath,
	}, 4096)
	if err != nil {
		t.Fatalf("persistSnapshotArtifacts: %v", err)
	}

	snap := &GoldenSnapshot{
		VMStateExtents: persisted.vmStateExtents,
		MemExtents:     persisted.memExtents,
		objects:        objects,
	}

	gotVM, err := snap.ReadVMState(ctx)
	if err != nil || !bytes.Equal(gotVM, vmPayload) {
		t.Fatalf("ReadVMState = (%q, %v), want %q", gotVM, err, vmPayload)
	}

	buf := make([]byte, memPageSize)
	if ok, err := snap.ReadMemPage(ctx, buf, 0); err != nil || !ok || !bytes.Equal(buf, mem[0:memPageSize]) {
		t.Fatalf("ReadMemPage(0) = (ok=%v, err=%v)", ok, err)
	}
	if ok, err := snap.ReadMemPage(ctx, buf, memPageSize); err != nil || ok {
		t.Fatalf("ReadMemPage(4096) = (ok=%v, err=%v), want zero page", ok, err)
	}
	if ok, err := snap.ReadMemPage(ctx, buf, 2*memPageSize); err != nil || !ok || !bytes.Equal(buf, mem[2*memPageSize:3*memPageSize]) {
		t.Fatalf("ReadMemPage(8192) = (ok=%v, err=%v)", ok, err)
	}
}

func TestMergeDiskDeltaRuns(t *testing.T) {
	base := []DiskDeltaRun{
		{StartLBA: 10, BlockCount: 10, Key: "obj-a", ObjectOffset: 0},
		{StartLBA: 25, BlockCount: 2, Key: "obj-b", ObjectOffset: 4096},
	}
	overlay := []DiskDeltaRun{
		{StartLBA: 12, BlockCount: 3, Zeroed: true},
		{StartLBA: 18, BlockCount: 8, Key: "obj-c", ObjectOffset: 0},
	}
	got := mergeDiskDeltaRuns(base, overlay)
	want := []DiskDeltaRun{
		{StartLBA: 10, BlockCount: 2, Key: "obj-a", ObjectOffset: 0},
		{StartLBA: 12, BlockCount: 3, Zeroed: true},
		{StartLBA: 15, BlockCount: 3, Key: "obj-a", ObjectOffset: 5 * 4096},
		{StartLBA: 18, BlockCount: 8, Key: "obj-c", ObjectOffset: 0},
		{StartLBA: 26, BlockCount: 1, Key: "obj-b", ObjectOffset: 2 * 4096},
	}
	if len(got) != len(want) {
		t.Fatalf("len(got) = %d, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}
