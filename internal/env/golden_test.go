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
