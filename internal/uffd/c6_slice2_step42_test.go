package uffd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC6Step42_Policy_BansUFFDIOContinueAndWriteProtectAndValidatesPeerCreds(t *testing.T) {
	require.NoError(t, ValidateOp(OpCopy))
	require.NoError(t, ValidateOp(OpZeroPage))
	require.NoError(t, ValidateOp(OpMove))
	require.ErrorIs(t, ValidateOp(OpContinue), ErrForbiddenUFFDContinue)
	require.ErrorIs(t, ValidateOp(OpWriteProtect), ErrForbiddenUFFDWriteProtect)
	require.ErrorIs(t, ValidateOp(OpUnspecified), ErrInvalidConfig)

	policy := PeerPolicy{UID: 100001, GID: 100001, PID: 4242}
	require.NoError(t, policy.ValidatePeer(PeerCredentials{UID: 100001, GID: 100001, PID: 4242}))
	require.ErrorIs(t, policy.ValidatePeer(PeerCredentials{UID: 100002, GID: 100001, PID: 4242}), ErrPeerAuthFailed)
	require.ErrorIs(t, policy.ValidatePeer(PeerCredentials{UID: 100001, GID: 100002, PID: 4242}), ErrPeerAuthFailed)
	require.ErrorIs(t, policy.ValidatePeer(PeerCredentials{UID: 100001, GID: 100001, PID: 9999}), ErrPeerAuthFailed)

	uidOnlyPolicy := PeerPolicy{UID: 100001, GID: 100001}
	require.NoError(t, uidOnlyPolicy.ValidatePeer(PeerCredentials{UID: 100001, GID: 100001, PID: 7777}))
}

func TestC6Step42_RegionTable_ParsesFirecrackerJSONAndRejectsOutOfBoundsOrUnalignedFaults(t *testing.T) {
	raw := []byte(`[
		{"base_host_virt_addr": 1073741824, "size": 16384, "offset": 0, "page_size_kib": 4},
		{"base_host_virt_addr": 2147483648, "size": 8192, "offset": 16384, "page_size_kib": 4}
	]`)
	table, err := ParseMemoryRegions(raw)
	require.NoError(t, err)

	fileOff, pageSize, err := table.ResolveFault(1073741824 + 8192)
	require.NoError(t, err)
	require.Equal(t, uint64(8192), fileOff)
	require.Equal(t, uint64(4096), pageSize)

	fileOff, pageSize, err = table.ResolveFault(2147483648 + 4096)
	require.NoError(t, err)
	require.Equal(t, uint64(20480), fileOff)
	require.Equal(t, uint64(4096), pageSize)

	hostAddr, hostPageSize, ok := table.HostAddrForFileOffset(20480)
	require.True(t, ok)
	require.Equal(t, uint64(2147483648+4096), hostAddr)
	require.Equal(t, uint64(4096), hostPageSize)

	_, _, err = table.ResolveFault(1073741824 - 4096)
	require.ErrorIs(t, err, ErrFaultOutOfBounds)
	_, _, err = table.ResolveFault(1073741824 + 16384)
	require.ErrorIs(t, err, ErrFaultOutOfBounds)
	_, _, err = table.ResolveFault(1073741824 + 123)
	require.ErrorIs(t, err, ErrUnalignedFault)

	_, err = ParseMemoryRegions([]byte(`[
		{"base_host_virt_addr": 1073741824, "size": 8192, "offset": 0, "page_size_kib": 4},
		{"base_host_virt_addr": 1073745920, "size": 8192, "offset": 8192, "page_size_kib": 4}
	]`))
	require.ErrorIs(t, err, ErrInvalidRegion)
}

func TestC6Step42_LayerChain_ResolvesM0AndDiffLayersWithDirtyZeroShadowAndSparseZeroPages(t *testing.T) {
	baseData := make([]byte, 4*4096)
	copy(baseData[0:4], "BASE")
	copy(baseData[4096:4100], "OLD1")
	copy(baseData[8192:8196], "OLD2")

	diff1 := NewDiffMemoryLayer(map[uint64][]byte{
		4096: makePageWithPrefix(4096, "DIF1"),
		8192: make([]byte, 4096),
	}, 4096)
	diff2 := NewDiffMemoryLayer(map[uint64][]byte{
		4096: makePageWithPrefix(4096, "NEW2"),
	}, 4096)
	base := NewFullMemoryLayer(baseData)

	chain, err := NewLayerChain(diff2, diff1, base)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, chain.Close()) })

	buf := make([]byte, 4096)

	isZero, err := chain.ReadPage(0, buf)
	require.NoError(t, err)
	require.False(t, isZero)
	require.Equal(t, "BASE", string(buf[:4]))

	isZero, err = chain.ReadPage(4096, buf)
	require.NoError(t, err)
	require.False(t, isZero)
	require.Equal(t, "NEW2", string(buf[:4]))

	isZero, err = chain.ReadPage(8192, buf)
	require.NoError(t, err)
	require.True(t, isZero)

	isZero, err = chain.ReadPage(12288, buf)
	require.NoError(t, err)
	require.True(t, isZero)

	isZero, err = chain.ReadPage(65536, buf)
	require.NoError(t, err)
	require.True(t, isZero)
}

func TestC6Step42_FileLayer_Enforces0600SecurityPolicyNoSymlinkAndSparseDiffResolution(t *testing.T) {
	dir := t.TempDir()
	basePath := filepath.Join(dir, "m0.mem")
	diffPath := filepath.Join(dir, "d1.mem")
	insecurePath := filepath.Join(dir, "insecure.mem")
	symlinkPath := filepath.Join(dir, "link.mem")

	baseBytes := make([]byte, 3*4096)
	copy(baseBytes[0:4], "M0P0")
	copy(baseBytes[4096:4100], "M0P1")
	require.NoError(t, os.WriteFile(basePath, baseBytes, 0o600))
	require.NoError(t, os.Chmod(basePath, 0o600))

	diffFile, err := os.OpenFile(diffPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	require.NoError(t, diffFile.Truncate(3*4096))
	_, err = diffFile.WriteAt(makePageWithPrefix(4096, "D1P1"), 4096)
	require.NoError(t, err)
	require.NoError(t, diffFile.Close())
	require.NoError(t, os.Chmod(diffPath, 0o600))

	require.NoError(t, os.WriteFile(insecurePath, baseBytes, 0o644))
	require.NoError(t, os.Chmod(insecurePath, 0o644))
	require.NoError(t, os.Symlink(basePath, symlinkPath))

	modeOnlyPolicy := FileSecurityPolicy{RequireMode0600: true}
	_, err = OpenFileLayer(insecurePath, LayerKindFull, modeOnlyPolicy)
	require.ErrorIs(t, err, ErrInvalidSnapshotFile)

	_, err = OpenFileLayer(symlinkPath, LayerKindFull, modeOnlyPolicy)
	require.ErrorIs(t, err, ErrInvalidSnapshotFile)

	wrongOwnerPolicy := FileSecurityPolicy{
		RequireMode0600: true,
		ExpectedOwner:   &FileOwner{UID: ^uint32(0) - 1, GID: ^uint32(0) - 1},
	}
	_, err = OpenFileLayer(basePath, LayerKindFull, wrongOwnerPolicy)
	require.ErrorIs(t, err, ErrInvalidSnapshotFile)

	baseLayer, err := OpenFileLayer(basePath, LayerKindFull, modeOnlyPolicy)
	require.NoError(t, err)
	diffLayer, err := OpenFileLayer(diffPath, LayerKindDiff, modeOnlyPolicy)
	require.NoError(t, err)
	chain, err := NewLayerChain(diffLayer, baseLayer)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, chain.Close()) })

	buf := make([]byte, 4096)
	isZero, err := chain.ReadPage(0, buf)
	require.NoError(t, err)
	require.False(t, isZero)
	require.Equal(t, "M0P0", string(buf[:4]))

	isZero, err = chain.ReadPage(4096, buf)
	require.NoError(t, err)
	require.False(t, isZero)
	require.Equal(t, "D1P1", string(buf[:4]))

	isZero, err = chain.ReadPage(8192, buf)
	require.NoError(t, err)
	require.True(t, isZero)
}

func makePageWithPrefix(size int, prefix string) []byte {
	b := make([]byte, size)
	copy(b, prefix)
	return b
}
