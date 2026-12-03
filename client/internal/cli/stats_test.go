package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/pkg/hostmount"
)

const sampleVFSStats = `vfs.read_bytes: 4096
vfs.write_bytes: 8192
op.lookup: calls=12 errors=1 total_ns=24000 avg_us=2.00
op.write: calls=4 errors=0 total_ns=40000 avg_us=10.00
`

func TestStats_GivenMountPointVirtualStatsFile_ThenOutputsRawAndJSONCleanly(t *testing.T) {
	mp := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(mp, ".stats"), []byte(sampleVFSStats), 0o444))

	code, out, errOut := runCLI("stats", mp)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Empty(t, errOut)
	require.Contains(t, out, "vfs.read_bytes: 4096")
	require.Contains(t, out, "op.lookup: calls=12")

	codeRaw, outRaw, errRaw := runCLI("stats", "--raw", mp)
	require.Equal(t, 0, codeRaw, "stderr=%s", errRaw)
	require.Equal(t, sampleVFSStats, outRaw)

	codeJSON, outJSON, errJSON := runCLI("--json", "stats", mp)
	require.Equal(t, 0, codeJSON, "stderr=%s", errJSON)
	require.Empty(t, errJSON)
	var parsed statsJSON
	require.NoError(t, json.Unmarshal([]byte(outJSON), &parsed))
	require.Equal(t, mp, parsed.MountPoint)
	require.Equal(t, uint64(4096), parsed.ReadBytes)
	require.Equal(t, uint64(8192), parsed.WriteBytes)
	require.Equal(t, uint64(12), parsed.Ops["lookup"].Calls)
	require.Equal(t, uint64(1), parsed.Ops["lookup"].Errors)
}

func TestStats_GivenNoMountPoint_ThenDiscoversSingleActiveMountViaHostUDS(t *testing.T) {
	mp := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(mp, ".stats"), []byte(sampleVFSStats), 0o444))

	daemon := &fakeHostMountDaemon{
		mounts: []hostmount.MountInfo{
			{MountID: "id-1", DiskID: testDiskID1, Branch: defaultBranch, MountPoint: mp},
		},
	}
	sockPath := startFakeHostMountUDS(t, daemon)

	code, out, errOut := runCLI("stats", "--host-socket", sockPath)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Contains(t, out, "vfs.write_bytes: 8192")
}

func TestStats_GivenConflictingFlagsOrLegacyAdminAddr_ThenReturnsExit2(t *testing.T) {
	mp := t.TempDir()

	code, _, errOut := runCLI("--json", "stats", "--raw", mp)
	require.Equal(t, 2, code)
	require.Contains(t, errOut, "cannot be used together")

	code2, _, errOut2 := runCLI("stats", "--admin-addr", "127.0.0.1:9999", mp)
	require.Equal(t, 2, code2)
	require.Contains(t, errOut2, "removed")
}
