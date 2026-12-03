package cli

import (
	"encoding/json"
	"fmt"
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

func TestStep34_Stats_GivenMissingHostUDS_WhenMountInfoHasSingleBowlMount_ThenAutoSelectsAndParsesFenceFields(t *testing.T) {
	mp := t.TempDir()
	fencedStats := "fenced: true\nfence_reason: wschan: session closed\nepoch: 3\n" + sampleVFSStats
	require.NoError(t, os.WriteFile(filepath.Join(mp, ".stats"), []byte(fencedStats), 0o444))
	t.Setenv(hostmount.EnvHostSocket, filepath.Join(t.TempDir(), "absent.sock"))

	rt := defaultCLIRuntime()
	setMountInfoContent(t, rt, fmt.Sprintf("50 1 0:50 / %s rw,nosuid,nodev - fuse.bowl bowl:%s@main rw\n", mp, testDiskID1))

	code, out, errOut := runCLIWithRuntime(rt, "stats")
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Contains(t, out, "fenced: true")
	require.Contains(t, out, "fence_reason: wschan: session closed")
	require.Contains(t, out, "epoch: 3")

	codeJSON, outJSON, errJSON := runCLIWithRuntime(rt, "--json", "stats")
	require.Equal(t, 0, codeJSON, "stderr=%s", errJSON)
	var parsed statsJSON
	require.NoError(t, json.Unmarshal([]byte(outJSON), &parsed))
	require.Equal(t, mp, parsed.MountPoint)
	require.True(t, parsed.Fenced)
	require.Equal(t, "wschan: session closed", parsed.FenceReason)
	require.Equal(t, uint64(3), parsed.Epoch)
}

func TestStep34_Stats_GivenMissingHostUDS_WhenMountInfoHasMultipleBowlMounts_ThenListsAllMountsClearly(t *testing.T) {
	mp1 := t.TempDir()
	mp2 := t.TempDir()
	t.Setenv(hostmount.EnvHostSocket, filepath.Join(t.TempDir(), "absent.sock"))

	rt := defaultCLIRuntime()
	setMountInfoContent(t, rt, fmt.Sprintf(
		"51 1 0:51 / %s rw - fuse.bowl bowl:%s@main rw\n52 1 0:52 / %s ro - fuse.bowl bowl:%s@main ro\n",
		mp1, testDiskID1, mp2, testDiskID1,
	))

	code, _, errOut := runCLIWithRuntime(rt, "stats")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, mp1)
	require.Contains(t, errOut, mp2)
	require.Contains(t, errOut, "multiple active")
}
