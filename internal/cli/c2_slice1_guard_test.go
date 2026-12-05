package cli

import (
	"encoding/json"
	"errors"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
)

func TestStep8_DiskGetAndQuotaErrorHints_ExposesInodesAndHints(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "inode-cli-disk", 16<<20, 4096)
	storage.disks[testDiskID1].UsedInodes = 12
	storage.disks[testDiskID1].MaxInodes = 1024
	setDiskStorageFake(rt, storage)

	code, out, errOut := runCLIWithRuntime(rt, "disk", "get", testDiskID1)
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Contains(t, out, "Used Inodes:    12")
	require.Contains(t, out, "Max Inodes:     1024")

	code, jsonOut, errOut := runCLIWithRuntime(rt, "disk", "get", testDiskID1, "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	var dj diskJSON
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &dj))
	require.Equal(t, uint64(12), dj.UsedInodes)
	require.Equal(t, uint64(1024), dj.MaxInodes)

	nospcErr := connect.NewError(connect.CodeResourceExhausted, errors.New("no space left"))
	detail, err := connect.NewErrorDetail(&errdetails.ErrorInfo{
		Domain: "bowl.storage",
		Reason: "ENOSPC",
	})
	require.NoError(t, err)
	nospcErr.AddDetail(detail)
	storage.forcedErr["MergeBranch"] = nospcErr

	code, _, errOut = runCLIWithRuntime(rt, "branch", "merge", "feat", "--into", "main", "-d", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "byte or inode quota exceeded")
	require.Contains(t, errOut, "bowl disk get "+testDiskID1)
}

func TestStep9_BranchMergeCLI_StripPrivBitsFlagDefaultFalseAndDisplaysStrippedCount(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "merge-cli-disk", 1<<30, 0)
	storage.seedBranch(testDiskID1, "feat", fakeCommitUUID(2), 0)
	setDiskStorageFake(rt, storage)

	code, _, errOut := runCLIWithRuntime(rt, "branch", "merge", "feat", "--into", "main", "-d", testDiskID1)
	require.Equal(t, 0, code, errOut)
	require.False(t, storage.lastMergeBranchReq.GetStripPrivBits())

	storage.mergeResponse = &storagev1.MergeBranchResponse{
		LcaCommitId:   fakeCommitUUID(1),
		CommitId:      fakeCommitUUID(3),
		FastForward:   false,
		WriterEpoch:   2,
		StrippedCount: 3,
	}

	code, out, errOut := runCLIWithRuntime(rt, "branch", "merge", "feat", "--into", "main", "--strip-priv-bits", "-d", testDiskID1)
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.True(t, storage.lastMergeBranchReq.GetStripPrivBits())
	require.Contains(t, out, "Stripped Priv: 3")

	code, jsonOut, errOut := runCLIWithRuntime(rt, "branch", "merge", "feat", "--into", "main", "--strip-priv-bits", "--json", "-d", testDiskID1)
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	var mergeJSON struct {
		StrippedCount uint64 `json:"stripped_count"`
	}
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &mergeJSON))
	require.Equal(t, uint64(3), mergeJSON.StrippedCount)

	code, dryOut, errOut := runCLIWithRuntime(rt, "branch", "merge", "feat", "--into", "main", "--strip-priv-bits", "--dry-run", "-d", testDiskID1)
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.True(t, storage.lastMergeBranchReq.GetStripPrivBits())
	require.True(t, storage.lastMergeBranchReq.GetDryRun())
	require.Contains(t, dryOut, "Stripped Priv: 3")
}
