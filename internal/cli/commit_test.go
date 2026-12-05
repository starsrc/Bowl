package cli

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
)

func TestCommit_GivenValidationErrors_ReturnsExit2(t *testing.T) {
	t.Setenv(EnvDiskID, "")

	requireCLIError2(t, "bowl commit [command]", "commit")
	requireCLIError2(t, "disk ID is required", "commit", "list")
	requireCLIError2(t, "cannot be used together", "commit", "create", "-d", testDiskID1, "-q", "--json")
	requireCLIError2(t, "cannot be used together", "commit", "list", "-d", testDiskID1, "-q", "--json")
	requireCLIError2(t, "invalid --kind", "commit", "list", "-d", testDiskID1, "--kind", "bogus")
	requireCLIError2(t, "invalid --kind", "commit", "list", "-d", testDiskID1, "--kind", "fork")
	requireCLIError2(t, "must be an integer in [1, 1000]", "commit", "list", "-d", testDiskID1, "--limit", "0")
	requireCLIError2(t, "must be an integer in [1, 1000]", "commit", "list", "-d", testDiskID1, "--limit", "1001")
	requireCLIError2(t, "accepts 1 arg(s), received 0", "commit", "delete", "-d", testDiskID1)
	requireCLIError2(t, "invalid commit-id", "commit", "delete", "0", "-d", testDiskID1)
	requireCLIError2(t, "invalid commit-id", "commit", "delete", "not-num", "-d", testDiskID1)
}

func TestCommit_GivenCRUDAndPrune_HandlesQuietJSONAndFilters(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "commit-disk", 1<<30, 0)
	storage.seedBranch(testDiskID1, "feat", fakeCommitUUID(1), 0)
	storage.pruneReclaimedCount = 3
	setDiskStorageFake(rt, storage)

	code, qOut, errOut := runCLIWithRuntime(rt, "commit", "create", "-d", testDiskID1, "--branch", "feat", "-m", "checkpoint", "-q")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Equal(t, fakeCommitUUID(2)+"\n", qOut)
	require.Equal(t, "feat", storage.lastCreateCommitReq.GetBranch())
	require.Equal(t, "checkpoint", storage.lastCreateCommitReq.GetMessage())

	storage.seedCommit(&storagev1.Commit{
		DiskId:    testDiskID1,
		CommitId:  fakeCommitUUID(5),
		ParentId:  fakeCommitUUID(2),
		Kind:      storagev1.CommitKind_COMMIT_KIND_MERGE,
		Message:   "merge feat",
		CreatedAt: timestamppb.New(time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)),
	})

	code, listQuietOut, errOut := runCLIWithRuntime(rt, "commit", "ls", "-d", testDiskID1, "-q")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Equal(t, fakeCommitUUID(5)+"\n"+fakeCommitUUID(2)+"\n"+fakeCommitUUID(1)+"\n", listQuietOut)

	code, filteredOut, errOut := runCLIWithRuntime(rt, "commit", "list", "-d", testDiskID1, "--kind", "init", "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	var listRes commitListJSON
	require.NoError(t, json.Unmarshal([]byte(filteredOut), &listRes))
	require.Len(t, listRes.Commits, 1)
	require.Equal(t, fakeCommitUUID(1), listRes.Commits[0].CommitID)
	require.Equal(t, "init", listRes.Commits[0].Kind)

	setDiskStdin(rt, strings.NewReader("n\n"))
	code, _, errOut = runCLIWithRuntime(rt, "commit", "rm", fakeCommitUUID(5), "-d", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "Operation canceled")
	require.Zero(t, storage.deleteCommitCalls)

	code, delOut, errOut := runCLIWithRuntime(rt, "commit", "delete", fakeCommitUUID(5), "-d", testDiskID1, "-y", "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	var delRes commitDeleteJSON
	require.NoError(t, json.Unmarshal([]byte(delOut), &delRes))
	require.Equal(t, fakeCommitUUID(5), delRes.CommitID)
	require.True(t, delRes.Deleted)

	code, pruneOut, errOut := runCLIWithRuntime(rt, "commit", "prune", "-d", testDiskID1, "-y")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Contains(t, pruneOut, "Pruned 3 unreachable commit(s)")

	code, pruneJSONOut, errOut := runCLIWithRuntime(rt, "commit", "prune", "-d", testDiskID1, "-y", "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	var pruneRes commitPruneJSON
	require.NoError(t, json.Unmarshal([]byte(pruneJSONOut), &pruneRes))
	require.Equal(t, uint32(3), pruneRes.ReclaimedCount)
}
