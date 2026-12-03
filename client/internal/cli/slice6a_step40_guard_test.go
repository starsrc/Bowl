package cli

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/pkg/hostmount"
)

func newConnectErrorWithReason(code connect.Code, msg, reason string) error {
	err := connect.NewError(code, errors.New(msg))
	if detail, dErr := connect.NewErrorDetail(&errdetails.ErrorInfo{
		Reason: reason,
		Domain: "bowl.storage",
	}); dErr == nil {
		err.AddDetail(detail)
	}
	return err
}

func TestStep40_CLIDiskCreateGetList_GivenRootFSAndWorkspace_ValidatesAndDisplaysKindAndVirtualSize(t *testing.T) {
	requireCLIError2(t, "invalid --kind", "disk", "create", "--size", "1GiB", "--kind", "block")
	requireCLIError2(t, "--virtual-size is required", "disk", "create", "--size", "1GiB", "--kind", "rootfs")
	requireCLIError2(t, "--virtual-size cannot be set", "disk", "create", "--size", "1GiB", "--kind", "workspace", "--virtual-size", "10GiB")
	requireCLIError2(t, "512-byte aligned", "disk", "create", "--size", "1GiB", "--kind", "rootfs", "--virtual-size", "4097B")
	requireCLIError2(t, "at least 4096", "disk", "create", "--size", "1GiB", "--kind", "rootfs", "--virtual-size", "2048B")

	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	setDiskStorageFake(rt, storage)

	code, wsOut, errOut := runCLIWithRuntime(rt, "disk", "create", "--size", "1GiB", "--name", "ws1")
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Contains(t, wsOut, "Kind:")
	require.Contains(t, wsOut, "workspace")

	code, rootfsJSON, errOut := runCLIWithRuntime(rt, "--json", "disk", "create", "--size", "64MiB", "--kind", "rootfs", "--virtual-size", "10GiB", "--name", "img1")
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Empty(t, errOut)

	var dj diskJSON
	require.NoError(t, json.Unmarshal([]byte(rootfsJSON), &dj))
	require.Equal(t, "rootfs", dj.Kind)
	require.Equal(t, uint64(10<<30), dj.VirtualSizeBytes)
	require.Equal(t, uint64(64<<20), dj.MaxBytes)

	code, getOut, errOut := runCLIWithRuntime(rt, "disk", "get", dj.DiskID)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Contains(t, getOut, "Kind:")
	require.Contains(t, getOut, "rootfs")
	require.Contains(t, getOut, "Virtual Size:")
	require.Contains(t, getOut, "10.00 GiB")

	code, listOut, errOut := runCLIWithRuntime(rt, "disk", "list")
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Contains(t, listOut, "KIND")
	require.Contains(t, listOut, "VIRTUAL SIZE")
	require.Contains(t, listOut, "rootfs")
	require.Contains(t, listOut, "workspace")
	require.Contains(t, listOut, "10.00 GiB")
}

func TestStep40_CLIRootFSOpaqueErrors_GivenMergeDiffAndMountFailures_EmitActionableMessages(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "vm-rootfs", 64<<20, 0)
	storage.disks[testDiskID1].Kind = storagev1.DiskKind_DISK_KIND_ROOTFS
	storage.disks[testDiskID1].VirtualSizeBytes = 10 << 30
	setDiskStorageFake(rt, storage)

	storage.forcedErr["MergeBranch"] = newConnectErrorWithReason(
		connect.CodeFailedPrecondition,
		"rootfs disks are opaque block images",
		"EDISKKIND",
	)
	code, _, errOut := runCLIWithRuntime(rt, "branch", "merge", "feat", "-d", testDiskID1, "--into", "main")
	require.Equal(t, 1, code)
	require.Contains(t, strings.ToLower(errOut), "rootfs")
	require.Contains(t, errOut, "--strategy ours")
	require.Contains(t, errOut, "--strategy theirs")
	require.Contains(t, strings.ToLower(errOut), "replaces")
	require.NotContains(t, errOut, "bowl diff")
	require.NotContains(t, errOut, "--resolve")

	code, _, errOut = runCLIWithRuntime(rt, "branch", "merge", "feat", "-d", testDiskID1, "--into", "main", "--resolve", "a=ours")
	require.Equal(t, 1, code)
	require.Contains(t, strings.ToLower(errOut), "rootfs")
	require.Contains(t, errOut, "--strategy ours")
	require.NotContains(t, errOut, "bowl diff")

	storage.forcedErr["DiffBranches"] = newConnectErrorWithReason(
		connect.CodeFailedPrecondition,
		"Diff is not supported on rootfs disks",
		"EDISKKIND",
	)
	code, _, errOut = runCLIWithRuntime(rt, "diff", "-d", testDiskID1, "main..feat")
	require.Equal(t, 1, code)
	require.Contains(t, strings.ToLower(errOut), "rootfs")
	require.Contains(t, strings.ToLower(errOut), "opaque")

	daemon := &fakeHostMountDaemon{
		mountErr: &hostmount.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       hostmount.CodeInvalidArgument,
			Message:    "engine: operation not supported for disk kind: rootfs disk cannot be mounted via POSIX FUSE; use 'bowl blk attach' instead",
		},
	}
	sockPath := startFakeHostMountUDS(t, daemon)
	code, _, errOut = runCLIWithRuntime(rt, "mount", testDiskID1, t.TempDir(), "--host-socket", sockPath)
	require.Equal(t, 1, code)
	require.Contains(t, strings.ToLower(errOut), "rootfs")
	require.Contains(t, errOut, "bowl blk attach")
}
