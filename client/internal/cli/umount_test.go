package cli

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/pkg/hostmount"
)

func TestUmount_GivenHostUDS_WhenUnmounting_ThenSendsUDSRequestAndPrintsLocalFlushCopy(t *testing.T) {
	daemon := &fakeHostMountDaemon{}
	sockPath := startFakeHostMountUDS(t, daemon)
	mp := t.TempDir()

	code, out, errOut := runCLI("umount", "--host-socket", sockPath, mp)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Empty(t, out)
	require.Contains(t, errOut, "Flushing local writes")
	require.NotContains(t, errOut, "Syncing to cloud")
	require.Equal(t, 1, daemon.unmountCalls)
	require.Equal(t, mp, daemon.lastUnmountReq.MountPoint)
	require.False(t, daemon.lastUnmountReq.Force)

	code2, jsonOut, errOut2 := runCLI("--json", "unmount", "--host-socket", sockPath, "-f", mp)
	require.Equal(t, 0, code2, "stderr=%s", errOut2)
	require.NotContains(t, errOut2, "Syncing to cloud")
	require.True(t, daemon.lastUnmountReq.Force)

	var resp hostmount.UnmountResponse
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &resp))
	require.True(t, resp.Unmounted)
	require.Equal(t, mp, resp.MountPoint)
}

func TestUmount_GivenBusyOrUntrackedErrors_ThenPrintsClearActionableHint(t *testing.T) {
	mp := t.TempDir()

	t.Run("BusyMountHintsForce", func(t *testing.T) {
		daemon := &fakeHostMountDaemon{
			unmountErr: &hostmount.APIError{
				StatusCode: http.StatusConflict,
				Code:       hostmount.CodeBusy,
				Message:    "device or resource busy",
			},
		}
		sockPath := startFakeHostMountUDS(t, daemon)
		code, out, errOut := runCLI("umount", "--host-socket", sockPath, mp)
		require.Equal(t, 1, code)
		require.Empty(t, out)
		require.Contains(t, errOut, "--force")
	})

	t.Run("UntrackedMountReturnsClearNotFound", func(t *testing.T) {
		daemon := &fakeHostMountDaemon{
			unmountErr: &hostmount.APIError{
				StatusCode: http.StatusNotFound,
				Code:       hostmount.CodeNotFound,
				Message:    "vfs: mount not found",
			},
		}
		sockPath := startFakeHostMountUDS(t, daemon)
		code, out, errOut := runCLI("umount", "--host-socket", sockPath, mp)
		require.Equal(t, 1, code)
		require.Empty(t, out)
		require.Contains(t, errOut, "not an active bowl mount")
	})

	t.Run("MissingSocketHintsHostSocket", func(t *testing.T) {
		missingSock := filepath.Join(t.TempDir(), "missing.sock")
		code, out, errOut := runCLI("umount", "--host-socket", missingSock, mp)
		require.Equal(t, 1, code)
		require.Empty(t, out)
		require.Contains(t, errOut, "--host-socket")
	})
}
