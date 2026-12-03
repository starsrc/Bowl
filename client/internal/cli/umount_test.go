package cli

import (
	"context"
	"encoding/json"
	"fmt"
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

func TestStep34_Umount_GivenMissingHostUDSAndBowlMountInfo_WhenUnmounting_ThenFallsBackToLocalFUSE(t *testing.T) {
	mp := t.TempDir()
	missingSock := filepath.Join(t.TempDir(), "absent.sock")
	t.Setenv(hostmount.EnvHostSocket, missingSock)

	rt := defaultCLIRuntime()
	setMountInfoContent(t, rt, fmt.Sprintf("42 1 0:42 / %s rw,nosuid,nodev - fuse.bowl bowl:%s@main rw\n", mp, testDiskID1))

	var calls []struct {
		mp    string
		force bool
	}
	rt.localFUSEUnmount = func(_ context.Context, mountPoint string, force bool) error {
		calls = append(calls, struct {
			mp    string
			force bool
		}{mp: mountPoint, force: force})
		return nil
	}

	code, out, errOut := runCLIWithRuntime(rt, "umount", mp)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Empty(t, out)
	require.Contains(t, errOut, "local FUSE")
	require.Len(t, calls, 1)
	require.Equal(t, mp, calls[0].mp)
	require.False(t, calls[0].force)

	code2, jsonOut, errOut2 := runCLIWithRuntime(rt, "--json", "umount", "--force", "--host-socket", missingSock, mp)
	require.Equal(t, 0, code2, "stderr=%s", errOut2)
	require.Len(t, calls, 2)
	require.True(t, calls[1].force)

	var resp hostmount.UnmountResponse
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &resp))
	require.True(t, resp.Unmounted)
	require.Equal(t, mp, resp.MountPoint)
}

func TestStep34_Umount_GivenHostUDSUntrackedButBowlMountInfoPresent_ThenFallsBackToLocalFUSE(t *testing.T) {
	mp := t.TempDir()
	daemon := &fakeHostMountDaemon{
		unmountErr: &hostmount.APIError{
			StatusCode: http.StatusNotFound,
			Code:       hostmount.CodeNotFound,
			Message:    "vfs: mount not found",
		},
	}
	sockPath := startFakeHostMountUDS(t, daemon)

	rt := defaultCLIRuntime()
	setMountInfoContent(t, rt, fmt.Sprintf("43 1 0:43 / %s rw,nosuid,nodev - fuse.bowl bowl:%s@main rw\n", mp, testDiskID1))

	called := false
	rt.localFUSEUnmount = func(_ context.Context, mountPoint string, force bool) error {
		called = true
		require.Equal(t, mp, mountPoint)
		require.True(t, force)
		return nil
	}

	code, _, errOut := runCLIWithRuntime(rt, "umount", "--host-socket", sockPath, "--force", mp)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.True(t, called)
}

func TestStep34_Umount_GivenMissingDefaultHostUDSAndNonBowlMount_ThenRefusesLocalFallback(t *testing.T) {
	mp := t.TempDir()
	t.Setenv(hostmount.EnvHostSocket, filepath.Join(t.TempDir(), "absent.sock"))

	rt := defaultCLIRuntime()
	setMountInfoContent(t, rt, fmt.Sprintf("44 1 8:1 / %s rw - ext4 /dev/sda1 rw\n", mp))

	called := false
	rt.localFUSEUnmount = func(_ context.Context, _ string, _ bool) error {
		called = true
		return nil
	}

	code, _, errOut := runCLIWithRuntime(rt, "umount", mp)
	require.Equal(t, 1, code)
	require.False(t, called)
	require.Contains(t, errOut, "not a mounted bowl filesystem")
}
