//go:build e2e && linux

package e2e_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/pkg/hostmount"
)

func TestStep44_HostDaemonBlkCLIAndCrossKindGates(t *testing.T) {
	d := startIsolatedHostDaemon(t)

	for _, method := range []string{http.MethodGet, http.MethodPost} {
		require.Equal(t, http.StatusNotFound, httpStatus(t, method, d.endpoint+hostmount.PathBlkAttach))
		require.Equal(t, http.StatusNotFound, httpStatus(t, method, d.endpoint+hostmount.PathBlkDetach))
		require.Equal(t, http.StatusNotFound, httpStatus(t, method, d.endpoint+hostmount.PathBlkDevices))
		require.Equal(t, http.StatusNotFound, httpStatus(t, method, d.adminURL+hostmount.PathBlkAttach))
		require.Equal(t, http.StatusNotFound, httpStatus(t, method, d.adminURL+hostmount.PathBlkDetach))
		require.Equal(t, http.StatusNotFound, httpStatus(t, method, d.adminURL+hostmount.PathBlkDevices))
	}

	createRootFSJSON := runBowlSuccess(
		t,
		"--json",
		"disk", "create",
		"--endpoint", d.endpoint,
		"--kind", "rootfs",
		"--virtual-size", "16MiB",
		"--size", "64MiB",
		"--name", "e2e-rootfs-blk",
	)
	var rootfsMeta struct {
		DiskID           string `json:"disk_id"`
		Kind             string `json:"kind"`
		VirtualSizeBytes uint64 `json:"virtual_size_bytes"`
		MaxBytes         uint64 `json:"max_bytes"`
	}
	require.NoError(t, json.Unmarshal([]byte(createRootFSJSON), &rootfsMeta))
	require.NotEmpty(t, rootfsMeta.DiskID)
	require.Equal(t, "rootfs", rootfsMeta.Kind)
	require.Equal(t, uint64(16<<20), rootfsMeta.VirtualSizeBytes)
	require.Equal(t, uint64(64<<20), rootfsMeta.MaxBytes)

	getOut := runBowlSuccess(t, "disk", "get", "--endpoint", d.endpoint, rootfsMeta.DiskID)
	require.Contains(t, getOut, "rootfs")
	require.Contains(t, getOut, "16.00 MiB")

	listOut := runBowlSuccess(t, "disk", "list", "--endpoint", d.endpoint)
	require.Contains(t, listOut, rootfsMeta.DiskID)
	require.Contains(t, listOut, "rootfs")
	require.Contains(t, listOut, "16.00 MiB")

	lsOut := runBowlSuccess(t, "blk", "ls", "--host-socket", d.sockPath)
	require.Contains(t, lsOut, "DEVICE")
	require.Contains(t, lsOut, "VIRTUAL SIZE")
	require.NotContains(t, lsOut, "/dev/ublkb")

	lsJSON := runBowlSuccess(t, "--json", "blk", "ls", "--host-socket", d.sockPath)
	var lsResp hostmount.BlkListDevicesResponse
	require.NoError(t, json.Unmarshal([]byte(lsJSON), &lsResp))
	require.Empty(t, lsResp.Devices)

	attachNoDevOut := runBowlExpectExit(t, 1, "blk", "attach", "--host-socket", d.sockPath, rootfsMeta.DiskID)
	require.Contains(t, attachNoDevOut, "modprobe ublk_drv")

	createWSJSON := runBowlSuccess(
		t,
		"--json",
		"disk", "create",
		"--endpoint", d.endpoint,
		"--size", "64MiB",
		"--name", "e2e-ws-crosskind",
	)
	var wsMeta struct {
		DiskID string `json:"disk_id"`
	}
	require.NoError(t, json.Unmarshal([]byte(createWSJSON), &wsMeta))
	require.NotEmpty(t, wsMeta.DiskID)

	wsBlkErrOut := runBowlExpectExit(t, 1, "blk", "attach", "--host-socket", d.sockPath, wsMeta.DiskID)
	require.Contains(t, strings.ToLower(wsBlkErrOut), "workspace")
	require.Contains(t, wsBlkErrOut, "bowl mount")

	mp := newMountPointInRoot(t, d.mountRoot)
	rootfsMountErrOut := runBowlExpectExit(t, 1, "mount", "--host-socket", d.sockPath, rootfsMeta.DiskID, mp)
	require.Contains(t, strings.ToLower(rootfsMountErrOut), "rootfs")
	require.Contains(t, rootfsMountErrOut, "bowl blk attach")
}
