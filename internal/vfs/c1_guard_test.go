package vfs

import (
	"context"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/fsmodel"
)

func TestC1Step1_DepGuard_VFSAndWSChanHaveZeroDiskPebbleOrPrometheusDeps(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "github.com/starsrc/bowl/internal/vfs", "github.com/starsrc/bowl/internal/wschan")
	cmd.Env = append(cmd.Environ(), "GOWORK=off", "GOOS=linux", "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "go list -deps failed: %s", string(out))

	var forbidden []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == "" {
			continue
		}
		if pkg == "github.com/starsrc/bowl/internal/disk" ||
			strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/disk/") ||
			strings.Contains(pkg, "pebble") ||
			strings.Contains(pkg, "prometheus") {
			forbidden = append(forbidden, pkg)
		}
	}
	require.Empty(t, forbidden, "vfs/wschan must not depend on internal/disk, pebble, or prometheus")
}

func TestC1Step2_VFS_GivenStaleWriterEpoch_WhenWriteCrossesIntoDisk_ThenRejectsWithErrStaleEpochAndFences(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	ctx := context.Background()

	mntRes, err := node.MountBranch(ctx, diskID, fsmodel.DefaultBranchName, false, false)
	require.NoError(t, err)
	mountID := uuid.MustParse(mntRes.Mount.ID)

	rawFS := NewRawFS(disk.NewBranchBackend(node, diskID, fsmodel.DefaultBranchName), FSConfig{
		DiskID:  diskID,
		Branch:  fsmodel.DefaultBranchName,
		MountID: mountID,
		Epoch:   mntRes.Mount.WriterEpoch,
	})

	_, err = node.MountBranch(ctx, diskID, fsmodel.DefaultBranchName, false, true)
	require.NoError(t, err)

	var out fuse.CreateOut
	st := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:     syscall.S_IFREG | 0o644,
	}, "stale-vfs.txt", &out)
	require.Equal(t, fuse.EBUSY, st)
	require.True(t, rawFS.IsFenced())
	require.ErrorIs(t, rawFS.FenceErr(), fsmodel.ErrStaleEpoch)
	require.ErrorIs(t, rawFS.FenceErr(), disk.ErrStaleEpoch)

	_, _, lookupErr := disk.NewBranchBackend(node, diskID, fsmodel.DefaultBranchName).Lookup(ctx, fsmodel.RootIno, "stale-vfs.txt")
	require.ErrorIs(t, lookupErr, fsmodel.ErrNotFound)
}
