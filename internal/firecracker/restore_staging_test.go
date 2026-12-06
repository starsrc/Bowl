package firecracker

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

type recordedChown struct {
	path string
	uid  int
	gid  int
}

type stagingFixture struct {
	spec      RestoreSpec
	layout    RestoreChrootLayout
	baseEROFS string
	vmstate   string
	memFile   string
}

func makeStagingSpec(t *testing.T, dir, backend string) stagingFixture {
	t.Helper()
	baseEROFS := filepath.Join(dir, "base.erofs")
	vmstate := filepath.Join(dir, "parent.vmstate")
	memFile := filepath.Join(dir, "parent.mem")
	require.NoError(t, os.WriteFile(baseEROFS, []byte("erofs-ro-data"), 0o444))
	require.NoError(t, os.WriteFile(vmstate, []byte("vmstate-secret-bytes"), 0o600))
	require.NoError(t, os.WriteFile(memFile, []byte("mem-secret-bytes"), 0o600))

	spec := RestoreSpec{
		VMID:             "sb-restore-stage-1",
		FirecrackerBin:   "/usr/bin/firecracker",
		JailerBin:        "/usr/bin/jailer",
		UID:              100042,
		GID:              100042,
		ChrootBaseDir:    filepath.Join(dir, "jailer"),
		ParentCgroup:     "bowl",
		BaseEROFSPath:    baseEROFS,
		RootFSDevicePath: "/dev/ublkb7",
		VCPUs:            2,
		MemSizeMiB:       512,
		VMStatePath:      vmstate,
		MemBackendType:   backend,
		MemFilePath:      memFile,
	}
	layout, err := ComputeRestoreChrootLayout(spec, filepath.Join(dir, "cg"))
	require.NoError(t, err)
	return stagingFixture{
		spec:      spec,
		layout:    layout,
		baseEROFS: baseEROFS,
		vmstate:   vmstate,
		memFile:   memFile,
	}
}

func TestC6Step45_ZeroTrustRestoreStaging_HardlinkOnlyFailFastOnEXDEVAndRootVsNonRootVMState(t *testing.T) {
	t.Run("UffdRootModeStagesHardlinkBaseMknodRootfs0440RootChildGIDVMStateAndKeepsMemOutside", func(t *testing.T) {
		dir := t.TempDir()
		fx := makeStagingSpec(t, dir, MemBackendUffd)
		spec, layout, baseEROFS, vmstate := fx.spec, fx.layout, fx.baseEROFS, fx.vmstate

		var (
			chowns        []recordedChown
			blkSrc        string
			blkDst        string
			blkUID        int
			blkGID        int
			clonedAttempt int
		)
		ops := restoreStageOps{
			link: os.Link,
			stageBlockDevice: func(src, dst string, uid, gid int) error {
				blkSrc, blkDst, blkUID, blkGID = src, dst, uid, gid
				return os.WriteFile(dst, []byte("blk"), 0o600)
			},
			chown: func(p string, uid, gid int) error {
				chowns = append(chowns, recordedChown{path: p, uid: uid, gid: gid})
				return nil
			},
			geteuid: func() int { return 0 },
			cloneFile: func(_, _ *os.File) error {
				clonedAttempt++
				return syscall.ENOTSUP
			},
		}

		require.NoError(t, prepareRestoreChroot(context.Background(), spec, layout, ops))

		srcBaseInfo, err := os.Stat(baseEROFS)
		require.NoError(t, err)
		dstBaseInfo, err := os.Stat(layout.HostBaseEROFSPath)
		require.NoError(t, err)
		require.True(t, os.SameFile(srcBaseInfo, dstBaseInfo), "base.erofs must be staged via hardlink")

		require.Equal(t, "/dev/ublkb7", blkSrc)
		require.Equal(t, layout.HostRootFSPath, blkDst)
		require.Equal(t, 100042, blkUID)
		require.Equal(t, 100042, blkGID)

		srcVMInfo, err := os.Stat(vmstate)
		require.NoError(t, err)
		dstVMInfo, err := os.Stat(layout.HostVMStatePath)
		require.NoError(t, err)
		require.False(t, os.SameFile(srcVMInfo, dstVMInfo), "vmstate must be copied, never parent-owned hardlink")
		require.Equal(t, os.FileMode(0o440), dstVMInfo.Mode().Perm())
		require.Zero(t, dstVMInfo.Mode().Perm()&0o007, "vmstate must never be world-readable (0444 forbidden)")
		require.Contains(t, chowns, recordedChown{path: layout.HostVMStatePath, uid: 0, gid: 100042})

		_, err = os.Lstat(filepath.Join(layout.RootDir, "snapshot.mem"))
		require.ErrorIs(t, err, os.ErrNotExist, "Uffd mode must keep mem_file strictly outside chroot")
		require.Zero(t, clonedAttempt)
	})

	t.Run("NonRootModeStagesVMStateAs0400ChildUIDGID", func(t *testing.T) {
		dir := t.TempDir()
		fx := makeStagingSpec(t, dir, MemBackendUffd)
		spec, layout := fx.spec, fx.layout

		var chowns []recordedChown
		ops := restoreStageOps{
			link: os.Link,
			stageBlockDevice: func(_, dst string, _, _ int) error {
				return os.WriteFile(dst, []byte("blk"), 0o600)
			},
			chown: func(p string, uid, gid int) error {
				chowns = append(chowns, recordedChown{path: p, uid: uid, gid: gid})
				return nil
			},
			geteuid: func() int { return 1000 },
		}

		require.NoError(t, prepareRestoreChroot(context.Background(), spec, layout, ops))

		dstVMInfo, err := os.Stat(layout.HostVMStatePath)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o400), dstVMInfo.Mode().Perm())
		require.Contains(t, chowns, recordedChown{path: layout.HostVMStatePath, uid: 100042, gid: 100042})
	})

	t.Run("BaseEROFSFailsFastOnEXDEVWithZeroCopyFallback", func(t *testing.T) {
		dir := t.TempDir()
		fx := makeStagingSpec(t, dir, MemBackendUffd)
		spec, layout := fx.spec, fx.layout

		ops := restoreStageOps{
			link: func(_, _ string) error {
				return &os.LinkError{Op: "link", Err: syscall.EXDEV}
			},
			stageBlockDevice: func(_, _ string, _, _ int) error { return nil },
			chown:            func(_ string, _, _ int) error { return nil },
			geteuid:          func() int { return 0 },
		}

		err := prepareRestoreChroot(context.Background(), spec, layout, ops)
		require.ErrorIs(t, err, ErrCrossDeviceLink)
		require.ErrorIs(t, err, syscall.EXDEV)

		_, statErr := os.Lstat(layout.HostBaseEROFSPath)
		require.ErrorIs(t, statErr, os.ErrNotExist, "must NOT fall back to io.Copy on EXDEV")
	})

	t.Run("FileBackendStagesPrivate0400ChildUIDGIDCopyNever0444OrHardlink", func(t *testing.T) {
		dir := t.TempDir()
		fx := makeStagingSpec(t, dir, MemBackendFile)
		spec, layout, memFile := fx.spec, fx.layout, fx.memFile

		var (
			chowns         []recordedChown
			cloneAttempted bool
		)
		ops := restoreStageOps{
			link: os.Link,
			stageBlockDevice: func(_, dst string, _, _ int) error {
				return os.WriteFile(dst, []byte("blk"), 0o600)
			},
			chown: func(p string, uid, gid int) error {
				chowns = append(chowns, recordedChown{path: p, uid: uid, gid: gid})
				return nil
			},
			geteuid: func() int { return 0 },
			cloneFile: func(_, _ *os.File) error {
				cloneAttempted = true
				return syscall.ENOTSUP
			},
		}

		require.NoError(t, prepareRestoreChroot(context.Background(), spec, layout, ops))
		require.True(t, cloneAttempted)

		srcMemInfo, err := os.Stat(memFile)
		require.NoError(t, err)
		dstMemInfo, err := os.Stat(layout.HostMemFilePath)
		require.NoError(t, err)
		require.False(t, os.SameFile(srcMemInfo, dstMemInfo), "File backend mem_file must be private copy/reflink, never hardlink")
		require.Equal(t, os.FileMode(0o400), dstMemInfo.Mode().Perm())
		require.Zero(t, dstMemInfo.Mode().Perm()&0o077, "File backend mem_file must be 0400, never 0444")
		require.Contains(t, chowns, recordedChown{path: layout.HostMemFilePath, uid: 100042, gid: 100042})

		gotMem, err := os.ReadFile(layout.HostMemFilePath)
		require.NoError(t, err)
		require.Equal(t, "mem-secret-bytes", string(gotMem))
	})

	t.Run("RejectsSymlinkVMStateAndMemFileViaONoFollow", func(t *testing.T) {
		dir := t.TempDir()
		fx := makeStagingSpec(t, dir, MemBackendFile)
		spec, layout, vmstate, memFile := fx.spec, fx.layout, fx.vmstate, fx.memFile

		vmLink := filepath.Join(dir, "vmstate.link")
		require.NoError(t, os.Symlink(vmstate, vmLink))
		specVM := spec
		specVM.VMStatePath = vmLink

		ops := restoreStageOps{
			link:             os.Link,
			stageBlockDevice: func(_, dst string, _, _ int) error { return os.WriteFile(dst, []byte("blk"), 0o600) },
			chown:            func(_ string, _, _ int) error { return nil },
			geteuid:          func() int { return 0 },
		}

		err := prepareRestoreChroot(context.Background(), specVM, layout, ops)
		require.ErrorIs(t, err, ErrUnsafeSnapshotArtifact)

		memLink := filepath.Join(dir, "mem.link")
		require.NoError(t, os.Symlink(memFile, memLink))
		specMem := spec
		specMem.MemFilePath = memLink

		err = prepareRestoreChroot(context.Background(), specMem, layout, ops)
		require.ErrorIs(t, err, ErrUnsafeSnapshotArtifact)
	})
}
