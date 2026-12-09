//go:build linux && fuse_e2e

package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/disk"
)

func mountLinuxTestFS(t *testing.T, node *disk.NodeStore, diskID uuid.UUID, reqOverride func(*MountRequest)) (*Manager, *Mount, string) {
	t.Helper()
	mgr := newTestManager(node)
	mntPoint := t.TempDir()
	req := MountRequest{
		DiskID:          diskID,
		Branch:          disk.DefaultBranchName,
		MountPoint:      mntPoint,
		AllowOther:      true,
		EnableStatsFile: true,
	}
	if reqOverride != nil {
		reqOverride(&req)
	}
	ctx := context.Background()
	mnt, err := mgr.Mount(ctx, req)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = mnt.Unmount(context.Background())
	})
	return mgr, mnt, mntPoint
}

func TestLinuxFUSE_Issue194_WriteFileReadFile1200(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	_, _, mntPoint := mountLinuxTestFS(t, node, diskID, nil)

	const (
		totalIters  = 1200
		payloadSize = 540
	)
	samePath := filepath.Join(mntPoint, "overwrite.bin")
	for i := range totalIters {
		payload := bytes.Repeat([]byte{byte('a' + (i % 26))}, payloadSize)
		copy(payload[:8], fmt.Sprintf("%08d", i))

		target := samePath
		if i%2 == 1 {
			target = filepath.Join(mntPoint, fmt.Sprintf("fresh-%04d.bin", i))
		}
		require.NoError(t, os.WriteFile(target, payload, 0o644), "iter %d write", i)
		got, err := os.ReadFile(target)
		require.NoError(t, err, "iter %d read", i)
		require.Len(t, got, payloadSize, "iter %d zero-byte or truncated read", i)
		require.Equal(t, payload, got, "iter %d content mismatch", i)
	}
}

func TestLinuxFUSE_ReadDirPlus_2000EntriesMultiLayerBudget(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	ctx := context.Background()

	const (
		commitLayers = 8
		perLayer     = 250
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		dir, err := ds.Mkdir(ctx, disk.DefaultBranchName, disk.RootIno, "bigdir", 0o755, 0, 0)
		if err != nil {
			return err
		}
		for layer := range commitLayers {
			for j := range perLayer {
				name := fmt.Sprintf("f-%04d", layer*perLayer+j)
				if _, cErr := ds.Create(ctx, disk.DefaultBranchName, dir.Ino, name, 0o644, 0, 0); cErr != nil {
					return cErr
				}
			}
			if _, cmErr := ds.Commit(ctx, disk.DefaultBranchName, fmt.Sprintf("l-%d", layer)); cmErr != nil {
				return cmErr
			}
		}
		if unlinkErr := ds.Unlink(ctx, disk.DefaultBranchName, dir.Ino, "f-0010", false); unlinkErr != nil {
			return unlinkErr
		}
		if unlinkErr := ds.Unlink(ctx, disk.DefaultBranchName, dir.Ino, "f-0500", false); unlinkErr != nil {
			return unlinkErr
		}
		_, err = ds.Create(ctx, disk.DefaultBranchName, dir.Ino, "f-0500", 0o600, 0, 0)
		return err
	}))

	_, _, mntPoint := mountLinuxTestFS(t, node, diskID, nil)
	bigDirPath := filepath.Join(mntPoint, "bigdir")

	start := time.Now()
	entries, err := os.ReadDir(bigDirPath)
	elapsed := time.Since(start)
	require.NoError(t, err)
	t.Logf("Linux FUSE os.ReadDir 1999 entries across %d layers took %v", commitLayers+1, elapsed)
	require.Len(t, entries, commitLayers*perLayer-1)
	require.LessOrEqual(t, elapsed, 10*time.Millisecond)

	fi, err := os.Lstat(filepath.Join(bigDirPath, "f-0500"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
}

func ioctlGetFlags(fd int) (uint32, error) {
	var flags uint32
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), uintptr(fsIocGetFlags), uintptr(unsafe.Pointer(&flags)))
	if errno != 0 {
		return 0, errno
	}
	return flags, nil
}

func ioctlSetFlags(fd int, flags uint32) error {
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), uintptr(fsIocSetFlags), uintptr(unsafe.Pointer(&flags)))
	if errno != 0 {
		return errno
	}
	return nil
}

type linuxFSXAttr struct {
	XFlags     uint32
	ExtSize    uint32
	Nextents   uint32
	ProjID     uint32
	CowExtSize uint32
	Padding    [8]byte
}

func ioctlGetXFlags(fd int) (uint32, error) {
	var attr linuxFSXAttr
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), uintptr(fsIocFSGetXattr), uintptr(unsafe.Pointer(&attr)))
	if errno != 0 {
		return 0, errno
	}
	return attr.XFlags, nil
}

func ioctlSetXFlags(fd int, xflags uint32) error {
	attr := linuxFSXAttr{XFlags: xflags}
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), uintptr(fsIocFSSetXattr), uintptr(unsafe.Pointer(&attr)))
	if errno != 0 {
		return errno
	}
	return nil
}

func TestLinuxFUSE_FullPOSIXSurface(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	_, _, mntPoint := mountLinuxTestFS(t, node, diskID, nil)

	t.Run("PartialPage_OWRONLY_Writeback_And_Mmap", func(t *testing.T) {
		p := filepath.Join(mntPoint, "rmw.bin")
		initial := bytes.Repeat([]byte("A"), 4096)
		require.NoError(t, os.WriteFile(p, initial, 0o644))

		f, err := os.OpenFile(p, os.O_WRONLY, 0)
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("PATCHED"), 100)
		require.NoError(t, err)
		require.NoError(t, f.Close())

		got, err := os.ReadFile(p)
		require.NoError(t, err)
		require.Len(t, got, 4096)
		require.Equal(t, bytes.Repeat([]byte("A"), 100), got[:100])
		require.Equal(t, []byte("PATCHED"), got[100:107])
		require.Equal(t, bytes.Repeat([]byte("A"), 4096-107), got[107:])

		mf, err := os.OpenFile(p, os.O_RDWR, 0)
		require.NoError(t, err)
		mapped, err := unix.Mmap(int(mf.Fd()), 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
		require.NoError(t, err)
		copy(mapped[200:208], "MMAPDATA")
		require.NoError(t, unix.Msync(mapped, unix.MS_SYNC))
		require.NoError(t, unix.Munmap(mapped))
		require.NoError(t, mf.Close())

		got2, err := os.ReadFile(p)
		require.NoError(t, err)
		require.Equal(t, []byte("MMAPDATA"), got2[200:208])
	})

	t.Run("OAppend_Writeback_And_DirectIO", func(t *testing.T) {
		wbPath := filepath.Join(mntPoint, "append-wb.txt")
		f1, err := os.OpenFile(wbPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		require.NoError(t, err)
		f2, err := os.OpenFile(wbPath, os.O_WRONLY|os.O_APPEND, 0)
		require.NoError(t, err)
		_, err = f1.WriteString("first-")
		require.NoError(t, err)
		_, err = f2.WriteString("second")
		require.NoError(t, err)
		require.NoError(t, f1.Close())
		require.NoError(t, f2.Close())
		got, err := os.ReadFile(wbPath)
		require.NoError(t, err)
		require.Equal(t, "first-second", string(got))

		dioNode, dioDiskID := newTestNodeAndDisk(t, 30*time.Second)
		_, _, dioMnt := mountLinuxTestFS(t, dioNode, dioDiskID, func(r *MountRequest) {
			r.DirectIO = true
		})
		dioPath := filepath.Join(dioMnt, "append-dio.txt")
		df1, err := os.OpenFile(dioPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		require.NoError(t, err)
		df2, err := os.OpenFile(dioPath, os.O_WRONLY|os.O_APPEND, 0)
		require.NoError(t, err)
		_, err = df1.WriteString("dio1-")
		require.NoError(t, err)
		_, err = df2.WriteString("dio2")
		require.NoError(t, err)
		require.NoError(t, df1.Close())
		require.NoError(t, df2.Close())
		gotDio, err := os.ReadFile(dioPath)
		require.NoError(t, err)
		require.Equal(t, "dio1-dio2", string(gotDio))
	})

	t.Run("FSFlags_DirectIOFallback_And_SetFlagsEBUSY", func(t *testing.T) {
		p := filepath.Join(mntPoint, "flags.txt")
		wf, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0o644)
		require.NoError(t, err)
		_, err = wf.WriteString("init:")
		require.NoError(t, err)

		roFD, err := unix.Open(p, unix.O_RDONLY, 0)
		require.NoError(t, err)
		err = ioctlSetFlags(roFD, fsAppendFl)
		require.ErrorIs(t, err, syscall.EBUSY)
		err = ioctlSetXFlags(roFD, fsXflagAppend)
		require.ErrorIs(t, err, syscall.EBUSY)

		require.NoError(t, wf.Close())

		require.NoError(t, ioctlSetFlags(roFD, fsAppendFl))
		gotFlags, err := ioctlGetFlags(roFD)
		require.NoError(t, err)
		require.Equal(t, fsAppendFl, gotFlags)
		gotXFlags, err := ioctlGetXFlags(roFD)
		require.NoError(t, err)
		require.Equal(t, fsXflagAppend, gotXFlags)

		af, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND, 0)
		require.NoError(t, err)
		_, err = af.WriteString("appended")
		require.NoError(t, err)
		require.NoError(t, af.Close())

		nonApp, err := os.OpenFile(p, os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = nonApp.WriteAt([]byte("X"), 0)
		require.ErrorIs(t, err, syscall.EPERM)
		require.NoError(t, nonApp.Close())

		require.NoError(t, ioctlSetXFlags(roFD, fsXflagImmutable))
		immF, err := os.OpenFile(p, os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = immF.WriteString("blocked")
		require.ErrorIs(t, err, syscall.EPERM)
		require.NoError(t, immF.Close())
		require.ErrorIs(t, os.Remove(p), syscall.EPERM)

		require.NoError(t, ioctlSetFlags(roFD, 0))
		require.NoError(t, unix.Close(roFD))

		got, err := os.ReadFile(p)
		require.NoError(t, err)
		require.Equal(t, "init:appended", string(got))
	})

	t.Run("KillPrivV2_SUID_SGID_SecurityCap", func(t *testing.T) {
		require.NoError(t, os.Chmod(filepath.Dir(mntPoint), 0o755))
		require.NoError(t, os.Chmod(mntPoint, 0o777))

		p := filepath.Join(mntPoint, "priv.bin")
		require.NoError(t, os.WriteFile(p, []byte("initial"), 0o777))
		require.NoError(t, unix.Chmod(p, 0o6777))

		f, err := os.OpenFile(p, os.O_WRONLY, 0)
		require.NoError(t, err)
		_, err = f.WriteString("root")
		require.NoError(t, err)
		require.NoError(t, f.Close())

		var st unix.Stat_t
		require.NoError(t, unix.Stat(p, &st))
		require.Equal(t, uint32(syscall.S_ISUID|syscall.S_ISGID), st.Mode&uint32(syscall.S_ISUID|syscall.S_ISGID))

		capPayload := make([]byte, 20)
		capPayload[0] = 0x01
		capPayload[3] = 0x02
		require.NoError(t, unix.Setxattr(p, "security.capability", capPayload, 0))

		listBuf := make([]byte, 128)
		ln, err := unix.Listxattr(p, listBuf)
		require.NoError(t, err)
		require.Contains(t, string(listBuf[:ln]), "security.capability\x00")

		cmd := exec.Command("/bin/sh", "-c", fmt.Sprintf("printf unpriv >> %q", p))
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Credential: &syscall.Credential{Uid: 65534, Gid: 65534},
		}
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "unpriv write failed: %s", string(out))

		require.NoError(t, unix.Stat(p, &st))
		require.Zero(t, st.Mode&uint32(syscall.S_ISUID|syscall.S_ISGID))
		ln, err = unix.Listxattr(p, listBuf)
		require.NoError(t, err)
		require.NotContains(t, string(listBuf[:ln]), "security.capability\x00")
		require.NoError(t, node.WithDisk(context.Background(), diskID, func(ds *disk.DiskStore) error {
			_, xErr := ds.GetXattr(context.Background(), disk.DefaultBranchName, st.Ino, "security.capability")
			require.ErrorIs(t, xErr, disk.ErrNoData)
			return nil
		}))

		require.NoError(t, unix.Chmod(p, 0o6777))
		require.NoError(t, unix.Setxattr(p, "security.capability", capPayload, 0))
		truncCmd := exec.Command("/bin/sh", "-c", fmt.Sprintf(": > %q", p))
		truncCmd.SysProcAttr = &syscall.SysProcAttr{
			Credential: &syscall.Credential{Uid: 65534, Gid: 65534},
		}
		truncOut, err := truncCmd.CombinedOutput()
		require.NoError(t, err, "unpriv O_TRUNC failed: %s", string(truncOut))

		require.NoError(t, unix.Stat(p, &st))
		require.Zero(t, st.Mode&uint32(syscall.S_ISUID|syscall.S_ISGID))
		ln, err = unix.Listxattr(p, listBuf)
		require.NoError(t, err)
		require.NotContains(t, string(listBuf[:ln]), "security.capability\x00")
		require.NoError(t, node.WithDisk(context.Background(), diskID, func(ds *disk.DiskStore) error {
			_, xErr := ds.GetXattr(context.Background(), disk.DefaultBranchName, st.Ino, "security.capability")
			require.ErrorIs(t, xErr, disk.ErrNoData)
			return nil
		}))
	})

	t.Run("OTmpfile_Promote_And_OrphanCleanup", func(t *testing.T) {
		fd, err := unix.Open(mntPoint, unix.O_TMPFILE|unix.O_RDWR, 0o600)
		require.NoError(t, err)
		_, err = unix.Write(fd, []byte("tmp-promoted"))
		require.NoError(t, err)
		dst := filepath.Join(mntPoint, "promoted.txt")
		err = unix.Linkat(unix.AT_FDCWD, fmt.Sprintf("/proc/self/fd/%d", fd), unix.AT_FDCWD, dst, unix.AT_SYMLINK_FOLLOW)
		require.NoError(t, err)
		require.NoError(t, unix.Close(fd))

		got, err := os.ReadFile(dst)
		require.NoError(t, err)
		require.Equal(t, "tmp-promoted", string(got))

		unlinkedFD, err := unix.Open(mntPoint, unix.O_TMPFILE|unix.O_RDWR, 0o600)
		require.NoError(t, err)
		var tmpStat unix.Stat_t
		require.NoError(t, unix.Fstat(unlinkedFD, &tmpStat))
		_, err = unix.Write(unlinkedFD, []byte("tmp-ephemeral"))
		require.NoError(t, err)
		require.NoError(t, unix.Close(unlinkedFD))

		require.Eventually(t, func() bool {
			var getErr error
			_ = node.WithDisk(context.Background(), diskID, func(ds *disk.DiskStore) error {
				_, getErr = ds.GetAttr(context.Background(), disk.DefaultBranchName, tmpStat.Ino)
				return nil
			})
			return errors.Is(getErr, disk.ErrNotFound)
		}, 2*time.Second, 20*time.Millisecond)
	})

	t.Run("Xattr_Rename_Links_Fallocate_Stats", func(t *testing.T) {
		p1 := filepath.Join(mntPoint, "x1.txt")
		p2 := filepath.Join(mntPoint, "x2.txt")
		require.NoError(t, os.WriteFile(p1, []byte("0123456789"), 0o644))
		require.NoError(t, os.WriteFile(p2, []byte("abcdefghij"), 0o644))

		require.NoError(t, unix.Setxattr(p1, "user.tag", []byte("v1"), 0))
		buf := make([]byte, 16)
		n, err := unix.Getxattr(p1, "user.tag", buf)
		require.NoError(t, err)
		require.Equal(t, "v1", string(buf[:n]))
		listBuf := make([]byte, 64)
		ln, err := unix.Listxattr(p1, listBuf)
		require.NoError(t, err)
		require.Contains(t, string(listBuf[:ln]), "user.tag\x00")
		require.NoError(t, unix.Removexattr(p1, "user.tag"))

		err = unix.Renameat2(unix.AT_FDCWD, p1, unix.AT_FDCWD, p2, unix.RENAME_NOREPLACE)
		require.ErrorIs(t, err, syscall.EEXIST)
		require.NoError(t, unix.Renameat2(unix.AT_FDCWD, p1, unix.AT_FDCWD, p2, unix.RENAME_EXCHANGE))
		got1, err := os.ReadFile(p1)
		require.NoError(t, err)
		require.Equal(t, "abcdefghij", string(got1))

		hl := filepath.Join(mntPoint, "hardlink.txt")
		require.NoError(t, os.Link(p1, hl))
		sl := filepath.Join(mntPoint, "symlink.txt")
		require.NoError(t, os.Symlink("hardlink.txt", sl))
		target, err := os.Readlink(sl)
		require.NoError(t, err)
		require.Equal(t, "hardlink.txt", target)

		ff, err := os.OpenFile(p1, os.O_RDWR, 0)
		require.NoError(t, err)
		require.NoError(t, unix.Fallocate(int(ff.Fd()), 0, 0, 64))
		require.NoError(t, unix.Fallocate(int(ff.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, 2, 4))
		require.NoError(t, ff.Close())
		punched, err := os.ReadFile(p1)
		require.NoError(t, err)
		require.Len(t, punched, 64)
		require.Equal(t, []byte{'a', 'b', 0, 0, 0, 0, 'g', 'h'}, punched[:8])

		statsBytes, err := os.ReadFile(filepath.Join(mntPoint, ".stats"))
		require.NoError(t, err)
		require.Contains(t, string(statsBytes), "op.lookup:")
		require.Contains(t, string(statsBytes), "vfs.write_bytes:")
	})
}

func TestLinuxFUSE_LifecycleDrainFencingAndUnmountAll(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	ctx := context.Background()

	mgr := newTestManager(node)
	mntPoint := t.TempDir()
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: mntPoint,
		AllowOther: true,
	})
	require.NoError(t, err)

	payload := bytes.Repeat([]byte("durable-writeback-"), 256)
	require.NoError(t, os.WriteFile(filepath.Join(mntPoint, "durable.bin"), payload, 0o644))
	require.NoError(t, mnt.Unmount(ctx))

	cmt, err := node.Commit(ctx, diskID, disk.DefaultBranchName, "after-unmount")
	require.NoError(t, err)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		_, ino, lErr := ds.LookupAtCommit(ctx, cmt.ID, disk.RootIno, "durable.bin")
		require.NoError(t, lErr)
		got, rErr := ds.ReadAtCommit(ctx, cmt.ID, ino.Ino, 0, len(payload)+16)
		require.NoError(t, rErr)
		require.Equal(t, payload, got)
		return nil
	}))

	mntPoint2 := t.TempDir()
	mnt2, err := mgr.Mount(ctx, MountRequest{
		DiskID:             diskID,
		Branch:             disk.DefaultBranchName,
		MountPoint:         mntPoint2,
		AllowOther:         true,
		DirectIO:           true,
		LeaseRenewInterval: 50 * time.Millisecond,
	})
	require.NoError(t, err)

	f, err := os.OpenFile(filepath.Join(mntPoint2, "fenced.bin"), os.O_CREATE|os.O_RDWR, 0o644)
	require.NoError(t, err)
	_, err = f.WriteString("before-evict")
	require.NoError(t, err)

	_, err = node.EvictMounts(ctx, diskID, disk.DefaultBranchName, uuid.Nil)
	require.NoError(t, err)

	_, wErr := f.WriteString("after-evict")
	require.ErrorIs(t, wErr, syscall.EBUSY)
	require.ErrorIs(t, f.Sync(), syscall.EBUSY)
	require.ErrorIs(t, f.Close(), syscall.EBUSY)
	require.True(t, mnt2.IsFenced())

	roPoint := t.TempDir()
	_, err = mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: roPoint,
		ReadOnly:   true,
		AllowOther: true,
	})
	require.NoError(t, err)
	require.Len(t, mgr.List(), 2)

	require.NoError(t, mgr.UnmountAll(ctx))
	require.Empty(t, mgr.List())

	active, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, active)
}

func TestLinuxFUSE_Step11_PinnedDirMountEnforcesNoExecAndLogicalUnmount(t *testing.T) {
	node, diskID := newTestNodeAndDisk(t, 30*time.Second)
	ctx := context.Background()

	mntPoint := t.TempDir()
	fd, err := unix.Open(mntPoint, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	require.NoError(t, err)
	pinnedDir := os.NewFile(uintptr(fd), mntPoint)
	t.Cleanup(func() { _ = pinnedDir.Close() })

	mgr := newTestManager(node)
	mnt, err := mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: mntPoint,
		PinnedDir:  pinnedDir,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mnt.Unmount(context.Background()) })

	require.ErrorIs(t, pinnedDir.Close(), os.ErrClosed)

	scriptPath := filepath.Join(mntPoint, "run.sh")
	require.NoError(t, os.WriteFile(scriptPath, []byte("#!/bin/sh\necho blocked\n"), 0o755))

	_, execErr := exec.Command(scriptPath).CombinedOutput()
	require.ErrorIs(t, execErr, syscall.EACCES)

	require.NoError(t, mnt.Unmount(ctx))
	require.Empty(t, mgr.List())

	active, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, active)
}
