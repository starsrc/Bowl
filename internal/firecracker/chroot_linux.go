//go:build linux

package firecracker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

type linuxChrootPreparer struct{}

func defaultChrootPreparer() ChrootPreparer {
	return linuxChrootPreparer{}
}

func defaultRestoreChrootPreparer() RestoreChrootPreparer {
	return linuxChrootPreparer{}
}

func (linuxChrootPreparer) PrepareRestore(ctx context.Context, spec RestoreSpec, layout RestoreChrootLayout) error {
	return prepareRestoreChroot(ctx, spec, layout, restoreStageOps{
		link:             os.Link,
		stageBlockDevice: stageBlockDevice,
		chown:            os.Chown,
		geteuid:          os.Geteuid,
		cloneFile: func(dst, src *os.File) error {
			return unix.IoctlFileClone(int(dst.Fd()), int(src.Fd()))
		},
	})
}

func (linuxChrootPreparer) Prepare(ctx context.Context, spec VMSpec, layout ChrootLayout) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	runDir := filepath.Join(layout.RootDir, "run")
	if err := os.MkdirAll(runDir, 0o750); err != nil {
		return fmt.Errorf("create chroot run dir %q: %w", runDir, err)
	}
	uid := int(spec.UID)
	gid := int(spec.GID)
	if err := os.Chown(layout.RootDir, uid, gid); err != nil {
		return fmt.Errorf("chown chroot root %q: %w", layout.RootDir, err)
	}
	if err := os.Chown(runDir, uid, gid); err != nil {
		return fmt.Errorf("chown chroot run dir %q: %w", runDir, err)
	}

	if err := stageReadOnlyFile(spec.KernelPath, layout.HostKernelPath, uid, gid); err != nil {
		return fmt.Errorf("stage kernel image: %w", err)
	}
	if layout.HostInitrdPath != "" {
		if err := stageReadOnlyFile(spec.InitrdPath, layout.HostInitrdPath, uid, gid); err != nil {
			return fmt.Errorf("stage initrd image: %w", err)
		}
	}
	if err := stageReadOnlyFile(spec.BaseEROFSPath, layout.HostBaseEROFSPath, uid, gid); err != nil {
		return fmt.Errorf("stage ro erofs base: %w", err)
	}
	if err := stageBlockDevice(spec.RootFSDevicePath, layout.HostRootFSPath, uid, gid); err != nil {
		return fmt.Errorf("stage writable rootfs block device: %w", err)
	}
	return nil
}

func stageReadOnlyFile(srcPath, dstPath string, uid, gid int) error {
	if err := os.Remove(dstPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("clear existing target %q: %w", dstPath, err)
	}
	if linkErr := os.Link(srcPath, dstPath); linkErr == nil {
		return nil
	} else if !errors.Is(linkErr, unix.EXDEV) && !errors.Is(linkErr, unix.EPERM) && !errors.Is(linkErr, unix.EACCES) {
		return fmt.Errorf("link %q -> %q: %w", srcPath, dstPath, linkErr)
	}

	src, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("open source %q: %w", srcPath, err)
	}
	defer func() { _ = src.Close() }()

	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o444)
	if err != nil {
		return fmt.Errorf("create target %q: %w", dstPath, err)
	}
	if _, copyErr := io.Copy(dst, src); copyErr != nil {
		_ = dst.Close()
		return fmt.Errorf("copy %q -> %q: %w", srcPath, dstPath, copyErr)
	}
	if closeErr := dst.Close(); closeErr != nil {
		return fmt.Errorf("close target %q: %w", dstPath, closeErr)
	}
	if err := os.Chown(dstPath, uid, gid); err != nil {
		return fmt.Errorf("chown %q: %w", dstPath, err)
	}
	if err := os.Chmod(dstPath, 0o444); err != nil {
		return fmt.Errorf("chmod %q: %w", dstPath, err)
	}
	return nil
}

func stageBlockDevice(srcDevicePath, dstPath string, uid, gid int) error {
	var st unix.Stat_t
	if err := unix.Stat(srcDevicePath, &st); err != nil {
		return fmt.Errorf("stat block device %q: %w", srcDevicePath, err)
	}
	if (st.Mode & unix.S_IFMT) != unix.S_IFBLK {
		return fmt.Errorf("%w: %q is not a block device", ErrInvalidSpec, srcDevicePath)
	}
	if err := os.Remove(dstPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("clear existing device node %q: %w", dstPath, err)
	}
	if err := unix.Mknod(dstPath, unix.S_IFBLK|0o600, int(st.Rdev)); err != nil {
		return fmt.Errorf("mknod %q: %w", dstPath, err)
	}
	if err := os.Chown(dstPath, uid, gid); err != nil {
		return fmt.Errorf("chown device node %q: %w", dstPath, err)
	}
	return nil
}
