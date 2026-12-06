package firecracker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

type restoreStageOps struct {
	link             func(oldname, newname string) error
	stageBlockDevice func(srcDevicePath, dstPath string, uid, gid int) error
	chown            func(name string, uid, gid int) error
	geteuid          func() int
	cloneFile        func(dst, src *os.File) error
}

func prepareRestoreChroot(ctx context.Context, spec RestoreSpec, layout RestoreChrootLayout, ops restoreStageOps) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	validated, err := validateRestoreSpec(spec)
	if err != nil {
		return err
	}
	memBackend := validated.memBackend
	if ops.link == nil {
		ops.link = os.Link
	}
	if ops.chown == nil {
		ops.chown = os.Chown
	}
	if ops.geteuid == nil {
		ops.geteuid = os.Geteuid
	}
	if ops.stageBlockDevice == nil {
		return fmt.Errorf("%w: block device staging unavailable", ErrUnsupportedPlatform)
	}

	runDir := filepath.Join(layout.RootDir, "run")
	if err := os.MkdirAll(runDir, 0o750); err != nil {
		return fmt.Errorf("create restore chroot run dir %q: %w", runDir, err)
	}
	uid := int(spec.UID)
	gid := int(spec.GID)
	if err := ops.chown(layout.RootDir, uid, gid); err != nil {
		return fmt.Errorf("chown restore chroot root %q: %w", layout.RootDir, err)
	}
	if err := ops.chown(runDir, uid, gid); err != nil {
		return fmt.Errorf("chown restore chroot run dir %q: %w", runDir, err)
	}

	if err := stageHardlinkOnly(spec.BaseEROFSPath, layout.HostBaseEROFSPath, ops.link); err != nil {
		return fmt.Errorf("stage ro erofs base via hardlink: %w", err)
	}

	if err := ops.stageBlockDevice(spec.RootFSDevicePath, layout.HostRootFSPath, uid, gid); err != nil {
		return fmt.Errorf("stage child writable rootfs block device: %w", err)
	}

	vmOwnerUID := uid
	vmMode := os.FileMode(0o400)
	if ops.geteuid() == 0 {
		vmOwnerUID = 0
		vmMode = 0o440
	}
	if err := stagePrivateNoFollowFile(spec.VMStatePath, layout.HostVMStatePath, vmOwnerUID, gid, vmMode, nil, ops.chown); err != nil {
		return fmt.Errorf("stage snapshot vmstate: %w", err)
	}

	switch memBackend {
	case MemBackendUffd:
		return nil
	case MemBackendFile:
		if err := stagePrivateNoFollowFile(spec.MemFilePath, layout.HostMemFilePath, uid, gid, 0o400, ops.cloneFile, ops.chown); err != nil {
			return fmt.Errorf("stage private snapshot mem_file: %w", err)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported mem_backend %q", ErrInvalidSpec, memBackend)
	}
}

func stageHardlinkOnly(srcPath, dstPath string, linkFn func(oldname, newname string) error) error {
	if err := os.Remove(dstPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("clear existing hardlink target %q: %w", dstPath, err)
	}
	if linkErr := linkFn(srcPath, dstPath); linkErr != nil {
		if errors.Is(linkErr, syscall.EXDEV) {
			return fmt.Errorf("%w: %q -> %q: %w", ErrCrossDeviceLink, srcPath, dstPath, linkErr)
		}
		return fmt.Errorf("hardlink %q -> %q: %w", srcPath, dstPath, linkErr)
	}
	return nil
}

func stagePrivateNoFollowFile(
	srcPath, dstPath string,
	ownerUID, ownerGID int,
	finalMode os.FileMode,
	cloneFn func(dst, src *os.File) error,
	chownFn func(name string, uid, gid int) error,
) error {
	src, err := openNoFollowRegularFile(srcPath)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()

	if rmErr := os.Remove(dstPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return fmt.Errorf("clear existing staged file %q: %w", dstPath, rmErr)
	}

	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create private staged file %q: %w", dstPath, err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(dstPath)
		}
	}()

	cloned := false
	if cloneFn != nil {
		if cloneErr := cloneFn(dst, src); cloneErr == nil {
			cloned = true
		}
	}
	if !cloned {
		if _, copyErr := io.Copy(dst, src); copyErr != nil {
			_ = dst.Close()
			return fmt.Errorf("copy %q -> %q: %w", srcPath, dstPath, copyErr)
		}
	}
	if closeErr := dst.Close(); closeErr != nil {
		return fmt.Errorf("close staged file %q: %w", dstPath, closeErr)
	}
	if chownErr := chownFn(dstPath, ownerUID, ownerGID); chownErr != nil {
		return fmt.Errorf("chown staged file %q: %w", dstPath, chownErr)
	}
	if chmodErr := os.Chmod(dstPath, finalMode); chmodErr != nil {
		return fmt.Errorf("chmod staged file %q to %04o: %w", dstPath, finalMode, chmodErr)
	}
	cleanup = false
	return nil
}
