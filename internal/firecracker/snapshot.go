package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
)

const (
	DefaultSnapshotVMStateChrootPath = "/snapshot.vmstate"
	DefaultSnapshotMemChrootPath     = "/snapshot.mem"
	DefaultUFFDSocketChrootPath      = "/run/uffd.sock"
)

type SnapshotSpec struct {
	Type              string
	DestVMStatePath   string
	DestMemFilePath   string
	ResumeAfter       bool
	ChrootVMStatePath string
	ChrootMemFilePath string
}

func resolveChrootTempPath(rootDir, raw, fallback string) (chrootPath, hostPath string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		trimmed = fallback
	}
	if strings.Contains(trimmed, "\x00") {
		return "", "", fmt.Errorf("%w: chroot snapshot path contains NUL byte", ErrInvalidSpec)
	}
	if containsVhostUserToken(trimmed) {
		return "", "", fmt.Errorf("%w: chroot snapshot path %q", ErrForbiddenVhostUser, raw)
	}
	if containsSharedMemoryToken(trimmed) {
		return "", "", fmt.Errorf("%w: chroot snapshot path %q", ErrForbiddenSharedMemory, raw)
	}
	if !strings.HasPrefix(trimmed, "/") {
		return "", "", fmt.Errorf("%w: chroot snapshot path %q must be absolute inside chroot", ErrInvalidSpec, raw)
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "/" || cleaned == "." || strings.HasPrefix(cleaned, "/..") {
		return "", "", fmt.Errorf("%w: invalid chroot snapshot path %q", ErrInvalidSpec, raw)
	}
	hostPath = filepath.Join(rootDir, filepath.FromSlash(strings.TrimPrefix(cleaned, "/")))
	contained, cErr := resolveContainedPath(rootDir, hostPath)
	if cErr != nil {
		return "", "", fmt.Errorf("%w: chroot snapshot path %q escapes chroot: %w", ErrInvalidSpec, raw, cErr)
	}
	return cleaned, contained, nil
}

func validateDestArtifactPath(name, raw string) (string, error) {
	cleaned, err := validateRequiredAbsPath(name, raw)
	if err != nil {
		return "", err
	}
	if containsSharedMemoryToken(cleaned) {
		return "", fmt.Errorf("%w: %s %q", ErrForbiddenSharedMemory, name, raw)
	}
	return cleaned, nil
}

func extractNoFollowTo0600(srcPath, dstPath string) error {
	src, err := openNoFollowRegularFile(srcPath)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()

	dstDir := filepath.Dir(dstPath)
	if mkErr := os.MkdirAll(dstDir, 0o700); mkErr != nil {
		return fmt.Errorf("create snapshot destination dir %q: %w", dstDir, mkErr)
	}

	tmp, err := os.CreateTemp(dstDir, ".fc-snap-*")
	if err != nil {
		return fmt.Errorf("create temp snapshot artifact in %q: %w", dstDir, err)
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if chmodErr := tmp.Chmod(0o600); chmodErr != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp snapshot artifact %q: %w", tmpPath, chmodErr)
	}
	if copyErr := copyPreservingSparseness(tmp, src); copyErr != nil {
		_ = tmp.Close()
		return fmt.Errorf("extract snapshot artifact %q -> %q: %w", srcPath, dstPath, copyErr)
	}
	if syncErr := tmp.Sync(); syncErr != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync snapshot artifact %q: %w", tmpPath, syncErr)
	}
	if closeErr := tmp.Close(); closeErr != nil {
		return fmt.Errorf("close snapshot artifact %q: %w", tmpPath, closeErr)
	}
	if renameErr := os.Rename(tmpPath, dstPath); renameErr != nil {
		return fmt.Errorf("commit snapshot artifact %q -> %q: %w", tmpPath, dstPath, renameErr)
	}
	cleanupTmp = false
	if chmodErr := os.Chmod(dstPath, 0o600); chmodErr != nil {
		_ = os.Remove(dstPath)
		return fmt.Errorf("enforce 0600 permissions on %q: %w", dstPath, chmodErr)
	}
	return nil
}

func (v *VM) CreateSnapshot(ctx context.Context, spec SnapshotSpec) (retErr error) {
	if v == nil || v.client == nil {
		return fmt.Errorf("%w: vm is not initialized", ErrInvalidSpec)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	v.stopMu.Lock()
	stopped := v.stopped
	v.stopMu.Unlock()
	if stopped {
		return fmt.Errorf("%w: vm %q is already stopped", ErrInvalidSpec, v.id)
	}

	switch spec.Type {
	case SnapshotTypeFull, SnapshotTypeDiff:
	default:
		return fmt.Errorf("%w: unsupported snapshot type %q", ErrInvalidSpec, spec.Type)
	}
	destVMState, err := validateDestArtifactPath("dest_vmstate_path", spec.DestVMStatePath)
	if err != nil {
		return err
	}
	destMem, err := validateDestArtifactPath("dest_mem_file_path", spec.DestMemFilePath)
	if err != nil {
		return err
	}
	chrootVMState, hostChrootVMState, err := resolveChrootTempPath(v.layout.RootDir, spec.ChrootVMStatePath, DefaultSnapshotVMStateChrootPath)
	if err != nil {
		return err
	}
	chrootMem, hostChrootMem, err := resolveChrootTempPath(v.layout.RootDir, spec.ChrootMemFilePath, DefaultSnapshotMemChrootPath)
	if err != nil {
		return err
	}
	if chrootVMState == chrootMem {
		return fmt.Errorf("%w: chroot vmstate and mem paths must differ", ErrInvalidSpec)
	}

	_ = os.Remove(hostChrootVMState)
	_ = os.Remove(hostChrootMem)
	defer func() {
		_ = os.Remove(hostChrootVMState)
		_ = os.Remove(hostChrootMem)
	}()

	if pauseErr := v.client.PatchVM(ctx, VMStatePaused); pauseErr != nil {
		return fmt.Errorf("pause vm %q before snapshot: %w", v.id, pauseErr)
	}

	resumed := false
	defer func() {
		if spec.ResumeAfter && !resumed {
			resumeCtx := context.WithoutCancel(ctx)
			if resumeErr := v.client.PatchVM(resumeCtx, VMStateResumed); resumeErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("resume vm %q after snapshot error: %w", v.id, resumeErr))
			}
		}
	}()

	if snapErr := v.client.PutSnapshotCreate(ctx, SnapshotCreateParams{
		SnapshotType: spec.Type,
		SnapshotPath: chrootVMState,
		MemFilePath:  chrootMem,
	}); snapErr != nil {
		return fmt.Errorf("create %s snapshot for vm %q: %w", spec.Type, v.id, snapErr)
	}

	if extErr := extractNoFollowTo0600(hostChrootVMState, destVMState); extErr != nil {
		return fmt.Errorf("extract vmstate artifact: %w", extErr)
	}
	if extErr := extractNoFollowTo0600(hostChrootMem, destMem); extErr != nil {
		_ = os.Remove(destVMState)
		return fmt.Errorf("extract mem_file artifact: %w", extErr)
	}

	_ = os.Remove(hostChrootVMState)
	_ = os.Remove(hostChrootMem)

	if spec.ResumeAfter {
		if resumeErr := v.client.PatchVM(ctx, VMStateResumed); resumeErr != nil {
			resumed = true
			return fmt.Errorf("resume vm %q after snapshot: %w", v.id, resumeErr)
		}
		resumed = true
	}
	return nil
}
