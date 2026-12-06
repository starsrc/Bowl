package computestore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	defaultCgroupRoot         = "/sys/fs/cgroup"
	defaultVerifyTimeout      = 2 * time.Second
	defaultVerifyPollInterval = 20 * time.Millisecond
)

type OrphanCleaner interface {
	CleanOrphan(ctx context.Context, rec SandboxRecord) error
}

type OrphanCleanerFunc func(ctx context.Context, rec SandboxRecord) error

func (f OrphanCleanerFunc) CleanOrphan(ctx context.Context, rec SandboxRecord) error {
	return f(ctx, rec)
}

type OSOrphanCleanerOptions struct {
	CgroupRoot             string
	AllowedChrootBaseDir   string
	AllowedSnapshotBaseDir string
	VerifyTimeout          time.Duration
	VerifyPollInterval     time.Duration
	KillPID                func(pid int) error
	UblkCleaner            func(ctx context.Context, devID int32) error
	TapCleaner             func(ctx context.Context, tapName string) error
	SnapshotCleaner        func(ctx context.Context, rec SnapshotRecord) error
}

type OSOrphanCleaner struct {
	cgroupRoot             string
	allowedChrootBaseDir   string
	allowedSnapshotBaseDir string
	verifyTimeout          time.Duration
	verifyPollInterval     time.Duration
	killPID                func(pid int) error
	ublkCleaner            func(ctx context.Context, devID int32) error
	tapCleaner             func(ctx context.Context, tapName string) error
	snapshotCleaner        func(ctx context.Context, rec SnapshotRecord) error
}

func NewOSOrphanCleaner(opts OSOrphanCleanerOptions) *OSOrphanCleaner {
	cgroupRoot := strings.TrimSpace(opts.CgroupRoot)
	if cgroupRoot == "" {
		cgroupRoot = defaultCgroupRoot
	}
	verifyTimeout := opts.VerifyTimeout
	if verifyTimeout <= 0 {
		verifyTimeout = defaultVerifyTimeout
	}
	pollInterval := opts.VerifyPollInterval
	if pollInterval <= 0 {
		pollInterval = defaultVerifyPollInterval
	}
	killPID := opts.KillPID
	if killPID == nil {
		killPID = defaultKillPID
	}
	var allowedChroot string
	if raw := strings.TrimSpace(opts.AllowedChrootBaseDir); raw != "" {
		allowedChroot = filepath.Clean(raw)
	}
	var allowedSnapshot string
	if raw := strings.TrimSpace(opts.AllowedSnapshotBaseDir); raw != "" {
		allowedSnapshot = filepath.Clean(raw)
	}
	return &OSOrphanCleaner{
		cgroupRoot:             filepath.Clean(cgroupRoot),
		allowedChrootBaseDir:   allowedChroot,
		allowedSnapshotBaseDir: allowedSnapshot,
		verifyTimeout:          verifyTimeout,
		verifyPollInterval:     pollInterval,
		killPID:                killPID,
		ublkCleaner:            opts.UblkCleaner,
		tapCleaner:             opts.TapCleaner,
		snapshotCleaner:        opts.SnapshotCleaner,
	}
}

func (c *OSOrphanCleaner) CleanOrphanSnapshot(ctx context.Context, rec SnapshotRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	rawPaths := []string{rec.VMStatePath, rec.MemFilePath, rec.REAPPath}
	seenPaths := make(map[string]struct{}, len(rawPaths))
	candidateDirs := make(map[string]struct{}, len(rawPaths))

	for _, raw := range rawPaths {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if _, dup := seenPaths[trimmed]; dup {
			continue
		}
		seenPaths[trimmed] = struct{}{}

		cleanedPath, err := c.cleanSnapshotArtifactFile(ctx, trimmed)
		if err != nil {
			return err
		}
		if cleanedPath != "" {
			candidateDirs[filepath.Dir(cleanedPath)] = struct{}{}
		}
	}

	if c.allowedSnapshotBaseDir != "" && rec.SnapshotID != "" {
		for dir := range candidateDirs {
			if filepath.Base(dir) != rec.SnapshotID {
				continue
			}
			if containedDir, err := resolveContainedPath(c.allowedSnapshotBaseDir, dir, false); err == nil {
				_ = os.Remove(containedDir)
			}
		}
	}

	if c.snapshotCleaner != nil {
		if err := c.snapshotCleaner(ctx, rec); err != nil {
			return fmt.Errorf("clean orphan snapshot hook %s: %w", rec.SnapshotID, err)
		}
	}

	return nil
}

func (c *OSOrphanCleaner) cleanSnapshotArtifactFile(ctx context.Context, rawPath string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if strings.Contains(rawPath, "\x00") || !filepath.IsAbs(rawPath) {
		return "", fmt.Errorf("invalid orphan snapshot artifact path %q: must be an absolute path", rawPath)
	}
	cleanPath := filepath.Clean(rawPath)
	if cleanPath == string(filepath.Separator) || cleanPath == "." {
		return "", fmt.Errorf("refusing to remove root snapshot artifact path %q", cleanPath)
	}
	if c.allowedSnapshotBaseDir != "" {
		contained, err := resolveContainedPath(c.allowedSnapshotBaseDir, cleanPath, false)
		if err != nil {
			return "", fmt.Errorf("orphan snapshot artifact %q outside allowed snapshot base %q: %w", cleanPath, c.allowedSnapshotBaseDir, err)
		}
		cleanPath = contained
	}

	if _, statErr := os.Lstat(cleanPath); errors.Is(statErr, os.ErrNotExist) {
		return cleanPath, nil
	} else if statErr != nil {
		return "", fmt.Errorf("stat orphan snapshot artifact %q: %w", cleanPath, statErr)
	}

	if rmErr := os.Remove(cleanPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return "", fmt.Errorf("remove orphan snapshot artifact %q: %w", cleanPath, rmErr)
	}

	if _, verifyErr := os.Lstat(cleanPath); verifyErr == nil {
		return "", fmt.Errorf("verify orphan snapshot artifact removed %q: path still exists", cleanPath)
	} else if !errors.Is(verifyErr, os.ErrNotExist) {
		return "", fmt.Errorf("verify orphan snapshot artifact removed %q: %w", cleanPath, verifyErr)
	}

	return cleanPath, nil
}

func (c *OSOrphanCleaner) CleanOrphan(ctx context.Context, rec SandboxRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if cgroupPath := strings.TrimSpace(rec.CgroupPath); cgroupPath != "" {
		if err := c.cleanCgroup(ctx, cgroupPath); err != nil {
			return err
		}
	}

	if chrootDir := strings.TrimSpace(rec.ChrootDir); chrootDir != "" {
		if err := c.cleanChroot(ctx, chrootDir); err != nil {
			return err
		}
	}

	if rec.UblkDevID != nil && c.ublkCleaner != nil {
		if err := c.ublkCleaner(ctx, *rec.UblkDevID); err != nil {
			return fmt.Errorf("clean orphan ublk device %d: %w", *rec.UblkDevID, err)
		}
	}

	if tapName := strings.TrimSpace(rec.TapName); tapName != "" && c.tapCleaner != nil {
		if err := c.tapCleaner(ctx, tapName); err != nil {
			return fmt.Errorf("clean orphan tap %q: %w", tapName, err)
		}
	}

	return nil
}

func (c *OSOrphanCleaner) cleanCgroup(ctx context.Context, rawPath string) error {
	cgroupDir, err := resolveContainedPath(c.cgroupRoot, rawPath, true)
	if err != nil {
		return fmt.Errorf("invalid orphan cgroup path %q: %w", rawPath, err)
	}

	if _, statErr := os.Lstat(cgroupDir); errors.Is(statErr, os.ErrNotExist) {
		return nil
	} else if statErr != nil {
		return fmt.Errorf("stat orphan cgroup %q: %w", cgroupDir, statErr)
	}

	killPath := filepath.Join(cgroupDir, "cgroup.kill")
	if killErr := writeCgroupKill(killPath); killErr != nil {
		if !errors.Is(killErr, os.ErrNotExist) {
			return fmt.Errorf("trigger cgroup.kill %q: %w", killPath, killErr)
		}
		if fallbackErr := c.killCgroupProcsFallback(cgroupDir); fallbackErr != nil {
			return fallbackErr
		}
	}

	if waitErr := c.waitCgroupProcsEmpty(ctx, filepath.Join(cgroupDir, "cgroup.procs")); waitErr != nil {
		return waitErr
	}

	if rmErr := os.Remove(cgroupDir); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return fmt.Errorf("remove orphan cgroup %q: %w", cgroupDir, rmErr)
	}

	if _, verifyErr := os.Lstat(cgroupDir); verifyErr == nil {
		return fmt.Errorf("verify orphan cgroup removed %q: directory still exists", cgroupDir)
	} else if !errors.Is(verifyErr, os.ErrNotExist) {
		return fmt.Errorf("verify orphan cgroup removed %q: %w", cgroupDir, verifyErr)
	}

	return nil
}

func (c *OSOrphanCleaner) cleanChroot(ctx context.Context, rawDir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.Contains(rawDir, "\x00") || !filepath.IsAbs(rawDir) {
		return fmt.Errorf("invalid orphan chroot dir %q: must be an absolute path", rawDir)
	}
	chrootDir := filepath.Clean(rawDir)
	if chrootDir == string(filepath.Separator) || chrootDir == "." {
		return fmt.Errorf("refusing to remove root chroot dir %q", chrootDir)
	}
	if c.allowedChrootBaseDir != "" {
		contained, err := resolveContainedPath(c.allowedChrootBaseDir, chrootDir, false)
		if err != nil {
			return fmt.Errorf("orphan chroot dir %q outside allowed base %q: %w", chrootDir, c.allowedChrootBaseDir, err)
		}
		chrootDir = contained
	}

	if _, statErr := os.Lstat(chrootDir); errors.Is(statErr, os.ErrNotExist) {
		return nil
	} else if statErr != nil {
		return fmt.Errorf("stat orphan chroot %q: %w", chrootDir, statErr)
	}

	if rmErr := os.RemoveAll(chrootDir); rmErr != nil {
		makeDirsWritable(chrootDir)
		if retryErr := os.RemoveAll(chrootDir); retryErr != nil {
			return fmt.Errorf("remove orphan chroot %q: %w", chrootDir, retryErr)
		}
	}

	if _, verifyErr := os.Lstat(chrootDir); verifyErr == nil {
		return fmt.Errorf("verify orphan chroot removed %q: path still exists", chrootDir)
	} else if !errors.Is(verifyErr, os.ErrNotExist) {
		return fmt.Errorf("verify orphan chroot removed %q: %w", chrootDir, verifyErr)
	}

	return nil
}

func writeCgroupKill(killPath string) error {
	f, err := os.OpenFile(killPath, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, writeErr := f.WriteString("1")
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func (c *OSOrphanCleaner) killCgroupProcsFallback(cgroupDir string) error {
	procsPath := filepath.Join(cgroupDir, "cgroup.procs")
	pids, err := readCgroupProcs(procsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read fallback cgroup.procs %q: %w", procsPath, err)
	}
	for _, pid := range pids {
		if killErr := c.killPID(pid); killErr != nil && !errors.Is(killErr, syscall.ESRCH) {
			return fmt.Errorf("kill orphan pid %d from %q: %w", pid, procsPath, killErr)
		}
	}
	return nil
}

func (c *OSOrphanCleaner) waitCgroupProcsEmpty(ctx context.Context, procsPath string) error {
	deadline := time.Now().Add(c.verifyTimeout)
	for {
		pids, err := readCgroupProcs(procsPath)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("verify cgroup.procs %q: %w", procsPath, err)
		}
		if len(pids) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("verify cgroup.procs %q: %d live process(es) remaining", procsPath, len(pids))
		}
		timer := time.NewTimer(c.verifyPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func readCgroupProcs(procsPath string) ([]int, error) {
	data, err := os.ReadFile(procsPath)
	if err != nil {
		return nil, err
	}
	fields := strings.Fields(string(data))
	pids := make([]int, 0, len(fields))
	for _, field := range fields {
		pid, parseErr := strconv.Atoi(field)
		if parseErr != nil {
			return nil, fmt.Errorf("parse pid %q: %w", field, parseErr)
		}
		pids = append(pids, pid)
	}
	return pids, nil
}

func resolveContainedPath(base, rawTarget string, allowRelative bool) (string, error) {
	if strings.Contains(rawTarget, "\x00") {
		return "", errors.New("path contains NUL byte")
	}
	cleanBase := filepath.Clean(base)
	var candidate string
	if filepath.IsAbs(rawTarget) {
		candidate = filepath.Clean(rawTarget)
	} else {
		if !allowRelative {
			return "", errors.New("path must be absolute")
		}
		candidate = filepath.Clean(filepath.Join(cleanBase, rawTarget))
	}
	rel, err := filepath.Rel(cleanBase, candidate)
	if err != nil {
		return "", err
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes base %q", candidate, cleanBase)
	}
	return candidate, nil
}

func makeDirsWritable(root string) {
	_ = os.Chmod(root, 0o700)
	entries, err := os.ReadDir(root)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			makeDirsWritable(filepath.Join(root, entry.Name()))
		}
	}
}

func defaultKillPID(pid int) error {
	if pid <= 0 {
		return nil
	}
	return syscall.Kill(pid, syscall.SIGKILL)
}
