package guestagent

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

type BootstrapConfig struct {
	SkipPseudoFS      bool
	WorkloadCgroupDir string
	MountOverlay      bool
	LowerSource       string
	LowerFSType       string
	LowerMountDir     string
	UpperSource       string
	UpperFSType       string
	UpperMountDir     string
	OverlayMountDir   string
	PivotRoot         bool
	OldRootDir        string
	SkipNetwork       bool
	NetOps            NetBootstrapOps
	ResolvConfPath    string
}

type pseudoFSMount struct {
	source string
	target string
	fstype string
	flags  uintptr
	data   string
}

var defaultPseudoFSMounts = []pseudoFSMount{
	{source: "proc", target: "/proc", fstype: "proc", flags: MSNoSUID | MSNoDev | MSNoExec},
	{source: "sysfs", target: "/sys", fstype: "sysfs", flags: MSNoSUID | MSNoDev | MSNoExec},
	{source: "devtmpfs", target: "/dev", fstype: "devtmpfs", flags: MSNoSUID},
	{source: "devpts", target: "/dev/pts", fstype: "devpts", flags: MSNoSUID | MSNoExec, data: "gid=5,mode=620,ptmxmode=0666"},
	{source: "tmpfs", target: "/dev/shm", fstype: "tmpfs", flags: MSNoSUID | MSNoDev},
	{source: "tmpfs", target: "/run", fstype: "tmpfs", flags: MSNoSUID | MSNoDev},
	{source: "cgroup2", target: "/sys/fs/cgroup", fstype: "cgroup2", flags: MSNoSUID | MSNoDev | MSNoExec},
}

type BootstrapState struct {
	mu                sync.Mutex
	ops               SysOps
	lowerExt4FD       int
	lowerExt4Detached bool
	workloadCgroupDir string
	workloadCgroupFD  int
	overlayMounted    bool
	pseudoFSMounted   []string
	networkConfigured bool
}

func Bootstrap(cfg BootstrapConfig, ops SysOps) (*BootstrapState, error) {
	if ops == nil {
		ops = DefaultSysOps()
	}
	st := &BootstrapState{
		ops:              ops,
		lowerExt4FD:      -1,
		workloadCgroupFD: -1,
	}

	if !cfg.SkipPseudoFS {
		for _, m := range defaultPseudoFSMounts {
			if err := ops.MkdirAll(m.target, 0o755); err != nil {
				return nil, fmt.Errorf("mkdir %s: %w", m.target, err)
			}
			if err := ops.Mount(m.source, m.target, m.fstype, m.flags, m.data); err != nil {
				if errors.Is(err, syscall.EBUSY) {
					st.pseudoFSMounted = append(st.pseudoFSMounted, m.target)
					continue
				}
				return nil, fmt.Errorf("mount %s (%s): %w", m.target, m.fstype, err)
			}
			st.pseudoFSMounted = append(st.pseudoFSMounted, m.target)
		}
	}

	if cfg.MountOverlay {
		if cfg.LowerSource == "" || cfg.UpperSource == "" {
			return nil, fmt.Errorf("%w: overlay requires LowerSource and UpperSource", ErrInvalidArgument)
		}
		lowerFSType := cfg.LowerFSType
		if lowerFSType == "" {
			lowerFSType = "erofs"
		}
		lowerDir := cfg.LowerMountDir
		if lowerDir == "" {
			lowerDir = "/mnt/lower"
		}
		upperFSType := cfg.UpperFSType
		if upperFSType == "" {
			upperFSType = "ext4"
		}
		upperDir := cfg.UpperMountDir
		if upperDir == "" {
			upperDir = "/mnt/upper"
		}
		overlayDir := cfg.OverlayMountDir
		if overlayDir == "" {
			overlayDir = "/mnt/root"
		}
		oldRootDir := cfg.OldRootDir
		if oldRootDir == "" {
			oldRootDir = ".oldroot"
		}

		for _, dir := range []string{lowerDir, upperDir, overlayDir} {
			if err := ops.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("mkdir %s: %w", dir, err)
			}
		}

		if err := ops.Mount(cfg.LowerSource, lowerDir, lowerFSType, MSReadOnly, ""); err != nil {
			return nil, fmt.Errorf("mount lower %s: %w", lowerDir, err)
		}
		if err := ops.Mount(cfg.UpperSource, upperDir, upperFSType, 0, ""); err != nil {
			return nil, fmt.Errorf("mount upper %s: %w", upperDir, err)
		}

		ovUpper := filepath.Join(upperDir, "upper")
		ovWork := filepath.Join(upperDir, "work")
		for _, dir := range []string{ovUpper, ovWork} {
			if err := ops.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("mkdir %s: %w", dir, err)
			}
		}

		fd, err := ops.OpenDirFD(upperDir)
		if err != nil {
			return nil, fmt.Errorf("open lower ext4 dir fd %s: %w", upperDir, err)
		}
		st.lowerExt4FD = fd

		ovData := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s", lowerDir, ovUpper, ovWork)
		if err := ops.Mount("overlay", overlayDir, "overlay", 0, ovData); err != nil {
			_ = st.Close()
			return nil, fmt.Errorf("mount overlay %s: %w", overlayDir, err)
		}
		st.overlayMounted = true

		if err := ops.Unmount(upperDir, MNTDetach); err != nil {
			_ = st.Close()
			return nil, fmt.Errorf("detach lower ext4 mount %s: %w", upperDir, err)
		}
		st.lowerExt4Detached = true

		if cfg.PivotRoot {
			putOld := filepath.Join(overlayDir, oldRootDir)
			if err := ops.MkdirAll(putOld, 0o700); err != nil {
				_ = st.Close()
				return nil, fmt.Errorf("mkdir oldroot %s: %w", putOld, err)
			}
			if err := ops.PivotRoot(overlayDir, putOld); err != nil {
				_ = st.Close()
				return nil, fmt.Errorf("pivot_root %s: %w", overlayDir, err)
			}
			if err := ops.Chdir("/"); err != nil {
				_ = st.Close()
				return nil, fmt.Errorf("chdir /: %w", err)
			}
			if err := ops.Unmount(filepath.Join("/", oldRootDir), MNTDetach); err != nil {
				_ = st.Close()
				return nil, fmt.Errorf("detach oldroot: %w", err)
			}
		}
	}

	cgDir := strings.TrimSpace(cfg.WorkloadCgroupDir)
	if cgDir == "" && !cfg.SkipPseudoFS {
		cgDir = DefaultWorkloadCgroupDir
	}
	if cgDir != "" {
		if err := ops.MkdirAll(cgDir, 0o755); err != nil {
			_ = st.Close()
			return nil, fmt.Errorf("mkdir workload cgroup %s: %w", cgDir, err)
		}
		cgFD, err := ops.OpenCgroupFD(cgDir)
		if err == nil {
			st.workloadCgroupDir = cgDir
			st.workloadCgroupFD = cgFD
		} else if !errors.Is(err, ErrUnsupportedOS) {
			_ = st.Close()
			return nil, fmt.Errorf("open workload cgroup fd %s: %w", cgDir, err)
		}
	}

	if !cfg.SkipNetwork && (cfg.NetOps != nil || ops == DefaultSysOps()) {
		configured, netErr := BootstrapNetwork(NetBootstrapConfig{
			ResolvConfPath: cfg.ResolvConfPath,
		}, cfg.NetOps)
		if netErr != nil {
			_ = st.Close()
			return nil, fmt.Errorf("bootstrap guest network: %w", netErr)
		}
		st.networkConfigured = configured
	}

	return st, nil
}

func (s *BootstrapState) LowerExt4FD() (int, bool) {
	if s == nil {
		return -1, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lowerExt4FD < 0 {
		return -1, false
	}
	return s.lowerExt4FD, true
}

func (s *BootstrapState) LowerExt4Detached() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lowerExt4Detached
}

func (s *BootstrapState) WorkloadCgroupFD() (int, bool) {
	if s == nil {
		return -1, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.workloadCgroupFD < 0 {
		return -1, false
	}
	return s.workloadCgroupFD, true
}

func (s *BootstrapState) WorkloadCgroupDir() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.workloadCgroupDir
}

func (s *BootstrapState) NetworkConfigured() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.networkConfigured
}

func (s *BootstrapState) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	fd := s.lowerExt4FD
	s.lowerExt4FD = -1
	cgFD := s.workloadCgroupFD
	s.workloadCgroupFD = -1
	ops := s.ops
	s.mu.Unlock()
	if ops == nil {
		return nil
	}
	var errs error
	if fd >= 0 {
		errs = errors.Join(errs, ops.CloseFD(fd))
	}
	if cgFD >= 0 {
		errs = errors.Join(errs, ops.CloseCgroupFD(cgFD))
	}
	return errs
}
