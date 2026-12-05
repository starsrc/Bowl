package firecracker

import (
	"context"
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
)

const (
	DefaultCgroupRoot = "/sys/fs/cgroup"
)

type SemVer struct {
	Major      int
	Minor      int
	Patch      int
	PreRelease string
}

var (
	MinFirecrackerVersion = SemVer{Major: 1, Minor: 17, Patch: 0}
	semverTokenRegexp     = regexp.MustCompile(`^v?([0-9]+)\.([0-9]+)\.([0-9]+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$`)
)

func (v SemVer) String() string {
	base := fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
	if v.PreRelease != "" {
		return base + "-" + v.PreRelease
	}
	return base
}

func (v SemVer) LessThan(other SemVer) bool {
	if v.Major != other.Major {
		return v.Major < other.Major
	}
	if v.Minor != other.Minor {
		return v.Minor < other.Minor
	}
	if v.Patch != other.Patch {
		return v.Patch < other.Patch
	}
	if v.PreRelease == other.PreRelease {
		return false
	}
	if v.PreRelease == "" {
		return false
	}
	if other.PreRelease == "" {
		return true
	}
	return v.PreRelease < other.PreRelease
}

func ParseFirecrackerVersion(output string) (SemVer, error) {
	trimmed := strings.TrimSpace(output)
	if trimmed == "" {
		return SemVer{}, fmt.Errorf("%w: empty firecracker --version output", ErrFirecrackerVersionTooOld)
	}
	firstLine, _, _ := strings.Cut(trimmed, "\n")
	for token := range strings.FieldsSeq(firstLine) {
		matches := semverTokenRegexp.FindStringSubmatch(token)
		if matches == nil {
			continue
		}
		major, err := strconv.Atoi(matches[1])
		if err != nil {
			continue
		}
		minor, err := strconv.Atoi(matches[2])
		if err != nil {
			continue
		}
		patch, err := strconv.Atoi(matches[3])
		if err != nil {
			continue
		}
		return SemVer{
			Major:      major,
			Minor:      minor,
			Patch:      patch,
			PreRelease: matches[4],
		}, nil
	}
	return SemVer{}, fmt.Errorf("%w: unable to parse semver from %q", ErrFirecrackerVersionTooOld, firstLine)
}

type KernelVersion struct {
	Major int
	Minor int
	Patch int
	Raw   string
}

var MinKernelVersion = KernelVersion{Major: 6, Minor: 6, Patch: 0}

func (k KernelVersion) String() string {
	if k.Raw != "" {
		return k.Raw
	}
	return fmt.Sprintf("%d.%d.%d", k.Major, k.Minor, k.Patch)
}

func (k KernelVersion) LessThan(other KernelVersion) bool {
	if k.Major != other.Major {
		return k.Major < other.Major
	}
	if k.Minor != other.Minor {
		return k.Minor < other.Minor
	}
	return k.Patch < other.Patch
}

func ParseKernelVersion(release string) (KernelVersion, error) {
	trimmed := strings.TrimSpace(release)
	if trimmed == "" {
		return KernelVersion{}, fmt.Errorf("%w: empty kernel release string", ErrKernelVersionTooOld)
	}
	core := trimmed
	if idx := strings.IndexAny(core, "-+ \t"); idx >= 0 {
		core = core[:idx]
	}
	parts := strings.Split(core, ".")
	if len(parts) < 2 {
		return KernelVersion{}, fmt.Errorf("%w: malformed kernel release %q", ErrKernelVersionTooOld, trimmed)
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil || major < 0 {
		return KernelVersion{}, fmt.Errorf("%w: malformed kernel major version in %q", ErrKernelVersionTooOld, trimmed)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil || minor < 0 {
		return KernelVersion{}, fmt.Errorf("%w: malformed kernel minor version in %q", ErrKernelVersionTooOld, trimmed)
	}
	patch := 0
	if len(parts) >= 3 && parts[2] != "" {
		patch, err = strconv.Atoi(parts[2])
		if err != nil || patch < 0 {
			return KernelVersion{}, fmt.Errorf("%w: malformed kernel patch version in %q", ErrKernelVersionTooOld, trimmed)
		}
	}
	return KernelVersion{
		Major: major,
		Minor: minor,
		Patch: patch,
		Raw:   trimmed,
	}, nil
}

type HostProbe struct {
	FirecrackerVersion func(ctx context.Context, binPath string) (string, error)
	KernelRelease      func() (string, error)
	CheckCgroupV2      func() error
	DisableKSM         func() error
	CheckSchedCore     func() error
	IsolateCoreSched   func(pid int) error
	DetectHostCPU      func() (HostCPUInfo, error)
}

func (p HostProbe) withDefaults() HostProbe {
	def := DefaultHostProbe()
	if p.FirecrackerVersion == nil {
		p.FirecrackerVersion = def.FirecrackerVersion
	}
	if p.KernelRelease == nil {
		p.KernelRelease = def.KernelRelease
	}
	if p.CheckCgroupV2 == nil {
		p.CheckCgroupV2 = def.CheckCgroupV2
	}
	if p.DisableKSM == nil {
		p.DisableKSM = def.DisableKSM
	}
	if p.CheckSchedCore == nil {
		p.CheckSchedCore = def.CheckSchedCore
	}
	if p.IsolateCoreSched == nil {
		p.IsolateCoreSched = def.IsolateCoreSched
	}
	if p.DetectHostCPU == nil {
		p.DetectHostCPU = def.DetectHostCPU
	}
	return p
}

func defaultFirecrackerVersion(ctx context.Context, binPath string) (string, error) {
	trimmed := strings.TrimSpace(binPath)
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty firecracker binary path", ErrInvalidSpec)
	}
	out, err := exec.CommandContext(ctx, trimmed, "--version").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("execute %s --version: %w (%s)", trimmed, err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

type PreflightRequest struct {
	FirecrackerBin    string
	CPUTemplatePolicy string
}

type PreflightReport struct {
	FirecrackerVersion SemVer
	KernelVersion      KernelVersion
	HostCPU            HostCPUInfo
	CPUTemplate        string
}

func RunPreflight(ctx context.Context, req PreflightRequest, probe HostProbe) (PreflightReport, error) {
	if err := ctx.Err(); err != nil {
		return PreflightReport{}, err
	}
	resolvedProbe := probe.withDefaults()

	rawFCVer, err := resolvedProbe.FirecrackerVersion(ctx, req.FirecrackerBin)
	if err != nil {
		return PreflightReport{}, fmt.Errorf("%w: probe firecracker version: %w", ErrFirecrackerVersionTooOld, err)
	}
	fcVer, err := ParseFirecrackerVersion(rawFCVer)
	if err != nil {
		return PreflightReport{}, err
	}
	if fcVer.LessThan(MinFirecrackerVersion) {
		return PreflightReport{}, fmt.Errorf(
			"%w: detected v%s, require >= v%s (CVE-2026-5747 guardrail)",
			ErrFirecrackerVersionTooOld,
			fcVer.String(),
			MinFirecrackerVersion.String(),
		)
	}

	rawKernel, err := resolvedProbe.KernelRelease()
	if err != nil {
		return PreflightReport{}, fmt.Errorf("%w: probe host kernel release: %w", ErrKernelVersionTooOld, err)
	}
	kernelVer, err := ParseKernelVersion(rawKernel)
	if err != nil {
		return PreflightReport{}, err
	}
	if kernelVer.LessThan(MinKernelVersion) {
		return PreflightReport{}, fmt.Errorf(
			"%w: detected %s, require >= %s",
			ErrKernelVersionTooOld,
			kernelVer.String(),
			MinKernelVersion.String(),
		)
	}

	if cgroupErr := resolvedProbe.CheckCgroupV2(); cgroupErr != nil {
		return PreflightReport{}, fmt.Errorf("%w: %w", ErrCgroupV2Unavailable, cgroupErr)
	}

	if ksmErr := resolvedProbe.DisableKSM(); ksmErr != nil {
		return PreflightReport{}, fmt.Errorf("%w: %w", ErrKSMDisableFailed, ksmErr)
	}

	if schedErr := resolvedProbe.CheckSchedCore(); schedErr != nil {
		return PreflightReport{}, fmt.Errorf("%w: %w", ErrSchedCoreUnavailable, schedErr)
	}

	hostCPU, err := resolvedProbe.DetectHostCPU()
	if err != nil {
		return PreflightReport{}, fmt.Errorf("%w: detect host cpu: %w", ErrUnsupportedHostCPU, err)
	}
	cpuTemplate, err := ResolveCPUTemplate(req.CPUTemplatePolicy, hostCPU)
	if err != nil {
		return PreflightReport{}, err
	}

	return PreflightReport{
		FirecrackerVersion: fcVer,
		KernelVersion:      kernelVer,
		HostCPU:            hostCPU,
		CPUTemplate:        cpuTemplate,
	}, nil
}
