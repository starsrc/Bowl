package firecracker

import (
	"bufio"
	"bytes"
	"fmt"
	"strings"
)

const (
	BaseMountModeVirtioPmem = "virtio-pmem"
	BaseMountModeVirtioBlk  = "virtio-blk"

	CPUTemplateAuto = "auto"
	CPUTemplateNone = "none"
	CPUTemplateT2S  = "T2S"
	CPUTemplateT2A  = "T2A"
	CPUTemplateV1N1 = "V1N1"

	CPUArchAMD64 = "amd64"
	CPUArchARM64 = "arm64"

	CPUVendorIntel = "GenuineIntel"
	CPUVendorAMD   = "AuthenticAMD"
)

type HostCPUInfo struct {
	Arch   string
	Vendor string
}

func NormalizeBaseMountMode(raw string) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return BaseMountModeVirtioPmem, nil
	}
	switch trimmed {
	case BaseMountModeVirtioPmem, BaseMountModeVirtioBlk:
		return trimmed, nil
	default:
		return "", fmt.Errorf("%w: %q (allowed: %q, %q)", ErrUnsupportedBaseMountMode, raw, BaseMountModeVirtioPmem, BaseMountModeVirtioBlk)
	}
}

func normalizeCPUArch(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "amd64", "x86_64":
		return CPUArchAMD64
	case "arm64", "aarch64":
		return CPUArchARM64
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

func ParseCPUInfo(goarch string, cpuinfo []byte) HostCPUInfo {
	info := HostCPUInfo{
		Arch: normalizeCPUArch(goarch),
	}
	scanner := bufio.NewScanner(bytes.NewReader(cpuinfo))
	for scanner.Scan() {
		line := scanner.Text()
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(key), "vendor_id") {
			info.Vendor = strings.TrimSpace(val)
			break
		}
	}
	return info
}

func ResolveCPUTemplate(policy string, host HostCPUInfo) (string, error) {
	trimmed := strings.TrimSpace(policy)
	if trimmed == "" {
		trimmed = CPUTemplateAuto
	}
	arch := normalizeCPUArch(host.Arch)
	vendor := strings.TrimSpace(host.Vendor)

	switch trimmed {
	case CPUTemplateNone:
		return "", nil
	case CPUTemplateAuto:
		switch arch {
		case CPUArchAMD64:
			switch vendor {
			case CPUVendorIntel:
				return CPUTemplateT2S, nil
			case CPUVendorAMD:
				return CPUTemplateT2A, nil
			default:
				return "", fmt.Errorf(
					"%w: arch=%q vendor=%q; configure an explicit CPU template override (%q, %q, or %q)",
					ErrUnsupportedHostCPU,
					arch,
					vendor,
					CPUTemplateNone,
					CPUTemplateT2S,
					CPUTemplateT2A,
				)
			}
		case CPUArchARM64:
			return CPUTemplateV1N1, nil
		default:
			return "", fmt.Errorf(
				"%w: arch=%q vendor=%q; configure an explicit CPU template override (%q, %q, %q, or %q)",
				ErrUnsupportedHostCPU,
				arch,
				vendor,
				CPUTemplateNone,
				CPUTemplateT2S,
				CPUTemplateT2A,
				CPUTemplateV1N1,
			)
		}
	case CPUTemplateT2S, CPUTemplateT2A:
		if arch != CPUArchAMD64 {
			return "", fmt.Errorf("%w: template %q requires %s host, got %q", ErrIncompatibleCPUTemplate, trimmed, CPUArchAMD64, arch)
		}
		return trimmed, nil
	case CPUTemplateV1N1:
		if arch != CPUArchARM64 {
			return "", fmt.Errorf("%w: template %q requires %s host, got %q", ErrIncompatibleCPUTemplate, trimmed, CPUArchARM64, arch)
		}
		return trimmed, nil
	default:
		return "", fmt.Errorf(
			"%w: %q (allowed: %q, %q, %q, %q, %q)",
			ErrInvalidCPUTemplatePolicy,
			policy,
			CPUTemplateAuto,
			CPUTemplateNone,
			CPUTemplateT2S,
			CPUTemplateT2A,
			CPUTemplateV1N1,
		)
	}
}

var forbiddenBootArgSegments = map[string]struct{}{
	"grant":         {},
	"grants":        {},
	"grantv2":       {},
	"token":         {},
	"tokens":        {},
	"secret":        {},
	"secrets":       {},
	"password":      {},
	"passwd":        {},
	"apikey":        {},
	"bearer":        {},
	"credential":    {},
	"credentials":   {},
	"jwt":           {},
	"auth":          {},
	"authorization": {},
	"privatekey":    {},
}

var forbiddenBootArgSubstrings = []string{
	"api_key",
	"api-key",
	"private_key",
	"private-key",
	"session_key",
	"session-key",
	"grant_v2",
	"grant-v2",
}

func containsVhostUserToken(raw string) bool {
	lower := strings.ToLower(raw)
	return strings.Contains(lower, "vhost-user") || strings.Contains(lower, "vhost_user")
}

func containsSharedMemoryToken(raw string) bool {
	lower := strings.ToLower(raw)
	return strings.Contains(lower, "shared=on")
}

func ValidateBootArgs(bootArgs string) error {
	if strings.ContainsAny(bootArgs, "\x00\r\n") {
		return fmt.Errorf("%w: boot_args must not contain NUL or newline characters", ErrForbiddenBootArgs)
	}
	for token := range strings.FieldsSeq(bootArgs) {
		if containsSharedMemoryToken(token) {
			return fmt.Errorf("%w: forbidden kernel boot_arg %q", ErrForbiddenSharedMemory, token)
		}
		if containsVhostUserToken(token) {
			return fmt.Errorf("%w: forbidden kernel boot_arg %q", ErrForbiddenVhostUser, token)
		}
		rawKey, rawVal, hasEq := strings.Cut(token, "=")
		lowerKey := strings.ToLower(strings.TrimLeft(rawKey, "-."))
		for _, sub := range forbiddenBootArgSubstrings {
			if strings.Contains(lowerKey, sub) {
				return fmt.Errorf("%w: key %q must be transmitted post-boot over privileged vsock", ErrForbiddenBootArgs, rawKey)
			}
		}
		segments := strings.FieldsFunc(lowerKey, func(r rune) bool {
			return r == '.' || r == '_' || r == '-' || r == '/'
		})
		for _, seg := range segments {
			if _, forbidden := forbiddenBootArgSegments[seg]; forbidden {
				return fmt.Errorf("%w: key %q must be transmitted post-boot over privileged vsock", ErrForbiddenBootArgs, rawKey)
			}
		}
		if hasEq {
			lowerVal := strings.ToLower(rawVal)
			if strings.HasPrefix(lowerVal, "bowl_grant_") || strings.HasPrefix(lowerVal, "bearer:") {
				return fmt.Errorf("%w: key %q carries secret material that must travel over privileged vsock", ErrForbiddenBootArgs, rawKey)
			}
		}
	}
	return nil
}
