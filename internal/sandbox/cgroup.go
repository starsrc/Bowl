package sandbox

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	hostVMMCPUHeadroom  = 2
	cpuQuotaPeriodMicro = 100_000
)

func cgroupCPUMax(vcpu int) string {
	return fmt.Sprintf("%d %d", (vcpu+max(hostVMMCPUHeadroom, vcpu))*cpuQuotaPeriodMicro, cpuQuotaPeriodMicro)
}

func parseMemoryEventsOOMKill(raw []byte) uint64 {
	for line := range strings.SplitSeq(string(raw), "\n") {
		if after, ok := strings.CutPrefix(line, "oom_kill "); ok {
			if v, err := strconv.ParseUint(strings.TrimSpace(after), 10, 64); err == nil {
				return v
			}
		}
	}
	return 0
}
