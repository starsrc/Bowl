package sandbox

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const cpuQuotaPeriodMicro = 100_000

func cgroupCPUMax(vcpu int) string {
	return fmt.Sprintf("%d %d", vcpu*cpuQuotaPeriodMicro, cpuQuotaPeriodMicro)
}

func readVCPUTIDs(taskDir string) ([]string, error) {
	entries, err := os.ReadDir(taskDir)
	if err != nil {
		return nil, err
	}
	var tids []string
	for _, entry := range entries {
		raw, err := os.ReadFile(filepath.Join(taskDir, entry.Name(), "comm"))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		if strings.HasPrefix(string(raw), "fc_vcpu") {
			tids = append(tids, entry.Name())
		}
	}
	return tids, nil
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
