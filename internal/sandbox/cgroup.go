package sandbox

import (
	"strconv"
	"strings"
)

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
