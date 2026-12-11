package guestagent

import "strings"

func parseCgroupFrozen(events []byte) (frozen, found bool) {
	for line := range strings.SplitSeq(string(events), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "frozen" {
			switch fields[1] {
			case "1":
				return true, true
			case "0":
				return false, true
			}
		}
	}
	return false, false
}
