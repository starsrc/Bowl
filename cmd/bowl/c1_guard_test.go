package main

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC1Step6_DepGuard_BowlCLIBinaryHasZeroServerEngineOrPrometheusDeps(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "github.com/starsrc/bowl/cmd/bowl")
	cmd.Env = append(cmd.Environ(), "GOWORK=off", "GOOS=linux", "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "go list -deps failed: %s", string(out))

	var forbidden []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == "" {
			continue
		}
		if pkg == "github.com/starsrc/bowl/internal/disk" ||
			strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/disk/") ||
			pkg == "github.com/starsrc/bowl/internal/blk" ||
			strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/blk/") ||
			pkg == "github.com/starsrc/bowl/internal/vfs" ||
			strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/vfs/") ||
			pkg == "github.com/starsrc/bowl/internal/api/storage" ||
			strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/api/storage/") ||
			pkg == "github.com/starsrc/bowl/internal/api/hostuds" ||
			strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/api/hostuds/") ||
			pkg == "github.com/starsrc/bowl/internal/sandbox" ||
			strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/sandbox/") ||
			pkg == "github.com/starsrc/bowl/internal/firecracker" ||
			strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/firecracker/") ||
			pkg == "github.com/starsrc/bowl/internal/computestore" ||
			strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/computestore/") ||
			pkg == "github.com/starsrc/bowl/internal/uffd" ||
			strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/uffd/") ||
			strings.Contains(pkg, "pebble") ||
			strings.Contains(pkg, "prometheus") {
			forbidden = append(forbidden, pkg)
		}
	}
	require.Empty(t, forbidden, "cmd/bowl must not transitively depend on internal/disk, internal/blk, internal/vfs, internal/api/*, internal/sandbox, internal/firecracker, internal/computestore, internal/uffd, pebble, or prometheus")
}
