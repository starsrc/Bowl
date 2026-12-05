package main

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC1Step6_DepGuard_BowlGuestBinaryHasZeroDiskPebbleOrPrometheusDeps(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "github.com/starsrc/bowl/cmd/bowl-guest")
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
			strings.Contains(pkg, "pebble") ||
			strings.Contains(pkg, "prometheus") {
			forbidden = append(forbidden, pkg)
		}
	}
	require.Empty(t, forbidden, "cmd/bowl-guest must not transitively depend on internal/disk, pebble, or prometheus")
}
