package bowlvs_test

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC8Step58_DepGuard_ThinBinariesAndGuestProtoIsolateBowlVSAndEBPF(t *testing.T) {
	targets := []string{
		"github.com/starsrc/bowl/cmd/bowl",
		"github.com/starsrc/bowl/cmd/bowl-guest",
		"github.com/starsrc/bowl/internal/guestproto",
	}

	for _, target := range targets {
		t.Run(target, func(t *testing.T) {
			cmd := exec.Command("go", "list", "-deps", target)
			cmd.Env = append(cmd.Environ(), "GOWORK=off", "GOOS=linux", "CGO_ENABLED=0")
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, "go list -deps %s failed: %s", target, string(out))

			var forbidden []string
			for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
				pkg := strings.TrimSpace(line)
				if pkg == "" {
					continue
				}
				if pkg == "github.com/starsrc/bowl/internal/bowlvs" ||
					strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/bowlvs/") ||
					pkg == "github.com/starsrc/bowl/internal/egress" ||
					strings.HasPrefix(pkg, "github.com/starsrc/bowl/internal/egress/") ||
					pkg == "github.com/cilium/ebpf" ||
					strings.HasPrefix(pkg, "github.com/cilium/ebpf/") {
					forbidden = append(forbidden, pkg)
				}
			}
			require.Empty(t, forbidden, "%s must not transitively depend on internal/bowlvs, internal/egress, or cilium/ebpf", target)
		})
	}
}

func TestC8Step56_DepGuard_BowlVSHasZeroExecOrClangShellOut(t *testing.T) {
	for _, goos := range []string{"linux", "darwin"} {
		t.Run(goos, func(t *testing.T) {
			cmd := exec.Command("go", "list", "-f", "{{range .Imports}}{{.}}\n{{end}}", "github.com/starsrc/bowl/internal/bowlvs")
			cmd.Env = append(cmd.Environ(), "GOWORK=off", "GOOS="+goos, "CGO_ENABLED=0")
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, "go list imports failed: %s", string(out))

			for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
				pkg := strings.TrimSpace(line)
				require.NotEqual(t, "os/exec", pkg, "internal/bowlvs must not shell out via os/exec on %s", goos)
			}
		})
	}
}
