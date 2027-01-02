//go:build !linux

package sandbox

import (
	"errors"
	"os"
	"os/exec"
)

var errLinuxRequired = errors.New("sandbox: linux host required")

type cgroupHandle struct{}

func preflightHost(string, string) (string, error) {
	return "", errLinuxRequired
}

func createCgroup(string, int, int) (*cgroupHandle, error) {
	return nil, errLinuxRequired
}

func startFirecracker(string, string, *cgroupHandle, int) (*exec.Cmd, error) {
	return nil, errLinuxRequired
}

func (*cgroupHandle) isolateVCPUs(int, int) error   { return nil }
func (*cgroupHandle) memoryCurrent() (int64, error) { return 0, errLinuxRequired }
func (*cgroupHandle) oomKilled() bool               { return false }
func (*cgroupHandle) remove() error                 { return nil }

func openMetricsFIFO(string) (*os.File, error) {
	return nil, errLinuxRequired
}
