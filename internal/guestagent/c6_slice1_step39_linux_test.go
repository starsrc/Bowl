//go:build linux

package guestagent

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC6Step39_Linux_WorkloadSysProcAttr_SetsUseCgroupFDAndCgroupFD(t *testing.T) {
	execAttr := workloadSysProcAttr(false, 42)
	require.True(t, execAttr.UseCgroupFD)
	require.Equal(t, 42, execAttr.CgroupFD)
	require.True(t, execAttr.Setpgid)

	ptyAttr := workloadSysProcAttr(true, 42)
	require.True(t, ptyAttr.UseCgroupFD)
	require.Equal(t, 42, ptyAttr.CgroupFD)
	require.True(t, ptyAttr.Setsid)
	require.True(t, ptyAttr.Setctty)

	disabledAttr := workloadSysProcAttr(false, -1)
	require.False(t, disabledAttr.UseCgroupFD)
	require.Zero(t, disabledAttr.CgroupFD)
}
