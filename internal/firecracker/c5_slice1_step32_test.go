package firecracker_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/firecracker"
)

func TestC5Step32_VM_GivenUnexpectedProcessCrash_WhenWatchingDone_ThenClosesAndExposesExitErr(t *testing.T) {
	dir := shortTempDir(t)
	chrootBase := filepath.Join(dir, "j")
	cgroupRoot := filepath.Join(dir, "cg")
	spec := validVMSpec(chrootBase)

	layout, err := firecracker.ComputeChrootLayout(spec, cgroupRoot)
	require.NoError(t, err)

	proc := newFakeProcess(7101, nil)
	driver := firecracker.NewDriver(firecracker.DriverOptions{
		Probe:      passingHostProbe(),
		CgroupRoot: cgroupRoot,
		ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
			return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
		}),
		ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, _ []string) (firecracker.ProcessHandle, error) {
			_ = startFakeFirecrackerServer(t, layout.HostAPISocketPath, "1.17.0")
			return proc, nil
		}),
		APISocketTimeout:      2 * time.Second,
		APISocketPollInterval: 5 * time.Millisecond,
	})

	vm, err := driver.Start(context.Background(), spec)
	require.NoError(t, err)
	t.Cleanup(func() { _ = vm.Stop(context.Background()) })

	select {
	case <-vm.Done():
		t.Fatal("vm.Done() must remain open while VM process is running")
	default:
	}
	require.NoError(t, vm.ExitErr())

	crashErr := errors.New("signal: killed")
	proc.finish(crashErr)

	select {
	case <-vm.Done():
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for vm.Done() to close on unexpected crash")
	}
	require.ErrorIs(t, vm.ExitErr(), crashErr)
}
