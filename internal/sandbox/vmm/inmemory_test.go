package vmm_test

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
)

func TestInMemoryDriverLifecycle(t *testing.T) {
	drv := vmm.NewInMemoryDriver()
	ctx := t.Context()

	vm, err := drv.Start(ctx, vmm.StartConfig{
		SandboxID: "inmem-1",
		WorkDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Start() err = %v", err)
	}
	t.Cleanup(func() { _ = vm.Stop(context.Background()) })

	cli := agentproto.NewClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		return vm.DialGuest(ctx, agentproto.DefaultPort)
	})
	t.Cleanup(func() { _ = cli.Close() })

	health, err := cli.Health(ctx)
	if err != nil {
		t.Fatalf("Health() err = %v", err)
	}
	if !health.Ready || health.Version != "mock-agent/1" {
		t.Errorf("Health() = %+v, want Ready=true Version=%q", health, "mock-agent/1")
	}

	ports := []uint16{8080, 9090}
	boot, err := cli.Bootstrap(ctx, agentproto.BootstrapRequest{
		CACertPEM:    []byte("pem-bytes"),
		ExposedPorts: ports,
	})
	if err != nil {
		t.Fatalf("Bootstrap() err = %v", err)
	}
	if boot.CACertPath != agentproto.DefaultCACertPath {
		t.Errorf("Bootstrap().CACertPath = %q, want %q", boot.CACertPath, agentproto.DefaultCACertPath)
	}
	if !slices.Equal(boot.ExposedPorts, ports) {
		t.Errorf("Bootstrap().ExposedPorts = %v, want %v", boot.ExposedPorts, ports)
	}

	bootNoCA, err := cli.Bootstrap(ctx, agentproto.BootstrapRequest{})
	if err != nil {
		t.Fatalf("Bootstrap(empty) err = %v", err)
	}
	if bootNoCA.CACertPath != "" {
		t.Errorf("Bootstrap(empty).CACertPath = %q, want empty", bootNoCA.CACertPath)
	}

	ex, err := cli.Exec(ctx, agentproto.ExecRequest{Command: "true"})
	if err != nil {
		t.Fatalf("Exec() err = %v", err)
	}
	if ex.ExitCode != 0 {
		t.Errorf("Exec().ExitCode = %d, want 0", ex.ExitCode)
	}

	fr, err := cli.FreezeWithTimeout(ctx, "", 0)
	if err != nil {
		t.Fatalf("FreezeWithTimeout() err = %v", err)
	}
	if !fr.Frozen || fr.MountPath != "/" {
		t.Errorf("FreezeWithTimeout(\"\", 0) = %+v, want Frozen=true MountPath=%q", fr, "/")
	}

	th, err := cli.Thaw(ctx, "/data")
	if err != nil {
		t.Fatalf("Thaw() err = %v", err)
	}
	if !th.Thawed || th.MountPath != "/data" {
		t.Errorf("Thaw(\"/data\") = %+v, want Thawed=true MountPath=%q", th, "/data")
	}

	if _, err := vm.DialGuest(ctx, agentproto.IngressPort); !errors.Is(err, agentproto.ErrUnsupported) {
		t.Errorf("DialGuest(IngressPort) err = %v, want %v", err, agentproto.ErrUnsupported)
	}

	if err := vm.Stop(ctx); err != nil {
		t.Fatalf("Stop() err = %v", err)
	}
	if err := vm.Stop(ctx); err != nil {
		t.Errorf("second Stop() err = %v, want nil", err)
	}
	if _, err := vm.DialGuest(ctx, agentproto.DefaultPort); !errors.Is(err, vmm.ErrVMStopped) {
		t.Errorf("DialGuest() after Stop err = %v, want %v", err, vmm.ErrVMStopped)
	}
}

func TestInMemoryDriverValidation(t *testing.T) {
	drv := vmm.NewInMemoryDriver()

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := drv.Start(nil, vmm.StartConfig{SandboxID: "sb"}); !errors.Is(err, vmm.ErrNilContext) {
		t.Errorf("Start(nil) err = %v, want %v", err, vmm.ErrNilContext)
	}
	if _, err := drv.Start(canceledCtx, vmm.StartConfig{SandboxID: "sb"}); !errors.Is(err, context.Canceled) {
		t.Errorf("Start(canceled) err = %v, want %v", err, context.Canceled)
	}
	if _, err := drv.Start(t.Context(), vmm.StartConfig{}); !errors.Is(err, vmm.ErrInvalidConfig) {
		t.Errorf("Start(empty) err = %v, want %v", err, vmm.ErrInvalidConfig)
	}

	vm, err := drv.Start(t.Context(), vmm.StartConfig{SandboxID: "sb-dial"})
	if err != nil {
		t.Fatalf("Start() err = %v", err)
	}
	t.Cleanup(func() { _ = vm.Stop(context.Background()) })

	if _, err := vm.DialGuest(nil, agentproto.DefaultPort); !errors.Is(err, vmm.ErrNilContext) {
		t.Errorf("DialGuest(nil) err = %v, want %v", err, vmm.ErrNilContext)
	}
	if _, err := vm.DialGuest(canceledCtx, agentproto.DefaultPort); !errors.Is(err, context.Canceled) {
		t.Errorf("DialGuest(canceled) err = %v, want %v", err, context.Canceled)
	}
}
