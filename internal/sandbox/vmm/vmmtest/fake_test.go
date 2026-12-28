package vmmtest_test

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/sandbox/vmm/vmmtest"
)

func TestFakeDriverLifecycle(t *testing.T) {
	drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnExec: func(_ context.Context, vm *vmmtest.FakeVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			return agentproto.ExecResponse{
				ExitCode: 0,
				Stdout:   []byte(vm.Config().SandboxID + ":" + req.Command),
			}, nil
		},
		OnDialIngress: func(_ context.Context, _ *vmmtest.FakeVM, _ uint32) (net.Conn, error) {
			c1, c2 := net.Pipe()
			go func() {
				defer c2.Close()
				_, _ = io.WriteString(c2, "ok")
			}()
			return c1, nil
		},
	})

	ctx := t.Context()
	vm, err := drv.Start(ctx, vmm.StartConfig{
		SandboxID: "mock-1",
		WorkDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Start() err = %v", err)
	}
	t.Cleanup(func() { _ = vm.Stop(context.Background()) })

	fvm, ok := drv.VM("mock-1")
	if !ok {
		t.Fatalf("VM(%q) ok = false, want true", "mock-1")
	}
	if fvm.Config().SandboxID != "mock-1" {
		t.Errorf("Config().SandboxID = %q, want %q", fvm.Config().SandboxID, "mock-1")
	}
	if fvm.Config().AgentPort != agentproto.DefaultPort || fvm.Config().VCPUCount != 1 {
		t.Errorf("Config() = %+v, want AgentPort=%d VCPUCount=1", fvm.Config(), agentproto.DefaultPort)
	}

	cli := agentproto.NewClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		return vm.DialGuest(ctx, agentproto.DefaultPort)
	})
	t.Cleanup(func() { _ = cli.Close() })

	h, err := cli.Health(ctx)
	if err != nil {
		t.Fatalf("Health() err = %v", err)
	}
	if !h.Ready {
		t.Errorf("Health().Ready = false, want true")
	}

	bootResp, err := cli.Bootstrap(ctx, agentproto.BootstrapRequest{
		CACertPEM:    []byte("cert"),
		ExposedPorts: []uint16{8080},
		Env:          []string{"K=V"},
	})
	if err != nil {
		t.Fatalf("Bootstrap() err = %v", err)
	}
	if bootResp.CACertPath != agentproto.DefaultCACertPath {
		t.Errorf("Bootstrap().CACertPath = %q, want %q", bootResp.CACertPath, agentproto.DefaultCACertPath)
	}
	if !slices.Equal(bootResp.ExposedPorts, []uint16{8080}) {
		t.Errorf("Bootstrap().ExposedPorts = %v, want [8080]", bootResp.ExposedPorts)
	}
	if got := fvm.BootstrapCount(); got != 1 {
		t.Errorf("BootstrapCount() = %d, want 1", got)
	}
	lastBoot, ok := fvm.LastBootstrap()
	if !ok {
		t.Errorf("LastBootstrap() ok = false, want true")
	} else {
		if string(lastBoot.CACertPEM) != "cert" {
			t.Errorf("LastBootstrap().CACertPEM = %q, want %q", lastBoot.CACertPEM, "cert")
		}
		if !slices.Equal(lastBoot.ExposedPorts, []uint16{8080}) {
			t.Errorf("LastBootstrap().ExposedPorts = %v, want [8080]", lastBoot.ExposedPorts)
		}
		if !slices.Equal(lastBoot.Env, []string{"K=V"}) {
			t.Errorf("LastBootstrap().Env = %v, want [K=V]", lastBoot.Env)
		}
	}

	ex, err := cli.Exec(ctx, agentproto.ExecRequest{Command: "ls"})
	if err != nil {
		t.Fatalf("Exec() err = %v", err)
	}
	if string(ex.Stdout) != "mock-1:ls" {
		t.Errorf("Exec().Stdout = %q, want %q", ex.Stdout, "mock-1:ls")
	}
	if got := fvm.ExecCount(); got != 1 {
		t.Errorf("ExecCount() = %d, want 1", got)
	}

	fr, err := cli.FreezeWithTimeout(ctx, "/", 0)
	if err != nil {
		t.Fatalf("FreezeWithTimeout() err = %v", err)
	}
	if !fr.Frozen || fvm.FreezeCount() != 1 {
		t.Errorf("FreezeWithTimeout() = %+v count=%d, want Frozen=true count=1", fr, fvm.FreezeCount())
	}

	th, err := cli.Thaw(ctx, "/")
	if err != nil {
		t.Fatalf("Thaw() err = %v", err)
	}
	if !th.Thawed || fvm.ThawCount() != 1 {
		t.Errorf("Thaw() = %+v count=%d, want Thawed=true count=1", th, fvm.ThawCount())
	}

	ingConn, err := vm.DialGuest(ctx, agentproto.IngressPort)
	if err != nil {
		t.Fatalf("DialGuest(IngressPort) err = %v", err)
	}
	gotIngress, err := io.ReadAll(ingConn)
	_ = ingConn.Close()
	if err != nil {
		t.Fatalf("ReadAll(ingress) err = %v", err)
	}
	if string(gotIngress) != "ok" {
		t.Errorf("ingress payload = %q, want %q", gotIngress, "ok")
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
	if postStopVM, ok := drv.VM("mock-1"); !ok || postStopVM.ExecCount() != 1 {
		t.Errorf("VM(%q) after Stop ok=%v ExecCount=%d, want ok=true ExecCount=1", "mock-1", ok, postStopVM.ExecCount())
	}
}

func TestFakeDriverStopRespectsContext(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})

	drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnExec: func(_ context.Context, _ *vmmtest.FakeVM, _ agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			close(entered)
			<-release
			return agentproto.ExecResponse{ExitCode: 0}, nil
		},
	})

	vm, err := drv.Start(t.Context(), vmm.StartConfig{SandboxID: "stuck-1"})
	if err != nil {
		t.Fatalf("Start() err = %v", err)
	}
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		_ = vm.Stop(context.Background())
	})

	cli := agentproto.NewClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		return vm.DialGuest(ctx, agentproto.DefaultPort)
	})
	t.Cleanup(func() { _ = cli.Close() })

	execDone := make(chan error, 1)
	go func() {
		_, err := cli.Exec(t.Context(), agentproto.ExecRequest{Command: "sleep"})
		execDone <- err
	}()

	<-entered

	stopCtx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := vm.Stop(stopCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Stop(short timeout) err = %v, want %v", err, context.DeadlineExceeded)
	}

	close(release)
	<-execDone

	if err := vm.Stop(t.Context()); err != nil {
		t.Errorf("Stop() after hook release err = %v, want nil", err)
	}
}

func TestFakeDriverValidation(t *testing.T) {
	drv := vmmtest.NewFakeDriver(vmmtest.Hooks{})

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
}
