package vmmtest

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
)

const fakeAgentVersion = "mock-agent/1"

var (
	_ vmm.Driver         = (*FakeDriver)(nil)
	_ vmm.VM             = (*FakeVM)(nil)
	_ agentproto.Handler = (*fakeAgentHandler)(nil)
)

type Hooks struct {
	OnBootstrap   func(ctx context.Context, vm *FakeVM, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error)
	OnExec        func(ctx context.Context, vm *FakeVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error)
	OnFreeze      func(ctx context.Context, vm *FakeVM, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error)
	OnThaw        func(ctx context.Context, vm *FakeVM, req agentproto.ThawRequest) (agentproto.ThawResponse, error)
	OnDialIngress func(ctx context.Context, vm *FakeVM, port uint32) (net.Conn, error)
}

type FakeDriver struct {
	hooks Hooks

	mu  sync.RWMutex
	vms map[string]*FakeVM
}

func NewFakeDriver(hooks Hooks) *FakeDriver {
	return &FakeDriver{
		hooks: hooks,
		vms:   make(map[string]*FakeVM),
	}
}

func (d *FakeDriver) Start(ctx context.Context, cfg vmm.StartConfig) (vmm.VM, error) {
	if ctx == nil {
		return nil, vmm.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg = cfg.Normalize("", "")
	if cfg.SandboxID == "" {
		return nil, fmt.Errorf("%w: empty sandbox id", vmm.ErrInvalidConfig)
	}

	vm := &FakeVM{
		cfg:    cfg,
		hooks:  d.hooks,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	vm.server = agentproto.NewServer(&fakeAgentHandler{vm: vm})

	d.mu.Lock()
	d.vms[cfg.SandboxID] = vm
	d.mu.Unlock()

	return vm, nil
}

func (d *FakeDriver) VM(sandboxID string) (*FakeVM, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	vm, ok := d.vms[sandboxID]
	return vm, ok
}

type fakeAgentHandler struct {
	vm *FakeVM
}

func (h *fakeAgentHandler) Health(_ context.Context, _ agentproto.HealthRequest) (agentproto.HealthResponse, error) {
	return agentproto.HealthResponse{
		Ready:   true,
		Version: fakeAgentVersion,
	}, nil
}

func (h *fakeAgentHandler) Bootstrap(ctx context.Context, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error) {
	h.vm.bootstrapCount.Add(1)
	reqCopy := cloneBootstrapRequest(req)

	h.vm.mu.Lock()
	h.vm.lastBootstrap = &reqCopy
	h.vm.mu.Unlock()

	if h.vm.hooks.OnBootstrap != nil {
		return h.vm.hooks.OnBootstrap(ctx, h.vm, req)
	}
	var caPath string
	if len(req.CACertPEM) > 0 {
		caPath = agentproto.DefaultCACertPath
	}
	return agentproto.BootstrapResponse{
		CACertPath:   caPath,
		ExposedPorts: slices.Clone(req.ExposedPorts),
	}, nil
}

func (h *fakeAgentHandler) Exec(ctx context.Context, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
	h.vm.execCount.Add(1)
	if h.vm.hooks.OnExec != nil {
		return h.vm.hooks.OnExec(ctx, h.vm, req)
	}
	return agentproto.ExecResponse{ExitCode: 0}, nil
}

func (h *fakeAgentHandler) Freeze(ctx context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
	h.vm.freezeCount.Add(1)
	if h.vm.hooks.OnFreeze != nil {
		return h.vm.hooks.OnFreeze(ctx, h.vm, req)
	}
	return agentproto.FreezeResponse{
		Frozen:    true,
		MountPath: defaultMountPath(req.MountPath),
	}, nil
}

func (h *fakeAgentHandler) Thaw(ctx context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
	h.vm.thawCount.Add(1)
	if h.vm.hooks.OnThaw != nil {
		return h.vm.hooks.OnThaw(ctx, h.vm, req)
	}
	return agentproto.ThawResponse{
		Thawed:    true,
		MountPath: defaultMountPath(req.MountPath),
	}, nil
}

type FakeVM struct {
	cfg    vmm.StartConfig
	hooks  Hooks
	server *agentproto.Server
	stopCh chan struct{}
	doneCh chan struct{}

	mu            sync.RWMutex
	lastBootstrap *agentproto.BootstrapRequest
	stopped       bool
	wg            sync.WaitGroup

	bootstrapCount atomic.Int64
	execCount      atomic.Int64
	freezeCount    atomic.Int64
	thawCount      atomic.Int64
}

func (vm *FakeVM) Config() vmm.StartConfig {
	return vm.cfg
}

func (vm *FakeVM) DialGuest(ctx context.Context, port uint32) (net.Conn, error) {
	if ctx == nil {
		return nil, vmm.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	vm.mu.RLock()
	stopped := vm.stopped
	if !stopped && port != agentproto.IngressPort {
		vm.wg.Add(1)
	}
	vm.mu.RUnlock()

	if stopped {
		return nil, vmm.ErrVMStopped
	}
	if port == agentproto.IngressPort {
		if vm.hooks.OnDialIngress == nil {
			return nil, agentproto.ErrUnsupported
		}
		return vm.hooks.OnDialIngress(ctx, vm, port)
	}

	clientConn, serverConn := net.Pipe()
	go func() {
		defer vm.wg.Done()
		connCtx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			select {
			case <-vm.stopCh:
				cancel()
			case <-connCtx.Done():
			}
		}()
		_ = vm.server.ServeConn(connCtx, serverConn)
		cancel()
		<-done
	}()
	return clientConn, nil
}

func (vm *FakeVM) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	vm.mu.Lock()
	alreadyStopped := vm.stopped
	if !alreadyStopped {
		vm.stopped = true
		close(vm.stopCh)
	}
	vm.mu.Unlock()

	if !alreadyStopped {
		go func() {
			_ = vm.server.Close()
			vm.wg.Wait()
			close(vm.doneCh)
		}()
	}

	select {
	case <-vm.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (vm *FakeVM) BootstrapCount() int64 {
	return vm.bootstrapCount.Load()
}

func (vm *FakeVM) LastBootstrap() (agentproto.BootstrapRequest, bool) {
	vm.mu.RLock()
	defer vm.mu.RUnlock()
	if vm.lastBootstrap == nil {
		return agentproto.BootstrapRequest{}, false
	}
	return cloneBootstrapRequest(*vm.lastBootstrap), true
}

func (vm *FakeVM) ExecCount() int64 {
	return vm.execCount.Load()
}

func (vm *FakeVM) FreezeCount() int64 {
	return vm.freezeCount.Load()
}

func (vm *FakeVM) ThawCount() int64 {
	return vm.thawCount.Load()
}

func cloneBootstrapRequest(req agentproto.BootstrapRequest) agentproto.BootstrapRequest {
	return agentproto.BootstrapRequest{
		CACertPEM:    bytes.Clone(req.CACertPEM),
		ExposedPorts: slices.Clone(req.ExposedPorts),
		Env:          slices.Clone(req.Env),
	}
}

func defaultMountPath(mountPath string) string {
	if mountPath == "" {
		return "/"
	}
	return mountPath
}
