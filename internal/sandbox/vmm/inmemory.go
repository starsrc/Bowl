package vmm

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

const inMemoryAgentVersion = "mock-agent/1"

var (
	_ Driver             = (*InMemoryDriver)(nil)
	_ VM                 = (*inMemoryVM)(nil)
	_ agentproto.Handler = inMemoryAgentHandler{}
)

type InMemoryDriver struct{}

func NewInMemoryDriver() *InMemoryDriver {
	return &InMemoryDriver{}
}

func (d *InMemoryDriver) Start(ctx context.Context, cfg StartConfig) (VM, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg = cfg.Normalize("", "")
	if cfg.SandboxID == "" {
		return nil, fmt.Errorf("%w: empty sandbox id", ErrInvalidConfig)
	}

	return &inMemoryVM{
		server: agentproto.NewServer(inMemoryAgentHandler{}),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}, nil
}

type inMemoryAgentHandler struct{}

func (inMemoryAgentHandler) Health(_ context.Context, _ agentproto.HealthRequest) (agentproto.HealthResponse, error) {
	return agentproto.HealthResponse{
		Ready:   true,
		Version: inMemoryAgentVersion,
	}, nil
}

func (inMemoryAgentHandler) Bootstrap(_ context.Context, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error) {
	var caPath string
	if len(req.CACertPEM) > 0 {
		caPath = agentproto.DefaultCACertPath
	}
	return agentproto.BootstrapResponse{
		CACertPath:   caPath,
		ExposedPorts: slices.Clone(req.ExposedPorts),
	}, nil
}

func (inMemoryAgentHandler) Exec(_ context.Context, _ agentproto.ExecRequest) (agentproto.ExecResponse, error) {
	return agentproto.ExecResponse{ExitCode: 0}, nil
}

func (inMemoryAgentHandler) Freeze(_ context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
	mountPath := req.MountPath
	if mountPath == "" {
		mountPath = "/"
	}
	return agentproto.FreezeResponse{Frozen: true, MountPath: mountPath}, nil
}

func (inMemoryAgentHandler) Thaw(_ context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
	mountPath := req.MountPath
	if mountPath == "" {
		mountPath = "/"
	}
	return agentproto.ThawResponse{Thawed: true, MountPath: mountPath}, nil
}

type inMemoryVM struct {
	server *agentproto.Server
	stopCh chan struct{}
	doneCh chan struct{}

	mu      sync.RWMutex
	stopped bool
	wg      sync.WaitGroup
}

func (vm *inMemoryVM) DialGuest(ctx context.Context, port uint32) (net.Conn, error) {
	if ctx == nil {
		return nil, ErrNilContext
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
		return nil, ErrVMStopped
	}
	if port == agentproto.IngressPort {
		return nil, agentproto.ErrUnsupported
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

func (vm *inMemoryVM) Stop(ctx context.Context) error {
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
