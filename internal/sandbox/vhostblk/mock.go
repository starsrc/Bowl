package vhostblk

import "context"

type MockDriver struct{}

func NewMockDriver() *MockDriver {
	return &MockDriver{}
}

func (d *MockDriver) Serve(ctx context.Context, socketPath string, backend BlockBackend) (Server, error) {
	if err := validateServeArgs(ctx, socketPath, backend); err != nil {
		return nil, err
	}
	return &mockServer{
		socketPath: socketPath,
	}, nil
}

type mockServer struct {
	socketPath string
}

var _ Server = (*mockServer)(nil)

func (m *mockServer) SocketPath() string {
	return m.socketPath
}

func (m *mockServer) Close() error {
	return nil
}
