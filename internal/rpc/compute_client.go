package rpc

import (
	"connectrpc.com/connect"

	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
)

type ownedComputeTransportClient struct {
	computev1connect.ComputeServiceClient
	closer idleConnCloser
}

func (c *ownedComputeTransportClient) CloseIdleConnections() {
	if c != nil && c.closer != nil {
		c.closer.CloseIdleConnections()
	}
}

func CloseComputeIdleConnections(client computev1connect.ComputeServiceClient) {
	if client == nil {
		return
	}
	if closer, ok := client.(idleConnCloser); ok {
		closer.CloseIdleConnections()
	}
}

func NewComputeClientFromConfig(cfg ClientConfig, opts ...connect.ClientOption) (computev1connect.ComputeServiceClient, error) {
	return newComputeClientWithClock(cfg, realClock{}, opts...)
}

func newComputeClientWithClock(cfg ClientConfig, clk rpcClock, opts ...connect.ClientOption) (computev1connect.ComputeServiceClient, error) {
	cfg.IsolateControl = false
	httpClient, endpoint, clientOpts, ownedCloser, err := prepareClientDeps(cfg, clk, opts...)
	if err != nil {
		return nil, err
	}

	client := computev1connect.NewComputeServiceClient(httpClient, endpoint, clientOpts...)
	if ownedCloser != nil {
		return &ownedComputeTransportClient{
			ComputeServiceClient: client,
			closer:               ownedCloser,
		}, nil
	}
	return client, nil
}
