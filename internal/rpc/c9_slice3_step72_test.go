package rpc

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
)

func TestC9Step72_ComputeRetry_GivenC9Procedures_ThenOnlyReadOnlyC9RPCsAreIdempotentAndMutatingNeverRetry(t *testing.T) {
	unavailErr := connect.NewError(connect.CodeUnavailable, errors.New("unavailable"))
	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	sysConnectErr := &os.SyscallError{Syscall: "connect", Err: errors.New("refused")}

	readOnlyProcs := []string{
		computev1connect.ComputeServiceListSecretsProcedure,
		computev1connect.ComputeServiceListCanaryIncidentsProcedure,
		computev1connect.ComputeServiceListApprovalsProcedure,
		computev1connect.ComputeServiceListPreviewsProcedure,
	}
	for _, proc := range readOnlyProcs {
		require.True(t, IsIdempotentProcedure(proc), "procedure %s must be idempotent", proc)
		require.False(t, isNeverRetryProcedure(proc), "procedure %s must not be never-retry", proc)
		require.True(t, shouldRetry(proc, unavailErr), "procedure %s must retry unavailable", proc)
		require.True(t, shouldRetry(proc, io.ErrUnexpectedEOF), "procedure %s must retry transport EOF", proc)
		require.True(t, shouldRetry(proc, dialErr), "procedure %s must retry dial error", proc)
	}

	mutatingProcs := []string{
		computev1connect.ComputeServicePutSecretProcedure,
		computev1connect.ComputeServiceDeleteSecretProcedure,
		computev1connect.ComputeServiceResolveApprovalProcedure,
		computev1connect.ComputeServiceCreatePreviewProcedure,
		computev1connect.ComputeServiceDeletePreviewProcedure,
	}
	for _, proc := range mutatingProcs {
		require.False(t, IsIdempotentProcedure(proc), "procedure %s must not be idempotent", proc)
		require.True(t, isNeverRetryProcedure(proc), "procedure %s must be never-retry", proc)
		require.False(t, shouldRetry(proc, unavailErr), "procedure %s must never retry unavailable", proc)
		require.False(t, shouldRetry(proc, io.ErrUnexpectedEOF), "procedure %s must never retry transport EOF", proc)
		require.False(t, shouldRetry(proc, dialErr), "procedure %s must never retry dial error", proc)
		require.False(t, shouldRetry(proc, sysConnectErr), "procedure %s must never retry syscall connect error", proc)
	}
}

func TestC9Step72_ComputeRetry_GivenMutatingC9RPCs_ThenInterceptorExecutesOnceWithoutRetry(t *testing.T) {
	mutatingProcs := []string{
		computev1connect.ComputeServicePutSecretProcedure,
		computev1connect.ComputeServiceDeleteSecretProcedure,
		computev1connect.ComputeServiceResolveApprovalProcedure,
		computev1connect.ComputeServiceCreatePreviewProcedure,
		computev1connect.ComputeServiceDeletePreviewProcedure,
	}

	for _, proc := range mutatingProcs {
		t.Run(proc, func(t *testing.T) {
			start := time.Date(2026, 12, 6, 17, 0, 0, 0, time.UTC)
			clk := newAutoAdvanceClock(start)
			interceptor := newRetryInterceptor(RetryConfig{
				MaxElapsedTime: DefaultMaxElapsedTime,
			}, nil, nil, clk)

			var calls int
			wrapped := interceptor(func(_ context.Context, _ connect.AnyRequest) (connect.AnyResponse, error) {
				calls++
				return nil, connect.NewError(connect.CodeUnavailable, errors.New("transient"))
			})

			req := connect.NewRequest(&computev1.DeleteSecretRequest{Name: "API_KEY"})
			_, err := wrapped(context.Background(), reqWithProcedure{
				AnyRequest: req,
				procedure:  proc,
			})
			require.Error(t, err)
			require.Equal(t, 1, calls)
			require.Empty(t, clk.Sleeps())
		})
	}
}
