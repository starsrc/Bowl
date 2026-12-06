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

func TestStep37_ComputeRetry_GivenProcedureClassification_ThenOnlyReadOnlyComputeRPCsAreIdempotent(t *testing.T) {
	require.True(t, IsIdempotentProcedure(computev1connect.ComputeServiceGetSandboxProcedure))
	require.True(t, IsIdempotentProcedure(computev1connect.ComputeServiceListSandboxesProcedure))
	require.True(t, IsIdempotentProcedure(computev1connect.ComputeServiceListSandboxProcessesProcedure))

	neverRetryProcs := []string{
		computev1connect.ComputeServiceCreateSandboxProcedure,
		computev1connect.ComputeServiceStopSandboxProcedure,
		computev1connect.ComputeServiceDeleteSandboxProcedure,
		computev1connect.ComputeServiceKillSandboxProcessProcedure,
		computev1connect.ComputeServiceWriteSandboxProcessStdinProcedure,
		computev1connect.ComputeServiceExecSandboxProcedure,
		computev1connect.ComputeServicePTYSandboxProcedure,
		computev1connect.ComputeServiceConnectSandboxProcessProcedure,
		computev1connect.ComputeServiceWatchSandboxFilesProcedure,
	}

	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	sysConnectErr := &os.SyscallError{Syscall: "connect", Err: errors.New("refused")}
	unavailErr := connect.NewError(connect.CodeUnavailable, errors.New("unavailable"))

	for _, proc := range neverRetryProcs {
		require.False(t, IsIdempotentProcedure(proc), "procedure %s must not be idempotent", proc)
		require.False(t, shouldRetry(proc, unavailErr), "procedure %s must never retry unavailable", proc)
		require.False(t, shouldRetry(proc, io.ErrUnexpectedEOF), "procedure %s must never retry transport EOF", proc)
		require.False(t, shouldRetry(proc, dialErr), "procedure %s must never retry dial error", proc)
		require.False(t, shouldRetry(proc, sysConnectErr), "procedure %s must never retry syscall connect error", proc)
	}

	require.True(t, shouldRetry(computev1connect.ComputeServiceGetSandboxProcedure, unavailErr))
	require.True(t, shouldRetry(computev1connect.ComputeServiceGetSandboxProcedure, io.ErrUnexpectedEOF))
	require.True(t, shouldRetry(computev1connect.ComputeServiceListSandboxesProcedure, unavailErr))
	require.True(t, shouldRetry(computev1connect.ComputeServiceListSandboxProcessesProcedure, io.ErrUnexpectedEOF))
}

func TestStep37_ComputeRetry_GivenCreateSandboxExceeds30sWithoutCallerDeadline_ThenDoesNotAbortOn30sRetryCap(t *testing.T) {
	start := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	clk := newAutoAdvanceClock(start)
	interceptor := newRetryInterceptor(RetryConfig{
		MaxElapsedTime: DefaultMaxElapsedTime,
	}, nil, nil, clk)

	var calls int
	wrapped := interceptor(func(ctx context.Context, _ connect.AnyRequest) (connect.AnyResponse, error) {
		calls++
		_, hasDeadline := ctx.Deadline()
		require.False(t, hasDeadline, "CreateSandbox without caller deadline must not have 30s retry budget deadline imposed")
		clk.Advance(45 * time.Second)
		if err := ctx.Err(); err != nil {
			return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
		}
		return connect.NewResponse(&computev1.CreateSandboxResponse{
			Sandbox: &computev1.Sandbox{SandboxId: "sb-slow-boot"},
		}), nil
	})

	req := connect.NewRequest(&computev1.CreateSandboxRequest{SandboxId: "sb-slow-boot"})
	resp, err := wrapped(context.Background(), reqWithProcedure{
		AnyRequest: req,
		procedure:  computev1connect.ComputeServiceCreateSandboxProcedure,
	})
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	require.Empty(t, clk.Sleeps())
	gotResp, ok := resp.Any().(*computev1.CreateSandboxResponse)
	require.True(t, ok)
	require.Equal(t, "sb-slow-boot", gotResp.GetSandbox().GetSandboxId())
}

type reqWithProcedure struct {
	connect.AnyRequest
	procedure string
}

func (r reqWithProcedure) Spec() connect.Spec {
	spec := r.AnyRequest.Spec()
	spec.Procedure = r.procedure
	return spec
}

func TestStep54_C7Retry_GivenC7Procedures_ThenOnlyListSnapshotsIsIdempotentAndMutatingRPCsNeverRetry(t *testing.T) {
	unavailErr := connect.NewError(connect.CodeUnavailable, errors.New("unavailable"))
	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	sysConnectErr := &os.SyscallError{Syscall: "connect", Err: errors.New("refused")}

	require.True(t, IsIdempotentProcedure(computev1connect.ComputeServiceListSnapshotsProcedure))
	require.True(t, shouldRetry(computev1connect.ComputeServiceListSnapshotsProcedure, unavailErr))
	require.True(t, shouldRetry(computev1connect.ComputeServiceListSnapshotsProcedure, io.ErrUnexpectedEOF))
	require.True(t, shouldRetry(computev1connect.ComputeServiceListSnapshotsProcedure, dialErr))

	c7MutatingProcs := []string{
		computev1connect.ComputeServiceCheckpointSandboxProcedure,
		computev1connect.ComputeServiceDeleteSnapshotProcedure,
		computev1connect.ComputeServiceForkSandboxProcedure,
		computev1connect.ComputeServiceRewindSandboxProcedure,
		computev1connect.ComputeServiceMergeSandboxProcedure,
		computev1connect.ComputeServiceHibernateSandboxProcedure,
		computev1connect.ComputeServiceWakeSandboxProcedure,
	}

	for _, proc := range c7MutatingProcs {
		require.False(t, IsIdempotentProcedure(proc), "procedure %s must not be idempotent", proc)
		require.False(t, shouldRetry(proc, unavailErr), "procedure %s must never retry unavailable", proc)
		require.False(t, shouldRetry(proc, io.ErrUnexpectedEOF), "procedure %s must never retry transport EOF", proc)
		require.False(t, shouldRetry(proc, dialErr), "procedure %s must never retry dial error", proc)
		require.False(t, shouldRetry(proc, sysConnectErr), "procedure %s must never retry syscall connect error", proc)
	}
}

func TestStep54_C7Retry_GivenLongRunningC7RPCsExceed30sWithoutCallerDeadline_ThenBypassRetryBudgetCap(t *testing.T) {
	c7LongProcs := []string{
		computev1connect.ComputeServiceCheckpointSandboxProcedure,
		computev1connect.ComputeServiceDeleteSnapshotProcedure,
		computev1connect.ComputeServiceForkSandboxProcedure,
		computev1connect.ComputeServiceRewindSandboxProcedure,
		computev1connect.ComputeServiceMergeSandboxProcedure,
		computev1connect.ComputeServiceHibernateSandboxProcedure,
		computev1connect.ComputeServiceWakeSandboxProcedure,
	}

	for _, proc := range c7LongProcs {
		t.Run(proc, func(t *testing.T) {
			start := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
			clk := newAutoAdvanceClock(start)
			interceptor := newRetryInterceptor(RetryConfig{
				MaxElapsedTime: DefaultMaxElapsedTime,
			}, nil, nil, clk)

			var calls int
			wrapped := interceptor(func(ctx context.Context, _ connect.AnyRequest) (connect.AnyResponse, error) {
				calls++
				_, hasDeadline := ctx.Deadline()
				require.False(t, hasDeadline, "%s without caller deadline must not have 30s retry budget deadline imposed", proc)
				clk.Advance(45 * time.Second)
				if err := ctx.Err(); err != nil {
					return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
				}
				return connect.NewResponse(&computev1.WakeSandboxResponse{
					Sandbox: &computev1.Sandbox{SandboxId: "sb-slow-c7"},
				}), nil
			})

			req := connect.NewRequest(&computev1.WakeSandboxRequest{SandboxId: "sb-slow-c7"})
			_, err := wrapped(context.Background(), reqWithProcedure{
				AnyRequest: req,
				procedure:  proc,
			})
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			require.Empty(t, clk.Sleeps())
		})
	}
}
