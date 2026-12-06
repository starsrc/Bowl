package guestproto

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestC6Step40_ControlServer_GivenBlockedProcWait_WhenTransportResets_ThenCancelsConnCtxBeforeWaitAndUnwinds(t *testing.T) {
	cliConn, srvConn := net.Pipe()
	t.Cleanup(func() {
		_ = cliConn.Close()
		_ = srvConn.Close()
	})

	handlerStarted := make(chan struct{})
	handlerCanceled := make(chan struct{})
	srv := NewControlServer(func(ctx context.Context, method string, _ json.RawMessage) (any, error) {
		if method != MethodProcWait {
			return nil, ErrMethodNotFound
		}
		close(handlerStarted)
		<-ctx.Done()
		close(handlerCanceled)
		return nil, ctx.Err()
	}, ControlServerOptions{})

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.ServeConn(context.Background(), srvConn)
	}()

	cli := NewControlClient(cliConn, ControlClientOptions{})
	t.Cleanup(func() { _ = cli.Close() })

	callDone := make(chan error, 1)
	go func() {
		var resp ProcWaitResponse
		callDone <- cli.Call(context.Background(), MethodProcWait, ProcWaitRequest{ProcID: "proc-1"}, &resp)
	}()

	select {
	case <-handlerStarted:
	case <-time.After(time.Second):
		t.Fatal("proc_wait handler did not start")
	}

	require.NoError(t, cliConn.Close())

	select {
	case <-handlerCanceled:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("ControlServer.ServeConn deadlocked: connCtx was not canceled before wg.Wait on transport reset")
	}

	select {
	case err := <-serveDone:
		require.Error(t, err)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("ControlServer.ServeConn did not return after transport reset")
	}

	select {
	case err := <-callDone:
		require.Error(t, err)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("ControlClient.Call did not return after transport reset")
	}
}

func TestC6Step40_Client_GivenQuiesceThawPostRestoreRPCs_WhenCalledOverControlOnlyConn_ThenRoundTripsWireContracts(t *testing.T) {
	cliConn, srvConn := net.Pipe()
	t.Cleanup(func() {
		_ = cliConn.Close()
		_ = srvConn.Close()
	})

	var (
		gotQuiesce     QuiesceRequest
		gotThaw        ThawRequest
		gotPostRestore PostRestoreRequest
	)
	srv := NewControlServer(func(_ context.Context, method string, params json.RawMessage) (any, error) {
		switch method {
		case MethodQuiesce:
			require.NoError(t, json.Unmarshal(params, &gotQuiesce))
			return QuiesceResponse{
				Quiesced:          true,
				CgroupFrozen:      true,
				WorkspaceQuiesced: true,
				FSFrozen:          true,
				PinnedOpenInos:    []uint64{10, 20},
			}, nil
		case MethodThaw:
			require.NoError(t, json.Unmarshal(params, &gotThaw))
			return ThawResponse{
				Thawed:           true,
				FSThawed:         true,
				WorkspaceResumed: true,
				CgroupThawed:     true,
			}, nil
		case MethodPostRestore:
			require.NoError(t, json.Unmarshal(params, &gotPostRestore))
			return PostRestoreResponse{
				Restored:         true,
				WorkspaceRebound: true,
				Branch:           "fork-1",
				WriterEpoch:      7,
				EntropyReseeded:  true,
				ClockSynced:      true,
				CachesDropped:    true,
				CacheInvalidated: true,
				FSThawed:         true,
				CgroupThawed:     true,
			}, nil
		default:
			return nil, ErrMethodNotFound
		}
	}, ControlServerOptions{})

	ctx := t.Context()
	go func() {
		_ = srv.ServeConn(ctx, srvConn)
	}()

	cli := NewClient(cliConn, nil, ClientOptions{})
	defer func() { _ = cli.Close() }()

	qResp, err := cli.Quiesce(ctx, QuiesceRequest{
		TimeoutMillis:        1500,
		FreezeWatchdogMillis: 5000,
	})
	require.NoError(t, err)
	require.Equal(t, int64(1500), gotQuiesce.TimeoutMillis)
	require.Equal(t, int64(5000), gotQuiesce.FreezeWatchdogMillis)
	require.True(t, qResp.Quiesced)
	require.True(t, qResp.CgroupFrozen)
	require.True(t, qResp.WorkspaceQuiesced)
	require.True(t, qResp.FSFrozen)
	require.Equal(t, []uint64{10, 20}, qResp.PinnedOpenInos)

	tResp, err := cli.Thaw(ctx, ThawRequest{TimeoutMillis: 1200})
	require.NoError(t, err)
	require.Equal(t, int64(1200), gotThaw.TimeoutMillis)
	require.True(t, tResp.Thawed)
	require.True(t, tResp.FSThawed)
	require.True(t, tResp.WorkspaceResumed)
	require.True(t, tResp.CgroupThawed)

	prResp, err := cli.PostRestore(ctx, PostRestoreRequest{
		Workspace: &WorkspaceRebindParams{
			Endpoint:           "vsock://2:9001",
			Token:              "grant-v2-fresh",
			DiskID:             "11111111-1111-4111-8111-111111111111",
			Branch:             "fork-1",
			SandboxInstanceUID: "22222222-2222-4222-8222-222222222222",
			WriterEpoch:        7,
		},
		EntropySeed:       []byte("0123456789abcdef0123456789abcdef"),
		VMGenID:           "vmgen-001",
		WallClockUnixNano: 1730000000000000000,
		DropCaches:        true,
		TimeoutMillis:     3000,
	})
	require.NoError(t, err)
	require.NotNil(t, gotPostRestore.Workspace)
	require.Equal(t, "grant-v2-fresh", gotPostRestore.Workspace.Token)
	require.Equal(t, "fork-1", gotPostRestore.Workspace.Branch)
	require.Equal(t, []byte("0123456789abcdef0123456789abcdef"), gotPostRestore.EntropySeed)
	require.Equal(t, "vmgen-001", gotPostRestore.VMGenID)
	require.Equal(t, int64(1730000000000000000), gotPostRestore.WallClockUnixNano)
	require.True(t, gotPostRestore.DropCaches)
	require.True(t, prResp.Restored)
	require.True(t, prResp.WorkspaceRebound)
	require.Equal(t, "fork-1", prResp.Branch)
	require.Equal(t, uint64(7), prResp.WriterEpoch)
	require.True(t, prResp.EntropyReseeded)
	require.True(t, prResp.ClockSynced)
	require.True(t, prResp.CachesDropped)
	require.True(t, prResp.CacheInvalidated)
	require.True(t, prResp.FSThawed)
	require.True(t, prResp.CgroupThawed)
}
