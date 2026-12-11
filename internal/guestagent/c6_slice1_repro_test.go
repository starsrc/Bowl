package guestagent

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/guestfs"
	"github.com/starsrc/bowl/internal/guestproto"
)

func TestC6Step40_GuestAgent_ServeListeners_AcceptsControlOnlyConnectionAfterResetWithoutDataLaneBlocking(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "ga-c6-rst-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	ctrlPath := filepath.Join(sockDir, "ctrl.sock")
	dataPath := filepath.Join(sockDir, "data.sock")

	ctrlLn, err := ListenAddr("unix://" + ctrlPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ctrlLn.Close() })
	dataLn, err := ListenAddr("unix://" + dataPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = dataLn.Close() })

	agent, err := NewAgent(AgentConfig{
		Bootstrap: BootstrapConfig{SkipPseudoFS: true},
		SysOps:    newFakeSysOps(),
	})
	require.NoError(t, err)
	require.NoError(t, agent.Bootstrap())

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = agent.ServeListeners(ctx, ctrlLn, dataLn)
	}()
	t.Cleanup(func() {
		_ = agent.Shutdown(context.Background())
		cancel()
		<-serveDone
	})

	ctrlConn1, err := net.Dial("unix", ctrlPath)
	require.NoError(t, err)
	dataConn1, err := net.Dial("unix", dataPath)
	require.NoError(t, err)
	cli1 := guestproto.NewClient(ctrlConn1, dataConn1, guestproto.ClientOptions{})

	rpcCtx, rpcCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer rpcCancel()

	bg, err := cli1.ExecStart(rpcCtx, guestproto.ExecStartRequest{
		Command:    []string{"/bin/sh", "-c", "exec sleep 30"},
		Background: true,
	})
	require.NoError(t, err)

	waitDone := make(chan struct{})
	go func() {
		defer close(waitDone)
		_, _ = cli1.ProcWait(context.Background(), guestproto.ProcWaitRequest{ProcID: bg.ProcID})
	}()
	time.Sleep(50 * time.Millisecond)

	_ = cli1.Close()

	select {
	case <-waitDone:
	case <-time.After(time.Second):
		t.Fatal("blocked ProcWait did not unwind after transport reset")
	}

	ctrlConn2, err := net.Dial("unix", ctrlPath)
	require.NoError(t, err)
	cli2 := guestproto.NewClient(ctrlConn2, nil, guestproto.ClientOptions{})
	defer func() { _ = cli2.Close() }()

	pingCtx, pingCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer pingCancel()
	pong, err := cli2.Ping(pingCtx)
	require.NoError(t, err, "control-only reconnect after reset must not block waiting on dataLn")
	require.True(t, pong.Ready)
}

func TestC6Step40_41_WorkspaceManager_ZerosGrantV2TokenAndConfiguresBoundedReconnectTimeout(t *testing.T) {
	var (
		mu     sync.Mutex
		gotCfg guestfs.Config
	)
	wm := NewWorkspaceManager(func(ctx context.Context, cfg guestfs.Config, _ io.Writer) error {
		mu.Lock()
		gotCfg = cfg
		mu.Unlock()
		if cfg.OnReady != nil {
			cfg.OnReady()
		}
		<-ctx.Done()
		return nil
	}, io.Discard)

	resp, err := wm.Mount(context.Background(), guestproto.MountWorkspaceRequest{
		Endpoint:   "vsock://2:9000",
		Token:      "grant-v2-single-use-secret",
		Branch:     "main",
		MountPoint: "/workspace",
	})
	require.NoError(t, err)
	require.True(t, resp.Mounted)

	mu.Lock()
	reconnectTimeout := gotCfg.ReconnectTimeout
	mu.Unlock()
	require.Positive(t, reconnectTimeout, "WorkspaceManager must configure bounded ReconnectTimeout")

	wm.mu.Lock()
	storedToken := wm.grant.token
	wm.mu.Unlock()
	require.Empty(t, storedToken, "WorkspaceManager must zero stored Grant v2 token immediately after mount succeeds")

	require.NoError(t, wm.Unmount(context.Background()))
}

func TestC6Step40_GuestAgent_ServeListeners_ControlListenerErrorUnwindsDataAcceptWithoutDeadlock(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "ga-c6-cln-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	ctrlLn, err := ListenAddr("unix://" + filepath.Join(sockDir, "ctrl.sock"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = ctrlLn.Close() })
	dataLn, err := ListenAddr("unix://" + filepath.Join(sockDir, "data.sock"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = dataLn.Close() })

	agent, err := NewAgent(AgentConfig{
		Bootstrap: BootstrapConfig{SkipPseudoFS: true},
		SysOps:    newFakeSysOps(),
	})
	require.NoError(t, err)
	require.NoError(t, agent.Bootstrap())
	t.Cleanup(func() { _ = agent.Shutdown(context.Background()) })

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- agent.ServeListeners(context.Background(), ctrlLn, dataLn)
	}()

	time.Sleep(30 * time.Millisecond)
	require.NoError(t, ctrlLn.Close())

	select {
	case sErr := <-serveDone:
		require.Error(t, sErr)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("ServeListeners deadlocked waiting on dataLn.Accept after controlLn closed")
	}
}
