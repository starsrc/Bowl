package guestagent

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/guestfs"
	"github.com/starsrc/bowl/internal/guestproto"
)

func TestC4Step28_GuestAgent_Defect1_ConcurrentStreamOutputWithDetachReattachAndReconnectIsRaceFree(t *testing.T) {
	ops := newFakeSysOps()
	ptyBackend := &fakePTYBackend{t: t}
	_, client, cleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap:  BootstrapConfig{SkipPseudoFS: true},
		SysOps:     ops,
		PTYBackend: ptyBackend,
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	spawned, err := client.PTYSpawn(ctx, guestproto.PTYSpawnRequest{
		Command:         []string{"/bin/sh", "-c", "i=0; while [ $i -lt 200 ]; do printf 'line-%d\\n' $i; i=$((i+1)); done; sleep 10"},
		Cols:            80,
		Rows:            24,
		ScrollbackBytes: 4096,
	})
	require.NoError(t, err)

	for range 15 {
		att, aErr := client.PTYAttach(ctx, guestproto.PTYAttachRequest{
			PTYID:            spawned.PTYID,
			ReplayScrollback: true,
		})
		require.NoError(t, aErr)
		_ = client.PTYDetach(ctx, guestproto.PTYDetachRequest{
			PTYID:     spawned.PTYID,
			SessionID: att.SessionID,
		})
		_ = att.Output.Close()
		_ = att.Input.Close()
	}

	require.NoError(t, client.ProcKill(ctx, guestproto.ProcKillRequest{
		ProcID: spawned.PTYID,
		Signal: int(syscall.SIGKILL),
	}))
	_, err = client.ProcWait(ctx, guestproto.ProcWaitRequest{ProcID: spawned.PTYID})
	require.NoError(t, err)

	bg, err := client.ExecStart(ctx, guestproto.ExecStartRequest{
		Command:    []string{"/bin/sh", "-c", "i=0; while [ $i -lt 200 ]; do printf 'bg-%d\\n' $i; i=$((i+1)); done; sleep 10"},
		Background: true,
	})
	require.NoError(t, err)

	for range 15 {
		_, outS, errS, cErr := client.ProcConnect(ctx, guestproto.ProcConnectRequest{ProcID: bg.ProcID})
		require.NoError(t, cErr)
		_ = outS.Close()
		_ = errS.Close()
	}

	require.NoError(t, client.ProcKill(ctx, guestproto.ProcKillRequest{
		ProcID: bg.ProcID,
		Signal: int(syscall.SIGKILL),
	}))
	_, err = client.ProcWait(ctx, guestproto.ProcWaitRequest{ProcID: bg.ProcID})
	require.NoError(t, err)
}

func TestC4Step28_GuestAgent_Defect2_ServeListenersExitsCleanlyOnIdleShutdownRPC(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "ga-sl-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	ctrlAddr := "unix://" + filepath.Join(sockDir, "ctrl.sock")
	dataAddr := "unix://" + filepath.Join(sockDir, "data.sock")

	ctrlLn, err := ListenAddr(ctrlAddr)
	require.NoError(t, err)
	defer func() { _ = ctrlLn.Close() }()
	dataLn, err := ListenAddr(dataAddr)
	require.NoError(t, err)
	defer func() { _ = dataLn.Close() }()

	agent, err := NewAgent(AgentConfig{
		Bootstrap: BootstrapConfig{SkipPseudoFS: true},
		SysOps:    newFakeSysOps(),
	})
	require.NoError(t, err)
	require.NoError(t, agent.Bootstrap())

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- agent.ServeListeners(context.Background(), ctrlLn, dataLn)
	}()

	ctrlConn, err := net.Dial("unix", filepath.Join(sockDir, "ctrl.sock"))
	require.NoError(t, err)
	dataConn, err := net.Dial("unix", filepath.Join(sockDir, "data.sock"))
	require.NoError(t, err)

	client := guestproto.NewClient(ctrlConn, dataConn, guestproto.ClientOptions{})
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	pong, err := client.Ping(ctx)
	require.NoError(t, err)
	require.True(t, pong.Ready)

	shutResp, err := client.Shutdown(ctx, guestproto.ShutdownRequest{TimeoutMillis: 1000})
	require.NoError(t, err)
	require.True(t, shutResp.Accepted)

	select {
	case sErr := <-serveDone:
		require.NoError(t, sErr)
	case <-time.After(2 * time.Second):
		t.Fatal("ServeListeners hung after MethodShutdown RPC")
	}

	select {
	case <-agent.ShutdownDone():
	case <-time.After(2 * time.Second):
		t.Fatal("agent ShutdownDone did not close")
	}
}

func TestC4Step27_28_GuestAgent_Defect3_ProcConnectOnExitedProcessLargerThanWindowDoesNotDeadlockControlLane(t *testing.T) {
	const smallWindow = 2048
	const payloadLen = 8192

	ctrlCli, ctrlSrv := net.Pipe()
	dataCli, dataSrv := net.Pipe()
	t.Cleanup(func() {
		_ = ctrlCli.Close()
		_ = ctrlSrv.Close()
		_ = dataCli.Close()
		_ = dataSrv.Close()
	})

	agent, err := NewAgent(AgentConfig{
		Bootstrap:              BootstrapConfig{SkipPseudoFS: true},
		SysOps:                 newFakeSysOps(),
		DefaultScrollbackBytes: 16384,
		DataMuxOptions: guestproto.DataMuxOptions{
			MaxFrameBytes:   1024,
			InitialWindow:   smallWindow,
			MaxStreamBuffer: smallWindow,
		},
	})
	require.NoError(t, err)
	require.NoError(t, agent.Bootstrap())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = agent.ServeConns(ctx, ctrlSrv, dataSrv)
	}()

	client := guestproto.NewClient(ctrlCli, dataCli, guestproto.ClientOptions{
		Data: guestproto.DataMuxOptions{
			MaxFrameBytes:   1024,
			InitialWindow:   smallWindow,
			MaxStreamBuffer: smallWindow,
		},
	})
	defer func() {
		cancel()
		_ = client.Close()
		_ = agent.Shutdown(context.Background())
		<-serveDone
	}()

	rpcCtx, rpcCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer rpcCancel()

	wantOut := strings.Repeat("Z", payloadLen)
	bg, err := client.ExecStart(rpcCtx, guestproto.ExecStartRequest{
		Command:    []string{"/bin/sh", "-c", "printf '%s' \"$PAYLOAD\""},
		Env:        []string{"PAYLOAD=" + wantOut},
		Background: true,
	})
	require.NoError(t, err)

	waitRes, err := client.ProcWait(rpcCtx, guestproto.ProcWaitRequest{ProcID: bg.ProcID})
	require.NoError(t, err)
	require.True(t, waitRes.Exited)
	require.Zero(t, waitRes.ExitCode)

	mp, err := agent.lookupProc(bg.ProcID)
	require.NoError(t, err)
	select {
	case <-mp.ioDone:
	case <-time.After(2 * time.Second):
		t.Fatal("bg ioDone did not close after process exit")
	}

	_, outStream, errStream, err := client.ProcConnect(rpcCtx, guestproto.ProcConnectRequest{ProcID: bg.ProcID})
	require.NoError(t, err)
	defer func() {
		_ = outStream.Close()
		_ = errStream.Close()
	}()

	gotOut, err := io.ReadAll(outStream)
	require.NoError(t, err)
	require.Equal(t, wantOut, string(gotOut))
}

func TestC4Step28_GuestAgent_Defect4_WorkspaceManagerDoesNotWedgeMountedWhenRunnerExitsRightAfterOnReady(t *testing.T) {
	for range 20 {
		var (
			mu          sync.Mutex
			secondReady bool
		)
		callNum := 0
		wm := NewWorkspaceManager(func(ctx context.Context, cfg guestfs.Config, _ io.Writer) error {
			mu.Lock()
			callNum++
			n := callNum
			mu.Unlock()
			if cfg.OnReady != nil {
				cfg.OnReady()
			}
			if n == 1 {
				return nil
			}
			mu.Lock()
			secondReady = true
			mu.Unlock()
			<-ctx.Done()
			return nil
		}, io.Discard)

		_, _ = wm.Mount(context.Background(), guestproto.MountWorkspaceRequest{
			Endpoint:   "vsock://2:9000",
			Token:      "tok-1",
			MountPoint: "/workspace",
		})

		require.Eventually(t, func() bool {
			return !wm.IsMounted()
		}, time.Second, 5*time.Millisecond, "IsMounted must not stay wedged true after runner exits")

		resp, err := wm.Mount(context.Background(), guestproto.MountWorkspaceRequest{
			Endpoint:   "vsock://2:9000",
			Token:      "tok-2",
			MountPoint: "/workspace",
		})
		require.NoError(t, err, "subsequent Mount must not wedge with ErrAlreadyMounted")
		require.True(t, resp.Mounted)
		mu.Lock()
		require.True(t, secondReady)
		mu.Unlock()
		require.NoError(t, wm.Unmount(context.Background()))
	}
}
