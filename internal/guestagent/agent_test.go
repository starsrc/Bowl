package guestagent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/guestfs"
	"github.com/starsrc/bowl/internal/guestproto"
)

type fakePTYMaster struct {
	r      *io.PipeReader
	w      *io.PipeWriter
	closed atomic.Bool
}

func (m *fakePTYMaster) Read(p []byte) (int, error)  { return m.r.Read(p) }
func (m *fakePTYMaster) Write(p []byte) (int, error) { return m.w.Write(p) }
func (m *fakePTYMaster) Close() error {
	if m.closed.Swap(true) {
		return nil
	}
	_ = m.w.Close()
	return m.r.Close()
}

type fakePTYPair struct {
	master      *fakePTYMaster
	slaveR      *os.File
	slaveW      *os.File
	mu          sync.Mutex
	resizeCalls [][2]uint16
}

func newFakePTYPair(t *testing.T) *fakePTYPair {
	t.Helper()
	m2sR, m2sW, err := os.Pipe()
	require.NoError(t, err)
	s2mR, s2mW, err := os.Pipe()
	require.NoError(t, err)

	pr, pw := io.Pipe()
	go func() {
		_, _ = io.Copy(pw, s2mR)
		_ = pw.Close()
		_ = s2mR.Close()
	}()
	mr, mw := io.Pipe()
	go func() {
		_, _ = io.Copy(m2sW, mr)
		_ = m2sW.Close()
		_ = mr.Close()
	}()

	return &fakePTYPair{
		master: &fakePTYMaster{r: pr, w: mw},
		slaveR: m2sR,
		slaveW: s2mW,
	}
}

func (p *fakePTYPair) Master() io.ReadWriteCloser { return p.master }
func (p *fakePTYPair) SlaveFile() *os.File        { return p.slaveR }
func (p *fakePTYPair) SlaveStdout() *os.File      { return p.slaveW }

func (p *fakePTYPair) Resize(cols, rows uint16) error {
	p.mu.Lock()
	p.resizeCalls = append(p.resizeCalls, [2]uint16{cols, rows})
	p.mu.Unlock()
	return nil
}

func (p *fakePTYPair) CloseSlave() error {
	_ = p.slaveR.Close()
	_ = p.slaveW.Close()
	return nil
}

func (p *fakePTYPair) Resizes() [][2]uint16 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([][2]uint16(nil), p.resizeCalls...)
}

type fakePTYBackend struct {
	t     *testing.T
	mu    sync.Mutex
	pairs []*fakePTYPair
}

func (b *fakePTYBackend) Open(cols, rows uint16) (PTYPair, error) {
	p := newFakePTYPair(b.t)
	_ = p.Resize(cols, rows)
	b.mu.Lock()
	b.pairs = append(b.pairs, p)
	b.mu.Unlock()
	return p, nil
}

func (b *fakePTYBackend) LastPair() *fakePTYPair {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.pairs) == 0 {
		return nil
	}
	return b.pairs[len(b.pairs)-1]
}

type fakeWatcherBackend struct {
	ch chan guestproto.WatchEvent
}

func (b *fakeWatcherBackend) Watch(_ context.Context, _ string, _ int) (<-chan guestproto.WatchEvent, error) {
	return b.ch, nil
}

func startTestAgentPair(t *testing.T, cfg AgentConfig) (*Agent, *guestproto.Client, func()) {
	t.Helper()
	ctrlCli, ctrlSrv := net.Pipe()
	dataCli, dataSrv := net.Pipe()

	agent, err := NewAgent(cfg)
	require.NoError(t, err)
	require.NoError(t, agent.Bootstrap())

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = agent.ServeConns(ctx, ctrlSrv, dataSrv)
	}()

	client := guestproto.NewClient(ctrlCli, dataCli, guestproto.ClientOptions{})
	cleanup := func() {
		cancel()
		_ = client.Close()
		_ = ctrlSrv.Close()
		_ = dataSrv.Close()
		_ = agent.Shutdown(context.Background())
		<-serveDone
	}
	return agent, client, cleanup
}

func TestC4Step27_28_GuestAgent_MountWorkspaceViaRAMGrantV2AndGracefulShutdown(t *testing.T) {
	ops := newFakeSysOps()
	diskID := uuid.New()
	var (
		mu             sync.Mutex
		gotCfg         guestfs.Config
		unmounted      atomic.Bool
		unmountStarted = make(chan struct{})
	)
	runner := func(ctx context.Context, cfg guestfs.Config, _ io.Writer) error {
		mu.Lock()
		gotCfg = cfg
		mu.Unlock()
		if cfg.OnReady != nil {
			cfg.OnReady()
		}
		<-ctx.Done()
		unmounted.Store(true)
		close(unmountStarted)
		return nil
	}

	agent, client, cleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap: BootstrapConfig{
			MountOverlay:    true,
			LowerSource:     "/dev/pmem0",
			UpperSource:     "/dev/vda",
			LowerMountDir:   "/mnt/lower",
			UpperMountDir:   "/mnt/upper",
			OverlayMountDir: "/mnt/root",
		},
		SysOps:          ops,
		WorkspaceRunner: runner,
	})
	defer cleanup()

	fd, ok := agent.LowerExt4FD()
	require.True(t, ok)
	require.Equal(t, 40, fd)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	pongBefore, err := client.Ping(ctx)
	require.NoError(t, err)
	require.True(t, pongBefore.Ready)
	require.False(t, pongBefore.WorkspaceMounted)

	mntResp, err := client.MountWorkspace(ctx, guestproto.MountWorkspaceRequest{
		Endpoint:   "vsock://2:9000",
		Token:      "bowl_grant_v2_secret_ram_only",
		DiskID:     diskID.String(),
		Branch:     "main",
		MountPoint: "/workspace",
		ReadOnly:   false,
	})
	require.NoError(t, err)
	require.True(t, mntResp.Mounted)
	require.Equal(t, "/workspace", mntResp.MountPoint)

	mu.Lock()
	require.Equal(t, "vsock://2:9000", gotCfg.Endpoint)
	require.Equal(t, "bowl_grant_v2_secret_ram_only", gotCfg.Token)
	require.Equal(t, diskID, gotCfg.DiskID)
	require.Equal(t, "main", gotCfg.Branch)
	require.Equal(t, "/workspace", gotCfg.MountPoint)
	require.Equal(t, -1, gotCfg.ReadyFD)
	mu.Unlock()

	pongAfter, err := client.Ping(ctx)
	require.NoError(t, err)
	require.True(t, pongAfter.WorkspaceMounted)

	shutResp, err := client.Shutdown(ctx, guestproto.ShutdownRequest{TimeoutMillis: 1000})
	require.NoError(t, err)
	require.True(t, shutResp.Accepted)

	select {
	case <-agent.ShutdownDone():
	case <-time.After(3 * time.Second):
		t.Fatal("agent shutdown did not complete")
	}

	<-unmountStarted
	require.True(t, unmounted.Load())
	_, ok = agent.LowerExt4FD()
	require.False(t, ok, "retained lower ext4 FD must be closed on shutdown")
	require.Equal(t, []int{40}, ops.closedFDs)
}

func TestC4Step28_GuestAgent_StreamingExecAndBackgroundProcessLifecycle(t *testing.T) {
	ops := newFakeSysOps()
	_, client, cleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap: BootstrapConfig{SkipPseudoFS: true},
		SysOps:    ops,
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var stdout, stderr bytes.Buffer
	res, err := client.Exec(ctx, guestproto.ExecStartRequest{
		Command: []string{"/bin/sh", "-c", "printf 'out-line'; printf 'err-line' >&2; exit 3"},
	}, &stdout, &stderr)
	require.NoError(t, err)
	require.True(t, res.Exited)
	require.Equal(t, 3, res.ExitCode)
	require.Equal(t, "out-line", stdout.String())
	require.Equal(t, "err-line", stderr.String())

	bg, err := client.ExecStart(ctx, guestproto.ExecStartRequest{
		Command:    []string{"/bin/sh", "-c", "read line; printf 'echo:%s\\n' \"$line\"; sleep 30"},
		Background: true,
	})
	require.NoError(t, err)
	require.NotEmpty(t, bg.ProcID)
	require.Positive(t, bg.PID)

	listResp, err := client.ProcList(ctx)
	require.NoError(t, err)
	found := false
	for _, p := range listResp.Processes {
		if p.ProcID == bg.ProcID {
			found = true
			require.Equal(t, "running", p.State)
			require.True(t, p.Background)
		}
	}
	require.True(t, found)

	_, bgOut, bgErr, err := client.ProcConnect(ctx, guestproto.ProcConnectRequest{ProcID: bg.ProcID})
	require.NoError(t, err)
	defer func() {
		_ = bgOut.Close()
		_ = bgErr.Close()
	}()

	require.NoError(t, client.ProcStdin(ctx, guestproto.ProcStdinRequest{
		ProcID: bg.ProcID,
		Data:   []byte("hello-bg\n"),
	}))

	lineReader := bufio.NewReader(bgOut)
	line, err := lineReader.ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "echo:hello-bg\n", line)

	require.NoError(t, client.ProcKill(ctx, guestproto.ProcKillRequest{
		ProcID: bg.ProcID,
		Signal: int(syscall.SIGKILL),
	}))

	waitRes, err := client.ProcWait(ctx, guestproto.ProcWaitRequest{ProcID: bg.ProcID})
	require.NoError(t, err)
	require.True(t, waitRes.Exited)
	require.Equal(t, int(syscall.SIGKILL), waitRes.Signal)
}

func TestC4Step28_GuestAgent_PersistentPTY_ResizeDetachReattachBoundedScrollback(t *testing.T) {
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
		Command:         []string{"/bin/sh", "-c", "while IFS= read -r line; do printf 'pty:%s\\n' \"$line\"; done"},
		Cols:            80,
		Rows:            24,
		ScrollbackBytes: 32,
	})
	require.NoError(t, err)
	require.NotEmpty(t, spawned.PTYID)

	att1, err := client.PTYAttach(ctx, guestproto.PTYAttachRequest{PTYID: spawned.PTYID})
	require.NoError(t, err)

	_, err = att1.Input.WriteContext(ctx, []byte("first\n"))
	require.NoError(t, err)

	firstLine, err := bufio.NewReader(att1.Output).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "pty:first\n", firstLine)

	require.NoError(t, client.PTYResize(ctx, guestproto.PTYResizeRequest{
		PTYID: spawned.PTYID,
		Cols:  132,
		Rows:  43,
	}))
	pair := ptyBackend.LastPair()
	require.NotNil(t, pair)
	require.Contains(t, pair.Resizes(), [2]uint16{132, 43})

	require.NoError(t, client.PTYDetach(ctx, guestproto.PTYDetachRequest{
		PTYID:     spawned.PTYID,
		SessionID: att1.SessionID,
	}))
	_ = att1.Output.Close()
	_ = att1.Input.Close()

	_, err = pair.Master().Write([]byte("0123456789abcdef0123456789ABCDEFtail\n"))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		attCheck, aErr := client.PTYAttach(ctx, guestproto.PTYAttachRequest{
			PTYID:            spawned.PTYID,
			ReplayScrollback: true,
		})
		if aErr != nil {
			return false
		}
		defer func() {
			_ = client.PTYDetach(ctx, guestproto.PTYDetachRequest{PTYID: spawned.PTYID, SessionID: attCheck.SessionID})
			_ = attCheck.Output.Close()
			_ = attCheck.Input.Close()
		}()
		readCtx, readCancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer readCancel()
		buf := make([]byte, 128)
		n, _ := attCheck.Output.ReadContext(readCtx, buf)
		s := string(buf[:n])
		return strings.Contains(s, "tail\n") && len(s) <= 32
	}, 2*time.Second, 25*time.Millisecond)

	require.NoError(t, client.ProcKill(ctx, guestproto.ProcKillRequest{
		ProcID: spawned.PTYID,
		Signal: int(syscall.SIGKILL),
	}))
	waitRes, err := client.ProcWait(ctx, guestproto.ProcWaitRequest{ProcID: spawned.PTYID})
	require.NoError(t, err)
	require.True(t, waitRes.Exited)
}

func TestC4Step28_GuestAgent_FileWatch_DeliversBoundedEventsAndUnsubscribes(t *testing.T) {
	ops := newFakeSysOps()
	watchCh := make(chan guestproto.WatchEvent, 8)
	watchCh <- guestproto.WatchEvent{Path: "/workspace/a.txt", Op: "create"}
	watchCh <- guestproto.WatchEvent{Path: "/workspace/b.txt", Op: "modify"}

	_, client, cleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap:      BootstrapConfig{SkipPseudoFS: true},
		SysOps:         ops,
		WatcherBackend: &fakeWatcherBackend{ch: watchCh},
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sub, stream, err := client.WatchSubscribe(ctx, guestproto.WatchSubscribeRequest{
		Path:     "/workspace",
		MaxQueue: 8,
	})
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()

	dec := json.NewDecoder(stream)
	var ev1, ev2 guestproto.WatchEvent
	require.NoError(t, dec.Decode(&ev1))
	require.NoError(t, dec.Decode(&ev2))
	require.Equal(t, guestproto.WatchEvent{Path: "/workspace/a.txt", Op: "create"}, ev1)
	require.Equal(t, guestproto.WatchEvent{Path: "/workspace/b.txt", Op: "modify"}, ev2)

	require.NoError(t, client.WatchUnsubscribe(ctx, guestproto.WatchUnsubscribeRequest{WatchID: sub.WatchID}))
}

func TestC4Step28_GuestAgent_WatchQueueOverflowAndShutdownReapsRunningChildren(t *testing.T) {
	ch := make(chan guestproto.WatchEvent, 2)
	enqueueWatchEvent(ch, guestproto.WatchEvent{Path: "/workspace/1", Op: "create"}, "/workspace")
	enqueueWatchEvent(ch, guestproto.WatchEvent{Path: "/workspace/2", Op: "create"}, "/workspace")
	enqueueWatchEvent(ch, guestproto.WatchEvent{Path: "/workspace/3", Op: "create"}, "/workspace")
	require.Len(t, ch, 2)
	first := <-ch
	second := <-ch
	require.Equal(t, "/workspace/2", first.Path)
	require.True(t, second.Overflow)
	require.Equal(t, "overflow", second.Op)

	ops := newFakeSysOps()
	agent, client, cleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap: BootstrapConfig{SkipPseudoFS: true},
		SysOps:    ops,
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	bg, err := client.ExecStart(ctx, guestproto.ExecStartRequest{
		Command:    []string{"/bin/sh", "-c", "sleep 30"},
		Background: true,
	})
	require.NoError(t, err)
	require.Positive(t, bg.PID)

	_, err = client.Shutdown(ctx, guestproto.ShutdownRequest{TimeoutMillis: 1500})
	require.NoError(t, err)

	select {
	case <-agent.ShutdownDone():
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not finish after killing running child")
	}
	mp, err := agent.lookupProc(bg.ProcID)
	require.NoError(t, err)
	st, exited := mp.handle.Status()
	require.True(t, exited)
	require.True(t, st.Exited)
}

func TestC4Step27_GuestAgent_SourceCodeNeverReadsProcCmdlineForSecrets(t *testing.T) {
	dirs := []string{
		".",
		filepath.Join("..", "guestproto"),
		filepath.Join("..", "..", "cmd", "bowl-guest"),
	}
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(dir, entry.Name()))
			require.NoError(t, err)
			require.NotContains(t, string(raw), "/proc/cmdline", "production file %s must never read /proc/cmdline", entry.Name())
		}
	}
}
