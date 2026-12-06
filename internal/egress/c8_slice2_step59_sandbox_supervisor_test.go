package egress_test

import (
	"context"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/egress"
)

func writeProcTaskStatus(t *testing.T, taskDir, tid, content string) {
	t.Helper()
	dir := filepath.Join(taskDir, tid)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "status"), []byte(content), 0o600))
}

func TestC8Step59_ProcStatusVerify_GivenAllThreadsCompliantOrNonCompliant_ThenFailsClosed(t *testing.T) {
	compliantStatus := "Name:\tbowld\nUid:\t65532\t65532\t65532\t65532\nCapInh:\t0000000000000000\nCapPrm:\t0000000000000000\nCapEff:\t0000000000000000\nNoNewPrivs:\t1\nSeccomp:\t2\n"

	t.Run("AllThreadsCompliant", func(t *testing.T) {
		taskDir := t.TempDir()
		writeProcTaskStatus(t, taskDir, "101", compliantStatus)
		writeProcTaskStatus(t, taskDir, "102", compliantStatus)
		require.NoError(t, egress.VerifyAllThreadsProcStatus(taskDir))
	})

	cases := []struct {
		name   string
		bad    string
		subErr string
	}{
		{
			name:   "NonZeroCapEff",
			bad:    "CapEff:\t0000000000001000\nNoNewPrivs:\t1\nSeccomp:\t2\n",
			subErr: "CapEff",
		},
		{
			name:   "NoNewPrivsDisabled",
			bad:    "CapEff:\t0000000000000000\nNoNewPrivs:\t0\nSeccomp:\t2\n",
			subErr: "NoNewPrivs",
		},
		{
			name:   "SeccompNotFilterMode",
			bad:    "CapEff:\t0000000000000000\nNoNewPrivs:\t1\nSeccomp:\t0\n",
			subErr: "Seccomp",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			taskDir := t.TempDir()
			writeProcTaskStatus(t, taskDir, "201", compliantStatus)
			writeProcTaskStatus(t, taskDir, "202", tc.bad)
			err := egress.VerifyAllThreadsProcStatus(taskDir)
			require.ErrorIs(t, err, egress.ErrSandboxVerifyFailed)
			require.Contains(t, err.Error(), tc.subErr)
		})
	}

	t.Run("EmptyTaskDir", func(t *testing.T) {
		taskDir := t.TempDir()
		err := egress.VerifyAllThreadsProcStatus(taskDir)
		require.ErrorIs(t, err, egress.ErrSandboxVerifyFailed)
	})
}

type fakeChildProc struct {
	pid        int
	table      *egress.SlotTable
	ipcCancel  context.CancelFunc
	serverConn net.Conn
	exitCh     chan error
	exitOnce   sync.Once
	killed     atomic.Bool
}

func (p *fakeChildProc) PID() int { return p.pid }

func (p *fakeChildProc) Wait() error {
	return <-p.exitCh
}

func (p *fakeChildProc) SignalStop() error {
	p.crash(nil)
	return nil
}

func (p *fakeChildProc) Kill() error {
	p.killed.Store(true)
	p.crash(nil)
	return nil
}

func (p *fakeChildProc) crash(err error) {
	p.exitOnce.Do(func() {
		p.ipcCancel()
		_ = p.serverConn.Close()
		p.exitCh <- err
	})
}

func TestC8Step59_Supervisor_GivenChildCrash_ThenAutoRestartsWithBackoffAndResyncsActiveSlots(t *testing.T) {
	var (
		mu       sync.Mutex
		children []*fakeChildProc
		nextPID  atomic.Int32
	)
	nextPID.Store(4000)

	sup, err := egress.NewSupervisor(egress.SupervisorConfig{
		EgressUID:       65532,
		EgressGID:       65532,
		InitialBackoff:  15 * time.Millisecond,
		MaxBackoff:      60 * time.Millisecond,
		ShutdownTimeout: 2 * time.Second,
		SpawnFunc: func(_ context.Context) (egress.ChildProcess, net.Conn, error) {
			clientConn, serverConn := net.Pipe()
			table := egress.NewSlotTable(egress.SlotTableOptions{})
			ipcCtx, ipcCancel := context.WithCancel(context.Background())
			srv := egress.NewIPCServer(table)
			go func() {
				_ = srv.ServeConn(ipcCtx, serverConn)
			}()
			child := &fakeChildProc{
				pid:        int(nextPID.Add(1)),
				table:      table,
				ipcCancel:  ipcCancel,
				serverConn: serverConn,
				exitCh:     make(chan error, 1),
			}
			mu.Lock()
			children = append(children, child)
			mu.Unlock()
			return child, clientConn, nil
		},
	})
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, sup.Start(ctx))
	firstPID := sup.ChildPID()
	require.Equal(t, 4001, firstPID)

	require.NoError(t, sup.UpsertSlot(ctx, egress.SlotBinding{
		SlotIPv4:           "100.64.0.2",
		SandboxInstanceUID: "sb-sup-1",
		Generation:         1,
	}))
	require.NoError(t, sup.UpsertSlot(ctx, egress.SlotBinding{
		SlotIPv4:           "100.64.0.3",
		SandboxInstanceUID: "sb-sup-2",
		Generation:         2,
	}))

	mu.Lock()
	firstChild := children[0]
	mu.Unlock()
	firstChild.crash(os.ErrClosed)

	require.Eventually(t, func() bool {
		return sup.RestartCount() >= 1 && sup.ChildPID() != firstPID && sup.ChildPID() > 0
	}, 2*time.Second, 10*time.Millisecond)

	mu.Lock()
	require.GreaterOrEqual(t, len(children), 2)
	secondChild := children[1]
	mu.Unlock()

	require.Eventually(t, func() bool {
		s1, ok1 := secondChild.table.Lookup(netip.MustParseAddr("100.64.0.2"))
		s2, ok2 := secondChild.table.Lookup(netip.MustParseAddr("100.64.0.3"))
		return ok1 && ok2 && s1.SandboxInstanceUID == "sb-sup-1" && s2.SandboxInstanceUID == "sb-sup-2" && s2.Generation == 2
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, sup.DeregisterSlot(ctx, egress.DeregisterSlotRequest{
		SlotIPv4:   "100.64.0.2",
		Generation: 1,
	}))
	_, ok := secondChild.table.Lookup(netip.MustParseAddr("100.64.0.2"))
	require.False(t, ok)

	closeCtx, closeCancel := context.WithTimeout(ctx, 2*time.Second)
	defer closeCancel()
	require.NoError(t, sup.Close(closeCtx))
	require.ErrorIs(t, sup.UpsertSlot(ctx, egress.SlotBinding{
		SlotIPv4:           "100.64.0.4",
		SandboxInstanceUID: "sb-after-close",
		Generation:         1,
	}), egress.ErrSupervisorClosed)
}
