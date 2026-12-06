package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
)

type stubComputeService struct {
	computev1connect.UnimplementedComputeServiceHandler

	mu                sync.Mutex
	lastCreateReq     *computev1.CreateSandboxRequest
	lastListReq       *computev1.ListSandboxesRequest
	lastDeleteReq     *computev1.DeleteSandboxRequest
	lastExecReq       *computev1.ExecSandboxRequest
	lastConnectReq    *computev1.ConnectSandboxProcessRequest
	lastCheckpointReq *computev1.CheckpointSandboxRequest
	lastListSnapsReq  *computev1.ListSnapshotsRequest
	lastDeleteSnapReq *computev1.DeleteSnapshotRequest
	lastForkReq       *computev1.ForkSandboxRequest
	lastRewindReq     *computev1.RewindSandboxRequest
	lastMergeReq      *computev1.MergeSandboxRequest
	lastHibernateReq  *computev1.HibernateSandboxRequest
	lastWakeReq       *computev1.WakeSandboxRequest
	checkpointCalls   int
	deleteCalled      int
	computeDisabled   bool

	sandboxes     map[string]*computev1.Sandbox
	listSandboxes []*computev1.Sandbox
	snapshots     []*computev1.Snapshot
	procs         []*computev1.SandboxProcess

	checkpointResp *computev1.CheckpointSandboxResponse
	checkpointErr  error
	listSnapsErr   error
	deleteSnapErr  error
	forkResp       *computev1.ForkSandboxResponse
	forkErr        error
	rewindResp     *computev1.RewindSandboxResponse
	rewindErr      error
	mergeResp      *computev1.MergeSandboxResponse
	mergeErr       error
	hibernateResp  *computev1.HibernateSandboxResponse
	hibernateErr   error
	wakeResp       *computev1.WakeSandboxResponse
	wakeErr        error

	execStdout            []byte
	execStderr            []byte
	execExit              *computev1.ProcessExit
	execErr               error
	execStartedSnapshotID string

	logsStdout []byte
	logsStderr []byte
	logsExit   *computev1.ProcessExit
	logsErr    error

	ptyMu            sync.Mutex
	ptyInit          *computev1.PTYSandboxRequest
	ptyStdin         []byte
	ptyResizes       []*computev1.PTYResize
	ptyDetached      bool
	ptyOutput        []byte
	ptyTakeover      *computev1.PTYTakeoverNotice
	ptyExit          *computev1.ProcessExit
	ptyWaitForDetach bool
	ptyWaitForResize bool
}

func newStubComputeService() *stubComputeService {
	now := timestamppb.New(time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC))
	sb := &computev1.Sandbox{
		SandboxId:          "sb-1",
		SandboxInstanceUid: "11111111-1111-7111-8111-111111111111",
		State:              computev1.SandboxState_SANDBOX_STATE_RUNNING,
		RootfsDiskId:       "22222222-2222-7222-8222-222222222222",
		RootfsBranch:       "main",
		OwnsRootfsDisk:     true,
		WorkspaceDiskId:    "33333333-3333-7333-8333-333333333333",
		WorkspaceBranch:    "main",
		OwnsWorkspaceDisk:  false,
		VmPid:              4321,
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	return &stubComputeService{
		sandboxes:     map[string]*computev1.Sandbox{"sb-1": sb},
		listSandboxes: []*computev1.Sandbox{sb},
		procs: []*computev1.SandboxProcess{
			{
				ProcId:     "proc-bg-1",
				Pid:        2001,
				Command:    []string{"sleep", "60"},
				State:      "running",
				Background: true,
			},
			{
				ProcId:  "pty-1",
				Pid:     2002,
				Command: []string{"/bin/sh"},
				State:   "running",
				IsPty:   true,
			},
		},
	}
}

func (s *stubComputeService) checkDisabled() error {
	s.mu.Lock()
	disabled := s.computeDisabled
	s.mu.Unlock()
	if disabled {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("compute service is disabled; set BOWL_COMPUTE_ENABLED=true and omit --storage-only to enable sandboxes"))
	}
	return nil
}

func (s *stubComputeService) CreateSandbox(_ context.Context, req *connect.Request[computev1.CreateSandboxRequest]) (*connect.Response[computev1.CreateSandboxResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastCreateReq = req.Msg
	now := timestamppb.New(time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC))
	sb := &computev1.Sandbox{
		SandboxId:          req.Msg.GetSandboxId(),
		SandboxInstanceUid: "11111111-1111-7111-8111-111111111111",
		State:              computev1.SandboxState_SANDBOX_STATE_RUNNING,
		RootfsDiskId:       req.Msg.GetRootfsDiskId(),
		RootfsBranch:       req.Msg.GetRootfsBranch(),
		OwnsRootfsDisk:     req.Msg.GetRootfsDiskId() == "",
		WorkspaceDiskId:    req.Msg.GetWorkspaceDiskId(),
		WorkspaceBranch:    req.Msg.GetWorkspaceBranch(),
		OwnsWorkspaceDisk:  req.Msg.GetWorkspaceDiskId() == "",
		VmPid:              4321,
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	s.sandboxes[sb.GetSandboxId()] = sb
	s.mu.Unlock()
	return connect.NewResponse(&computev1.CreateSandboxResponse{Sandbox: sb}), nil
}

func (s *stubComputeService) GetSandbox(_ context.Context, req *connect.Request[computev1.GetSandboxRequest]) (*connect.Response[computev1.GetSandboxResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	sb, ok := s.sandboxes[req.Msg.GetSandboxId()]
	s.mu.Unlock()
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("sandbox not found"))
	}
	return connect.NewResponse(&computev1.GetSandboxResponse{Sandbox: sb}), nil
}

func (s *stubComputeService) ListSandboxes(_ context.Context, req *connect.Request[computev1.ListSandboxesRequest]) (*connect.Response[computev1.ListSandboxesResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastListReq = req.Msg
	out := append([]*computev1.Sandbox(nil), s.listSandboxes...)
	s.mu.Unlock()
	return connect.NewResponse(&computev1.ListSandboxesResponse{Sandboxes: out}), nil
}

func (s *stubComputeService) StopSandbox(_ context.Context, req *connect.Request[computev1.StopSandboxRequest]) (*connect.Response[computev1.StopSandboxResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	sb, ok := s.sandboxes[req.Msg.GetSandboxId()]
	if ok {
		sb.State = computev1.SandboxState_SANDBOX_STATE_STOPPED
	}
	s.mu.Unlock()
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("sandbox not found"))
	}
	return connect.NewResponse(&computev1.StopSandboxResponse{Sandbox: sb}), nil
}

func (s *stubComputeService) DeleteSandbox(_ context.Context, req *connect.Request[computev1.DeleteSandboxRequest]) (*connect.Response[computev1.DeleteSandboxResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastDeleteReq = req.Msg
	s.deleteCalled++
	delete(s.sandboxes, req.Msg.GetSandboxId())
	s.mu.Unlock()
	return connect.NewResponse(&computev1.DeleteSandboxResponse{}), nil
}

func (s *stubComputeService) ListSandboxProcesses(_ context.Context, _ *connect.Request[computev1.ListSandboxProcessesRequest]) (*connect.Response[computev1.ListSandboxProcessesResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	out := append([]*computev1.SandboxProcess(nil), s.procs...)
	s.mu.Unlock()
	return connect.NewResponse(&computev1.ListSandboxProcessesResponse{Processes: out}), nil
}

func (s *stubComputeService) CheckpointSandbox(_ context.Context, req *connect.Request[computev1.CheckpointSandboxRequest]) (*connect.Response[computev1.CheckpointSandboxResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastCheckpointReq = req.Msg
	s.checkpointCalls++
	resp := s.checkpointResp
	err := s.checkpointErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if resp == nil {
		now := timestamppb.New(time.Date(2026, 12, 6, 12, 10, 0, 0, time.UTC))
		resp = &computev1.CheckpointSandboxResponse{
			Snapshot: &computev1.Snapshot{
				SnapshotId:        "snap-ckpt-1",
				SandboxId:         req.Msg.GetSandboxId(),
				Kind:              "checkpoint",
				MemMode:           "full",
				State:             "ready",
				RootfsDiskId:      "22222222-2222-7222-8222-222222222222",
				RootfsBranch:      "main",
				RootfsCommitId:    "aaaa1111-1111-7111-8111-111111111111",
				WorkspaceDiskId:   "33333333-3333-7333-8333-333333333333",
				WorkspaceBranch:   "main",
				WorkspaceCommitId: "bbbb1111-1111-7111-8111-111111111111",
				MemSizeMib:        512,
				Vcpus:             2,
				CreatedAt:         now,
				UpdatedAt:         now,
			},
		}
	}
	return connect.NewResponse(resp), nil
}

func (s *stubComputeService) ListSnapshots(_ context.Context, req *connect.Request[computev1.ListSnapshotsRequest]) (*connect.Response[computev1.ListSnapshotsResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastListSnapsReq = req.Msg
	out := append([]*computev1.Snapshot(nil), s.snapshots...)
	err := s.listSnapsErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&computev1.ListSnapshotsResponse{Snapshots: out}), nil
}

func (s *stubComputeService) DeleteSnapshot(_ context.Context, req *connect.Request[computev1.DeleteSnapshotRequest]) (*connect.Response[computev1.DeleteSnapshotResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastDeleteSnapReq = req.Msg
	err := s.deleteSnapErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&computev1.DeleteSnapshotResponse{}), nil
}

func (s *stubComputeService) ForkSandbox(_ context.Context, req *connect.Request[computev1.ForkSandboxRequest]) (*connect.Response[computev1.ForkSandboxResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastForkReq = req.Msg
	resp := s.forkResp
	err := s.forkErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if resp == nil {
		now := timestamppb.New(time.Date(2026, 12, 6, 12, 15, 0, 0, time.UTC))
		var sbs []*computev1.Sandbox
		for _, id := range req.Msg.GetTargetSandboxIds() {
			sbs = append(sbs, &computev1.Sandbox{
				SandboxId:        id,
				State:            computev1.SandboxState_SANDBOX_STATE_RUNNING,
				SourceSnapshotId: "snap-fork-1",
				ParentSandboxId:  req.Msg.GetSourceSandboxId(),
				CreatedAt:        now,
				UpdatedAt:        now,
			})
		}
		if len(sbs) == 0 && req.Msg.GetCount() > 0 {
			for i := uint32(1); i <= req.Msg.GetCount(); i++ {
				sbs = append(sbs, &computev1.Sandbox{
					SandboxId:        req.Msg.GetPrefix() + string(rune('0'+i)),
					State:            computev1.SandboxState_SANDBOX_STATE_RUNNING,
					SourceSnapshotId: "snap-fork-1",
					ParentSandboxId:  req.Msg.GetSourceSandboxId(),
					CreatedAt:        now,
					UpdatedAt:        now,
				})
			}
		}
		resp = &computev1.ForkSandboxResponse{
			SnapshotId: "snap-fork-1",
			Sandboxes:  sbs,
		}
	}
	return connect.NewResponse(resp), nil
}

func (s *stubComputeService) RewindSandbox(_ context.Context, req *connect.Request[computev1.RewindSandboxRequest]) (*connect.Response[computev1.RewindSandboxResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastRewindReq = req.Msg
	resp := s.rewindResp
	err := s.rewindErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = &computev1.RewindSandboxResponse{
			ModeUsed:    "fs",
			VmRestarted: false,
			Sandbox: &computev1.Sandbox{
				SandboxId: req.Msg.GetSandboxId(),
				State:     computev1.SandboxState_SANDBOX_STATE_RUNNING,
			},
		}
	}
	return connect.NewResponse(resp), nil
}

func (s *stubComputeService) MergeSandbox(_ context.Context, req *connect.Request[computev1.MergeSandboxRequest]) (*connect.Response[computev1.MergeSandboxResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastMergeReq = req.Msg
	resp := s.mergeResp
	err := s.mergeErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = &computev1.MergeSandboxResponse{
			BaseCommitId:   "11111111-1111-7111-8111-111111111111",
			TargetCommitId: "22222222-2222-7222-8222-222222222222",
			SourceCommitId: "33333333-3333-7333-8333-333333333333",
			CommitId:       "44444444-4444-7444-8444-444444444444",
			FastForward:    false,
			UpToDate:       false,
			StrippedCount:  2,
			Added:          1,
			Modified:       2,
			Deleted:        0,
			Conflicts:      0,
			TargetRebound:  true,
		}
	}
	return connect.NewResponse(resp), nil
}

func (s *stubComputeService) HibernateSandbox(_ context.Context, req *connect.Request[computev1.HibernateSandboxRequest]) (*connect.Response[computev1.HibernateSandboxResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastHibernateReq = req.Msg
	resp := s.hibernateResp
	err := s.hibernateErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = &computev1.HibernateSandboxResponse{
			Sandbox: &computev1.Sandbox{
				SandboxId:           req.Msg.GetSandboxId(),
				State:               computev1.SandboxState_SANDBOX_STATE_HIBERNATED,
				HibernateSnapshotId: "snap-hib-99",
			},
			Snapshot: &computev1.Snapshot{
				SnapshotId: "snap-hib-99",
				SandboxId:  req.Msg.GetSandboxId(),
				Kind:       "hibernate",
				MemMode:    "full",
				State:      "ready",
			},
		}
	}
	return connect.NewResponse(resp), nil
}

func (s *stubComputeService) WakeSandbox(_ context.Context, req *connect.Request[computev1.WakeSandboxRequest]) (*connect.Response[computev1.WakeSandboxResponse], error) {
	if err := s.checkDisabled(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.lastWakeReq = req.Msg
	resp := s.wakeResp
	err := s.wakeErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = &computev1.WakeSandboxResponse{
			Sandbox: &computev1.Sandbox{
				SandboxId: req.Msg.GetSandboxId(),
				State:     computev1.SandboxState_SANDBOX_STATE_RUNNING,
				VmPid:     8888,
			},
		}
	}
	return connect.NewResponse(resp), nil
}

func (s *stubComputeService) ExecSandbox(_ context.Context, req *connect.Request[computev1.ExecSandboxRequest], stream *connect.ServerStream[computev1.ExecSandboxResponse]) error {
	if err := s.checkDisabled(); err != nil {
		return err
	}
	s.mu.Lock()
	s.lastExecReq = req.Msg
	execErr := s.execErr
	outBytes := append([]byte(nil), s.execStdout...)
	errBytes := append([]byte(nil), s.execStderr...)
	exit := s.execExit
	snapID := s.execStartedSnapshotID
	s.mu.Unlock()

	if execErr != nil {
		return execErr
	}
	if req.Msg.GetBackground() {
		return stream.Send(&computev1.ExecSandboxResponse{
			Event: &computev1.ExecSandboxResponse_Started{
				Started: &computev1.ExecStarted{ProcId: "proc-bg-9", Pid: 9001, SnapshotId: snapID},
			},
		})
	}
	if err := stream.Send(&computev1.ExecSandboxResponse{
		Event: &computev1.ExecSandboxResponse_Started{
			Started: &computev1.ExecStarted{ProcId: "proc-fg-1", Pid: 1001, SnapshotId: snapID},
		},
	}); err != nil {
		return err
	}
	if len(outBytes) > 0 {
		if err := stream.Send(&computev1.ExecSandboxResponse{
			Event: &computev1.ExecSandboxResponse_Stdout{Stdout: outBytes},
		}); err != nil {
			return err
		}
	}
	if len(errBytes) > 0 {
		if err := stream.Send(&computev1.ExecSandboxResponse{
			Event: &computev1.ExecSandboxResponse_Stderr{Stderr: errBytes},
		}); err != nil {
			return err
		}
	}
	if exit == nil {
		exit = &computev1.ProcessExit{ProcId: "proc-fg-1", Pid: 1001, ExitCode: 0, Exited: true}
	}
	return stream.Send(&computev1.ExecSandboxResponse{
		Event: &computev1.ExecSandboxResponse_Exit{Exit: exit},
	})
}

func (s *stubComputeService) ConnectSandboxProcess(_ context.Context, req *connect.Request[computev1.ConnectSandboxProcessRequest], stream *connect.ServerStream[computev1.ConnectSandboxProcessResponse]) error {
	if err := s.checkDisabled(); err != nil {
		return err
	}
	s.mu.Lock()
	s.lastConnectReq = req.Msg
	logsErr := s.logsErr
	outBytes := append([]byte(nil), s.logsStdout...)
	errBytes := append([]byte(nil), s.logsStderr...)
	exit := s.logsExit
	s.mu.Unlock()

	if logsErr != nil {
		return logsErr
	}
	if len(outBytes) > 0 {
		if err := stream.Send(&computev1.ConnectSandboxProcessResponse{
			Event: &computev1.ConnectSandboxProcessResponse_Stdout{Stdout: outBytes},
		}); err != nil {
			return err
		}
	}
	if len(errBytes) > 0 {
		if err := stream.Send(&computev1.ConnectSandboxProcessResponse{
			Event: &computev1.ConnectSandboxProcessResponse_Stderr{Stderr: errBytes},
		}); err != nil {
			return err
		}
	}
	if exit != nil {
		return stream.Send(&computev1.ConnectSandboxProcessResponse{
			Event: &computev1.ConnectSandboxProcessResponse_Exit{Exit: exit},
		})
	}
	return nil
}

func (s *stubComputeService) PTYSandbox(_ context.Context, stream *connect.BidiStream[computev1.PTYSandboxRequest, computev1.PTYSandboxResponse]) error {
	if err := s.checkDisabled(); err != nil {
		return err
	}
	first, err := stream.Receive()
	if err != nil {
		return err
	}
	s.ptyMu.Lock()
	s.ptyInit = first
	outBytes := append([]byte(nil), s.ptyOutput...)
	takeover := s.ptyTakeover
	exit := s.ptyExit
	waitDetach := s.ptyWaitForDetach
	waitResize := s.ptyWaitForResize
	s.ptyMu.Unlock()

	ptyID := "pty-new-1"
	if att := first.GetAttach(); att != nil {
		ptyID = att.GetPtyId()
	}
	if sendErr := stream.Send(&computev1.PTYSandboxResponse{
		Event: &computev1.PTYSandboxResponse_Ready{
			Ready: &computev1.PTYReady{PtyId: ptyID, SessionId: "sess-1", Pid: 3001},
		},
	}); sendErr != nil {
		return sendErr
	}
	if len(outBytes) > 0 {
		if sendErr := stream.Send(&computev1.PTYSandboxResponse{
			Event: &computev1.PTYSandboxResponse_Output{Output: outBytes},
		}); sendErr != nil {
			return sendErr
		}
	}
	if takeover != nil {
		return stream.Send(&computev1.PTYSandboxResponse{
			Event: &computev1.PTYSandboxResponse_Takeover{Takeover: takeover},
		})
	}
	if waitDetach || waitResize {
		for {
			msg, rErr := stream.Receive()
			if rErr != nil {
				if errors.Is(rErr, io.EOF) {
					break
				}
				return rErr
			}
			switch ev := msg.GetEvent().(type) {
			case *computev1.PTYSandboxRequest_Stdin:
				s.ptyMu.Lock()
				s.ptyStdin = append(s.ptyStdin, ev.Stdin...)
				s.ptyMu.Unlock()
			case *computev1.PTYSandboxRequest_Resize:
				s.ptyMu.Lock()
				s.ptyResizes = append(s.ptyResizes, ev.Resize)
				s.ptyMu.Unlock()
				if waitResize && !waitDetach {
					return stream.Send(&computev1.PTYSandboxResponse{
						Event: &computev1.PTYSandboxResponse_Exit{
							Exit: &computev1.ProcessExit{ProcId: ptyID, Pid: 3001, ExitCode: 0, Exited: true},
						},
					})
				}
			case *computev1.PTYSandboxRequest_Detach:
				s.ptyMu.Lock()
				s.ptyDetached = true
				s.ptyMu.Unlock()
				return nil
			}
		}
	}
	if exit != nil {
		return stream.Send(&computev1.PTYSandboxResponse{
			Event: &computev1.PTYSandboxResponse_Exit{Exit: exit},
		})
	}
	return nil
}

func startStubComputeH2CServer(t *testing.T, svc computev1connect.ComputeServiceHandler) string {
	t.Helper()
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	mux := http.NewServeMux()
	pattern, handler := computev1connect.NewComputeServiceHandler(svc)
	mux.Handle(pattern, handler)

	ts := httptest.NewUnstartedServer(mux)
	ts.Config.Protocols = &protocols
	ts.Start()
	t.Cleanup(ts.Close)
	return ts.URL
}

func TestStep38_SandboxCLI_GivenCreateGetListPsStop_ThenMapsFlagsAndOutputsJSONAndHuman(t *testing.T) {
	svc := newStubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	var stdout, stderr bytes.Buffer
	code := Execute([]string{
		"--endpoint", endpoint,
		"--json",
		"sandbox", "create", "sb-alpha",
		"--rootfs-disk", "22222222-2222-7222-8222-222222222222",
		"--rootfs-branch", "main",
		"--rootfs-size", "2GiB",
		"--workspace-disk", "33333333-3333-7333-8333-333333333333",
		"--workspace-branch", "dev",
		"--workspace-ro",
		"--vcpus", "4",
		"--mem-mib", "1024",
	}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, "sb-alpha", svc.lastCreateReq.GetSandboxId())
	require.Equal(t, "22222222-2222-7222-8222-222222222222", svc.lastCreateReq.GetRootfsDiskId())
	require.Equal(t, "main", svc.lastCreateReq.GetRootfsBranch())
	require.Equal(t, uint64(2<<30), svc.lastCreateReq.GetRootfsBytes())
	require.Equal(t, "33333333-3333-7333-8333-333333333333", svc.lastCreateReq.GetWorkspaceDiskId())
	require.Equal(t, "dev", svc.lastCreateReq.GetWorkspaceBranch())
	require.True(t, svc.lastCreateReq.GetWorkspaceReadOnly())
	require.Equal(t, uint32(4), svc.lastCreateReq.GetVcpus())
	require.Equal(t, uint32(1024), svc.lastCreateReq.GetMemSizeMib())

	var created map[string]any
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &created))
	require.Equal(t, "sb-alpha", created["sandbox_id"])
	require.Equal(t, "running", created["state"])

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "get", "sb-alpha"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Contains(t, stdout.String(), "sb-alpha")
	require.Contains(t, stdout.String(), "running")

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "ls", "--all"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.True(t, svc.lastListReq.GetIncludeAll())
	require.Contains(t, stdout.String(), "sb-1")

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "ps", "sb-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Contains(t, stdout.String(), "proc-bg-1")
	require.Contains(t, stdout.String(), "pty-1")

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "stop", "sb-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Contains(t, stdout.String(), "stopped")
}

func TestStep38_SandboxCLI_GivenExecExitCodeSignalBgAndTransportError_ThenPropagatesDistinctExitCodes(t *testing.T) {
	svc := newStubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	t.Run("non-zero exit code N", func(t *testing.T) {
		svc.execStdout = []byte("out-line\n")
		svc.execStderr = []byte("err-line\n")
		svc.execExit = &computev1.ProcessExit{ProcId: "p1", Pid: 101, ExitCode: 42, Exited: true}
		svc.execErr = nil

		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "exec", "sb-1",
			"--workdir", "/workspace",
			"--env", "FOO=bar",
			"--", "sh", "-c", "exit 42",
		}, &stdout, &stderr)
		require.Equal(t, 42, code)
		require.Equal(t, "out-line\n", stdout.String())
		require.Equal(t, "err-line\n", stderr.String())
		require.Equal(t, "/workspace", svc.lastExecReq.GetWorkDir())
		require.Equal(t, []string{"FOO=bar"}, svc.lastExecReq.GetEnv())
		require.Equal(t, []string{"sh", "-c", "exit 42"}, svc.lastExecReq.GetCommand())
	})

	t.Run("signal exit maps to 128+sig", func(t *testing.T) {
		svc.execStdout = nil
		svc.execStderr = nil
		svc.execExit = &computev1.ProcessExit{ProcId: "p2", Pid: 102, ExitCode: 0, Signal: 9, Exited: true}
		svc.execErr = nil

		var stdout, stderr bytes.Buffer
		code := Execute([]string{"--endpoint", endpoint, "sandbox", "exec", "sb-1", "--", "sleep", "10"}, &stdout, &stderr)
		require.Equal(t, 137, code)
		require.Empty(t, stderr.String())
	})

	t.Run("background exec returns proc_id and pid in JSON", func(t *testing.T) {
		svc.execErr = nil
		var stdout, stderr bytes.Buffer
		code := Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "exec", "sb-1", "--bg", "--", "sleep", "60"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		require.Equal(t, "proc-bg-9", payload["proc_id"])
		require.InDelta(t, 9001, payload["pid"], 0)
	})

	t.Run("transport or RPC failure uses distinct CLI error prefix", func(t *testing.T) {
		svc.execErr = connect.NewError(connect.CodeNotFound, errors.New("sandbox missing"))
		var stdout, stderr bytes.Buffer
		code := Execute([]string{"--endpoint", endpoint, "sandbox", "exec", "sb-missing", "--", "echo", "hi"}, &stdout, &stderr)
		require.Equal(t, 1, code)
		require.Contains(t, stderr.String(), "bowl sandbox exec")
		require.Contains(t, stderr.String(), "not found")
	})
}

func TestStep38_SandboxCLI_GivenLogsTargetingBackgroundOrPTY_ThenStreamsLogsOrGuidesToPTYAttach(t *testing.T) {
	svc := newStubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	svc.logsStdout = []byte("bg-stdout\n")
	svc.logsStderr = []byte("bg-stderr\n")
	svc.logsExit = &computev1.ProcessExit{ProcId: "proc-bg-1", Pid: 2001, ExitCode: 0, Exited: true}
	svc.logsErr = nil

	var stdout, stderr bytes.Buffer
	code := Execute([]string{"--endpoint", endpoint, "sandbox", "logs", "sb-1", "proc-bg-1"}, &stdout, &stderr)
	require.Equal(t, 0, code)
	require.Equal(t, "bg-stdout\n", stdout.String())
	require.Equal(t, "bg-stderr\n", stderr.String())
	require.Equal(t, "proc-bg-1", svc.lastConnectReq.GetProcId())

	svc.logsErr = connect.NewError(connect.CodeInvalidArgument, errors.New(`process "pty-1" is a PTY session; use PTYSandbox instead`))
	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "logs", "sb-1", "pty-1"}, &stdout, &stderr)
	require.Equal(t, 1, code)
	require.Contains(t, stderr.String(), "bowl sandbox pty sb-1 --attach pty-1")
}

func TestStep38_SandboxCLI_GivenRMWithAndWithoutDeleteDisks_ThenProtectsUserAttachedDisks(t *testing.T) {
	svc := newStubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	var stdout, stderr bytes.Buffer
	code := Execute([]string{"--endpoint", endpoint, "sandbox", "rm", "sb-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, 1, svc.deleteCalled)
	require.False(t, svc.lastDeleteReq.GetForceDeleteDisks())

	svc.sandboxes["sb-1"] = newStubComputeService().sandboxes["sb-1"]
	rtDecline := defaultCLIRuntime()
	rtDecline.diskStdin = strings.NewReader("n\n")
	stdout.Reset()
	stderr.Reset()
	code = executeWithRuntime(rtDecline, []string{"--endpoint", endpoint, "sandbox", "rm", "sb-1", "--delete-disks"}, &stdout, &stderr)
	require.Equal(t, 1, code)
	require.Equal(t, 1, svc.deleteCalled, "declined --delete-disks confirmation must not invoke DeleteSandbox")
	require.Contains(t, stderr.String(), "Operation canceled")

	rtAccept := defaultCLIRuntime()
	rtAccept.diskStdin = strings.NewReader("y\n")
	stdout.Reset()
	stderr.Reset()
	code = executeWithRuntime(rtAccept, []string{"--endpoint", endpoint, "sandbox", "rm", "sb-1", "--delete-disks"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, 2, svc.deleteCalled)
	require.True(t, svc.lastDeleteReq.GetForceDeleteDisks())

	svc.sandboxes["sb-1"] = newStubComputeService().sandboxes["sb-1"]
	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "rm", "sb-1", "--delete-disks", "--yes"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, 3, svc.deleteCalled)
	require.True(t, svc.lastDeleteReq.GetForceDeleteDisks())
}

func TestStep38_SandboxCLI_GivenComputeDisabled_ThenPrintsActionableRecoveryHint(t *testing.T) {
	svc := newStubComputeService()
	svc.computeDisabled = true
	endpoint := startStubComputeH2CServer(t, svc)

	var stdout, stderr bytes.Buffer
	code := Execute([]string{"--endpoint", endpoint, "sandbox", "ls"}, &stdout, &stderr)
	require.Equal(t, 1, code)
	require.Contains(t, stderr.String(), "BOWL_COMPUTE_ENABLED=true")
	require.Contains(t, stderr.String(), "--storage-only")
}

func TestStep38_SandboxCLI_GivenPTYDetachCtrlCPassthroughResizeAndTakeover_ThenHandlesAllBidiEvents(t *testing.T) {
	svc := newStubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	t.Run("Ctrl-C passes through and Ctrl-] triggers local detach", func(t *testing.T) {
		svc.ptyOutput = []byte("welcome$ ")
		svc.ptyTakeover = nil
		svc.ptyExit = nil
		svc.ptyWaitForDetach = true
		svc.ptyWaitForResize = false
		svc.ptyStdin = nil
		svc.ptyDetached = false

		rt := defaultCLIRuntime()
		rt.diskStdin = bytes.NewReader([]byte{'h', 'i', 0x03, 0x1d, 'x'})
		var stdout, stderr bytes.Buffer
		code := executeWithRuntime(rt, []string{
			"--endpoint", endpoint,
			"sandbox", "pty", "sb-1",
			"--cols", "100", "--rows", "30",
			"--", "/bin/sh",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "welcome$ ", stdout.String())
		require.Contains(t, stderr.String(), "Detached")
		require.True(t, svc.ptyDetached)
		require.Equal(t, []byte{'h', 'i', 0x03}, svc.ptyStdin)
		require.Equal(t, uint32(100), svc.ptyInit.GetSpawn().GetCols())
		require.Equal(t, uint32(30), svc.ptyInit.GetSpawn().GetRows())
	})

	t.Run("takeover notice is printed visibly to user", func(t *testing.T) {
		svc.ptyOutput = nil
		svc.ptyWaitForDetach = false
		svc.ptyWaitForResize = false
		svc.ptyTakeover = &computev1.PTYTakeoverNotice{
			PtyId:             "pty-1",
			PreviousSessionId: "sess-1",
			Reason:            "session taken over by another client",
		}

		rt := defaultCLIRuntime()
		rt.diskStdin = bytes.NewReader(nil)
		var stdout, stderr bytes.Buffer
		code := executeWithRuntime(rt, []string{
			"--endpoint", endpoint,
			"sandbox", "pty", "sb-1",
			"--attach", "pty-1",
		}, &stdout, &stderr)
		require.Equal(t, 0, code)
		require.Contains(t, stderr.String(), "taken over")
		require.Contains(t, stderr.String(), "pty-1")
	})

	t.Run("SIGWINCH resize seam forwards PTYResize and restores raw mode", func(t *testing.T) {
		svc.ptyOutput = nil
		svc.ptyTakeover = nil
		svc.ptyExit = nil
		svc.ptyWaitForDetach = false
		svc.ptyWaitForResize = true
		svc.ptyResizes = nil

		resizeCh := make(chan ptySize, 1)
		resizeCh <- ptySize{Cols: 132, Rows: 43}
		close(resizeCh)

		fakeTerm := &fakePTYTerminal{
			tty:      true,
			initSize: ptySize{Cols: 90, Rows: 28},
			resizeCh: resizeCh,
		}
		pr, pw := io.Pipe()
		t.Cleanup(func() {
			_ = pw.Close()
			_ = pr.Close()
		})

		rt := defaultCLIRuntime()
		rt.diskStdin = pr
		rt.ptyTerm = fakeTerm
		var stdout, stderr bytes.Buffer
		code := executeWithRuntime(rt, []string{
			"--endpoint", endpoint,
			"sandbox", "pty", "sb-1",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.True(t, fakeTerm.rawEntered)
		require.True(t, fakeTerm.rawRestored)
		require.Equal(t, uint32(90), svc.ptyInit.GetSpawn().GetCols())
		require.Equal(t, uint32(28), svc.ptyInit.GetSpawn().GetRows())
		require.Len(t, svc.ptyResizes, 1)
		require.Equal(t, uint32(132), svc.ptyResizes[0].GetCols())
		require.Equal(t, uint32(43), svc.ptyResizes[0].GetRows())
	})
}

type fakePTYTerminal struct {
	tty         bool
	initSize    ptySize
	resizeCh    chan ptySize
	rawEntered  bool
	rawRestored bool
}

func (f *fakePTYTerminal) IsTTY(io.Reader) bool { return f.tty }

func (f *fakePTYTerminal) MakeRaw(io.Reader) (func(), error) {
	f.rawEntered = true
	return func() {
		f.rawRestored = true
	}, nil
}

func (f *fakePTYTerminal) Size(io.Reader) (ptySize, bool) {
	if f.initSize.Cols == 0 && f.initSize.Rows == 0 {
		return ptySize{}, false
	}
	return f.initSize, true
}

func (f *fakePTYTerminal) WatchResize(_ context.Context, _ io.Reader) <-chan ptySize {
	return f.resizeCh
}

func TestStep38_SandboxCLI_GivenExecJSONNonZeroAndLogsForeground_ThenEmitsStructuredJSONAndActionableGuidance(t *testing.T) {
	svc := newStubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	svc.execStdout = []byte("hello-json\n")
	svc.execStderr = []byte("warn-json\n")
	svc.execExit = &computev1.ProcessExit{ProcId: "p-json", Pid: 777, ExitCode: 7, Exited: true}
	svc.execErr = nil

	var stdout, stderr bytes.Buffer
	code := Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "exec", "sb-1", "--", "sh", "-c", "exit 7"}, &stdout, &stderr)
	require.Equal(t, 7, code)
	require.Empty(t, stderr.String())

	var out map[string]any
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &out))
	require.Equal(t, "p-json", out["proc_id"])
	require.InDelta(t, 777, out["pid"], 0)
	require.InDelta(t, 7, out["exit_code"], 0)
	require.Equal(t, "hello-json\n", out["stdout"])
	require.Equal(t, "warn-json\n", out["stderr"])

	svc.logsErr = connect.NewError(connect.CodeInvalidArgument, errors.New(`process "proc-fg-1" is not a background exec process; use PTYSandbox for PTY sessions or start with background=true`))
	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "logs", "sb-1", "proc-fg-1"}, &stdout, &stderr)
	require.Equal(t, 1, code)
	require.Contains(t, stderr.String(), "bowl sandbox pty sb-1 --attach proc-fg-1")
	require.Contains(t, stderr.String(), "--bg")
}
