package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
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
	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/mcp"
)

type fakeComputeHandler struct {
	computev1connect.UnimplementedComputeServiceHandler

	mu             sync.Mutex
	sandboxes      map[string]*computev1.Sandbox
	snapshots      map[string]*computev1.Snapshot
	lastCreateReq  *computev1.CreateSandboxRequest
	lastDeleteReq  *computev1.DeleteSandboxRequest
	lastExecReq    *computev1.ExecSandboxRequest
	lastForkReq    *computev1.ForkSandboxRequest
	lastCheckptReq *computev1.CheckpointSandboxRequest
	lastMergeReq   *computev1.MergeSandboxRequest
	lastRewindReq  *computev1.RewindSandboxRequest
	lastListReq    *computev1.ListSandboxesRequest
	execStdout     []byte
	execStderr     []byte
	execExitCode   int32
	execSnapshotID string
	failGetSandbox error
	files          map[string][]byte
}

func newFakeComputeHandler() *fakeComputeHandler {
	now := timestamppb.New(time.Date(2026, 12, 6, 15, 0, 0, 0, time.UTC))
	diskID := "11111111-1111-7111-8111-111111111111"
	return &fakeComputeHandler{
		sandboxes: map[string]*computev1.Sandbox{
			"sb-main": {
				SandboxId:          "sb-main",
				SandboxInstanceUid: "inst-main",
				State:              computev1.SandboxState_SANDBOX_STATE_RUNNING,
				WorkspaceDiskId:    diskID,
				WorkspaceBranch:    "main",
				CreatedAt:          now,
				UpdatedAt:          now,
			},
			"sb-feat": {
				SandboxId:          "sb-feat",
				SandboxInstanceUid: "inst-feat",
				State:              computev1.SandboxState_SANDBOX_STATE_RUNNING,
				WorkspaceDiskId:    diskID,
				WorkspaceBranch:    "feat-branch",
				CreatedAt:          now,
				UpdatedAt:          now,
			},
		},
		snapshots: map[string]*computev1.Snapshot{
			"snap-1": {
				SnapshotId:        "snap-1",
				SandboxId:         "sb-main",
				Kind:              "checkpoint",
				MemMode:           "full",
				State:             "ready",
				WorkspaceDiskId:   diskID,
				WorkspaceBranch:   "main",
				WorkspaceCommitId: "22222222-2222-7222-8222-222222222222",
				CreatedAt:         now,
				UpdatedAt:         now,
			},
		},
		files: map[string][]byte{
			"/workspace/hello.txt": []byte("hello from sandbox\n"),
		},
	}
}

func (f *fakeComputeHandler) CreateSandbox(_ context.Context, req *connect.Request[computev1.CreateSandboxRequest]) (*connect.Response[computev1.CreateSandboxResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastCreateReq = req.Msg
	sb := &computev1.Sandbox{
		SandboxId:          req.Msg.GetSandboxId(),
		SandboxInstanceUid: "inst-created",
		State:              computev1.SandboxState_SANDBOX_STATE_RUNNING,
		WorkspaceDiskId:    "11111111-1111-7111-8111-111111111111",
		WorkspaceBranch:    "main",
		SecretNames:        append([]string(nil), req.Msg.GetSecretNames()...),
		MitmEnabled:        req.Msg.GetMitmEnabled(),
		Network: &computev1.NetworkStatus{
			Mode: req.Msg.GetNetworkMode(),
		},
	}
	f.sandboxes[sb.GetSandboxId()] = sb
	return connect.NewResponse(&computev1.CreateSandboxResponse{Sandbox: sb}), nil
}

func (f *fakeComputeHandler) GetSandbox(_ context.Context, req *connect.Request[computev1.GetSandboxRequest]) (*connect.Response[computev1.GetSandboxResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failGetSandbox != nil {
		return nil, f.failGetSandbox
	}
	sb, ok := f.sandboxes[req.Msg.GetSandboxId()]
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errString("sandbox not found"))
	}
	return connect.NewResponse(&computev1.GetSandboxResponse{Sandbox: sb}), nil
}

func (f *fakeComputeHandler) ListSandboxes(_ context.Context, req *connect.Request[computev1.ListSandboxesRequest]) (*connect.Response[computev1.ListSandboxesResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastListReq = req.Msg
	out := make([]*computev1.Sandbox, 0, len(f.sandboxes))
	for _, sb := range f.sandboxes {
		out = append(out, sb)
	}
	return connect.NewResponse(&computev1.ListSandboxesResponse{Sandboxes: out}), nil
}

func (f *fakeComputeHandler) StopSandbox(_ context.Context, req *connect.Request[computev1.StopSandboxRequest]) (*connect.Response[computev1.StopSandboxResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sb, ok := f.sandboxes[req.Msg.GetSandboxId()]
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errString("sandbox not found"))
	}
	sb.State = computev1.SandboxState_SANDBOX_STATE_STOPPED
	return connect.NewResponse(&computev1.StopSandboxResponse{Sandbox: sb}), nil
}

func (f *fakeComputeHandler) DeleteSandbox(_ context.Context, req *connect.Request[computev1.DeleteSandboxRequest]) (*connect.Response[computev1.DeleteSandboxResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastDeleteReq = req.Msg
	delete(f.sandboxes, req.Msg.GetSandboxId())
	return connect.NewResponse(&computev1.DeleteSandboxResponse{}), nil
}

func (f *fakeComputeHandler) ExecSandbox(_ context.Context, req *connect.Request[computev1.ExecSandboxRequest], stream *connect.ServerStream[computev1.ExecSandboxResponse]) error {
	f.mu.Lock()
	f.lastExecReq = req.Msg
	cmd := req.Msg.GetCommand()
	stdout := append([]byte(nil), f.execStdout...)
	stderr := append([]byte(nil), f.execStderr...)
	exitCode := f.execExitCode
	snapID := f.execSnapshotID

	if len(cmd) == 3 && cmd[0] == "cat" && cmd[1] == "--" {
		data, exists := f.files[cmd[2]]
		if exists {
			stdout = append([]byte(nil), data...)
			stderr = nil
			exitCode = 0
		} else {
			stdout = nil
			stderr = []byte("cat: no such file")
			exitCode = 1
		}
	} else if len(cmd) == 5 && cmd[0] == "sh" && cmd[1] == "-c" && cmd[3] == "--" {
		f.files[cmd[4]] = append([]byte(nil), req.Msg.GetStdin()...)
		stdout = nil
		stderr = nil
		exitCode = 0
	}
	f.mu.Unlock()

	if err := stream.Send(&computev1.ExecSandboxResponse{
		Event: &computev1.ExecSandboxResponse_Started{
			Started: &computev1.ExecStarted{
				ProcId:     "proc-1",
				Pid:        42,
				SnapshotId: snapID,
			},
		},
	}); err != nil {
		return err
	}
	if len(stdout) > 0 {
		if err := stream.Send(&computev1.ExecSandboxResponse{
			Event: &computev1.ExecSandboxResponse_Stdout{Stdout: stdout},
		}); err != nil {
			return err
		}
	}
	if len(stderr) > 0 {
		if err := stream.Send(&computev1.ExecSandboxResponse{
			Event: &computev1.ExecSandboxResponse_Stderr{Stderr: stderr},
		}); err != nil {
			return err
		}
	}
	return stream.Send(&computev1.ExecSandboxResponse{
		Event: &computev1.ExecSandboxResponse_Exit{
			Exit: &computev1.ProcessExit{
				ProcId:   "proc-1",
				Pid:      42,
				ExitCode: exitCode,
				Exited:   true,
			},
		},
	})
}

func (f *fakeComputeHandler) ForkSandbox(_ context.Context, req *connect.Request[computev1.ForkSandboxRequest]) (*connect.Response[computev1.ForkSandboxResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastForkReq = req.Msg
	created := make([]*computev1.Sandbox, 0, req.Msg.GetCount())
	prefix := req.Msg.GetPrefix()
	if prefix == "" {
		prefix = "fork"
	}
	for i := uint32(1); i <= req.Msg.GetCount(); i++ {
		sb := &computev1.Sandbox{
			SandboxId:       prefix + "-" + string(rune('0'+i)),
			State:           computev1.SandboxState_SANDBOX_STATE_RUNNING,
			ParentSandboxId: req.Msg.GetSourceSandboxId(),
		}
		created = append(created, sb)
	}
	return connect.NewResponse(&computev1.ForkSandboxResponse{
		SnapshotId: "snap-fork-base",
		Sandboxes:  created,
	}), nil
}

func (f *fakeComputeHandler) CheckpointSandbox(_ context.Context, req *connect.Request[computev1.CheckpointSandboxRequest]) (*connect.Response[computev1.CheckpointSandboxResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastCheckptReq = req.Msg
	snap := &computev1.Snapshot{
		SnapshotId:        "snap-new",
		SandboxId:         req.Msg.GetSandboxId(),
		Kind:              "checkpoint",
		State:             "ready",
		WorkspaceCommitId: "33333333-3333-7333-8333-333333333333",
	}
	f.snapshots[snap.GetSnapshotId()] = snap
	return connect.NewResponse(&computev1.CheckpointSandboxResponse{Snapshot: snap}), nil
}

func (f *fakeComputeHandler) ListSnapshots(_ context.Context, _ *connect.Request[computev1.ListSnapshotsRequest]) (*connect.Response[computev1.ListSnapshotsResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	snaps := make([]*computev1.Snapshot, 0, len(f.snapshots))
	for _, s := range f.snapshots {
		snaps = append(snaps, s)
	}
	return connect.NewResponse(&computev1.ListSnapshotsResponse{Snapshots: snaps}), nil
}

func (f *fakeComputeHandler) MergeSandbox(_ context.Context, req *connect.Request[computev1.MergeSandboxRequest]) (*connect.Response[computev1.MergeSandboxResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastMergeReq = req.Msg
	return connect.NewResponse(&computev1.MergeSandboxResponse{
		CommitId:      "44444444-4444-7444-8444-444444444444",
		Added:         1,
		Modified:      2,
		StrippedCount: 1,
		TargetRebound: true,
	}), nil
}

func (f *fakeComputeHandler) RewindSandbox(_ context.Context, req *connect.Request[computev1.RewindSandboxRequest]) (*connect.Response[computev1.RewindSandboxResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastRewindReq = req.Msg
	modeUsed := "fs"
	restarted := false
	if req.Msg.GetMode() == "vm" {
		modeUsed = "vm"
		restarted = true
	}
	return connect.NewResponse(&computev1.RewindSandboxResponse{
		ModeUsed:    modeUsed,
		VmRestarted: restarted,
		Sandbox:     f.sandboxes[req.Msg.GetSandboxId()],
	}), nil
}

func (f *fakeComputeHandler) HibernateSandbox(_ context.Context, req *connect.Request[computev1.HibernateSandboxRequest]) (*connect.Response[computev1.HibernateSandboxResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sb := f.sandboxes[req.Msg.GetSandboxId()]
	sb.State = computev1.SandboxState_SANDBOX_STATE_HIBERNATED
	sb.HibernateSnapshotId = "snap-hib-1"
	return connect.NewResponse(&computev1.HibernateSandboxResponse{
		Sandbox: sb,
		Snapshot: &computev1.Snapshot{
			SnapshotId: "snap-hib-1",
			SandboxId:  sb.GetSandboxId(),
			Kind:       "hibernate",
			State:      "ready",
		},
	}), nil
}

func (f *fakeComputeHandler) WakeSandbox(_ context.Context, req *connect.Request[computev1.WakeSandboxRequest]) (*connect.Response[computev1.WakeSandboxResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sb := f.sandboxes[req.Msg.GetSandboxId()]
	sb.State = computev1.SandboxState_SANDBOX_STATE_RUNNING
	return connect.NewResponse(&computev1.WakeSandboxResponse{Sandbox: sb}), nil
}

type fakeStorageHandler struct {
	storagev1connect.UnimplementedStorageServiceHandler

	mu              sync.Mutex
	lastDiffBranch  *storagev1.DiffBranchesRequest
	lastDiffCommits *storagev1.DiffCommitsRequest
	lastDiffWork    *storagev1.DiffWorkRequest
}

func (f *fakeStorageHandler) DiffBranches(_ context.Context, req *connect.Request[storagev1.DiffBranchesRequest]) (*connect.Response[storagev1.DiffResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastDiffBranch = req.Msg
	return connect.NewResponse(&storagev1.DiffResponse{
		BaseCommitId:   "22222222-2222-7222-8222-222222222222",
		TargetCommitId: "22222222-2222-7222-8222-222222222222",
		SourceCommitId: "33333333-3333-7333-8333-333333333333",
		Summary: &storagev1.DiffSummary{
			Modified: 1,
		},
		Entries: []*storagev1.DiffEntry{
			{
				Path: []byte("/app/main.go"),
				Kind: storagev1.DiffKind_DIFF_KIND_MODIFIED,
				Target: &storagev1.DiffNodeSummary{
					Ino:  10,
					Mode: 0o100644,
					Size: 12,
				},
				Source: &storagev1.DiffNodeSummary{
					Ino:  10,
					Mode: 0o100644,
					Size: 12,
				},
			},
		},
	}), nil
}

func (f *fakeStorageHandler) DiffCommits(_ context.Context, req *connect.Request[storagev1.DiffCommitsRequest]) (*connect.Response[storagev1.DiffResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastDiffCommits = req.Msg
	return connect.NewResponse(&storagev1.DiffResponse{
		BaseCommitId:   req.Msg.GetBaseCommitId(),
		SourceCommitId: req.Msg.GetSourceCommitId(),
		Summary:        &storagev1.DiffSummary{Added: 1},
		Entries: []*storagev1.DiffEntry{
			{
				Path: []byte("/README.md"),
				Kind: storagev1.DiffKind_DIFF_KIND_ADDED,
				Source: &storagev1.DiffNodeSummary{
					Ino:  20,
					Mode: 0o100644,
					Size: 6,
				},
			},
		},
	}), nil
}

func (f *fakeStorageHandler) DiffWork(_ context.Context, req *connect.Request[storagev1.DiffWorkRequest]) (*connect.Response[storagev1.DiffResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastDiffWork = req.Msg
	return connect.NewResponse(&storagev1.DiffResponse{
		BaseCommitId: "22222222-2222-7222-8222-222222222222",
		Summary:      &storagev1.DiffSummary{Modified: 1},
		Entries: []*storagev1.DiffEntry{
			{
				Path:   []byte("/app/main.go"),
				Kind:   storagev1.DiffKind_DIFF_KIND_MODIFIED,
				Base:   &storagev1.DiffNodeSummary{Ino: 10, Mode: 0o100644, Size: 12},
				Source: &storagev1.DiffNodeSummary{Ino: 10, Mode: 0o100644, Size: 12},
			},
		},
	}), nil
}

func (f *fakeStorageHandler) ReadCommitNode(_ context.Context, req *connect.Request[storagev1.ReadCommitNodeRequest]) (*connect.Response[storagev1.ReadCommitNodeResponse], error) {
	switch req.Msg.GetCommitId() {
	case "22222222-2222-7222-8222-222222222222":
		return connect.NewResponse(&storagev1.ReadCommitNodeResponse{
			Mode:     0o100644,
			FileSize: 12,
			Data:     []byte("line1\nold\n"),
			Eof:      true,
		}), nil
	default:
		return connect.NewResponse(&storagev1.ReadCommitNodeResponse{
			Mode:     0o100644,
			FileSize: 12,
			Data:     []byte("line1\nnew\n"),
			Eof:      true,
		}), nil
	}
}

func (f *fakeStorageHandler) ReadBranchNode(_ context.Context, _ *connect.Request[storagev1.ReadBranchNodeRequest]) (*connect.Response[storagev1.ReadBranchNodeResponse], error) {
	return connect.NewResponse(&storagev1.ReadBranchNodeResponse{
		Mode:     0o100644,
		FileSize: 13,
		Data:     []byte("line1\nwork\n"),
		Eof:      true,
	}), nil
}

type errString string

func (e errString) Error() string { return string(e) }

type toolCallResultPayload struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	IsError bool `json:"isError"`
}

func callMCPTool(t *testing.T, srv *mcp.Server, name string, args map[string]any) toolCallResultPayload {
	t.Helper()
	reqObj := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      name,
			"arguments": args,
		},
	}
	raw, err := json.Marshal(reqObj)
	require.NoError(t, err)

	var out bytes.Buffer
	err = srv.ServeStdio(context.Background(), strings.NewReader(string(raw)+"\n"), &out)
	require.NoError(t, err)

	var env rpcEnvelope
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(out.Bytes()), &env))
	require.Nil(t, env.Error, "unexpected JSON-RPC error: %+v", env.Error)

	var res toolCallResultPayload
	require.NoError(t, json.Unmarshal(env.Result, &res))
	require.NotEmpty(t, res.Content)
	require.Equal(t, "text", res.Content[0].Type)
	return res
}

func newTestMCPServer(t *testing.T) (*mcp.Server, *fakeComputeHandler, *fakeStorageHandler) {
	t.Helper()
	comp := newFakeComputeHandler()
	stor := &fakeStorageHandler{}
	mux := http.NewServeMux()
	cPath, cHandler := computev1connect.NewComputeServiceHandler(comp)
	mux.Handle(cPath, cHandler)
	sPath, sHandler := storagev1connect.NewStorageServiceHandler(stor)
	mux.Handle(sPath, sHandler)

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	srv := mcp.NewServer(mcp.Config{
		Compute: computev1connect.NewComputeServiceClient(ts.Client(), ts.URL),
		Storage: storagev1connect.NewStorageServiceClient(ts.Client(), ts.URL),
	})
	return srv, comp, stor
}

func TestC10Slice2Step76_All15ToolsDispatchAndRPCErrorHandling(t *testing.T) {
	srv, comp, stor := newTestMCPServer(t)

	createRes := callMCPTool(t, srv, "sandbox_create", map[string]any{
		"sandbox_id":   "sb-created",
		"vcpus":        2,
		"mem_mib":      512,
		"network_mode": "egress",
		"secret_names": []string{"OPENAI_API_KEY"},
		"mitm_enabled": true,
	})
	require.False(t, createRes.IsError, createRes.Content[0].Text)
	require.Equal(t, "sb-created", comp.lastCreateReq.GetSandboxId())
	require.Equal(t, uint32(2), comp.lastCreateReq.GetVcpus())
	require.Equal(t, uint32(512), comp.lastCreateReq.GetMemSizeMib())
	require.Equal(t, computev1.NetworkMode_NETWORK_MODE_EGRESS, comp.lastCreateReq.GetNetworkMode())
	require.Equal(t, []string{"OPENAI_API_KEY"}, comp.lastCreateReq.GetSecretNames())
	require.True(t, comp.lastCreateReq.GetMitmEnabled())

	getRes := callMCPTool(t, srv, "sandbox_get", map[string]any{"sandbox_id": "sb-created"})
	require.False(t, getRes.IsError)
	require.Contains(t, getRes.Content[0].Text, `"sandbox_id":"sb-created"`)

	listRes := callMCPTool(t, srv, "sandbox_list", map[string]any{"include_all": true})
	require.False(t, listRes.IsError)
	require.True(t, comp.lastListReq.GetIncludeAll())
	require.Contains(t, listRes.Content[0].Text, `"sb-created"`)

	stopRes := callMCPTool(t, srv, "sandbox_stop", map[string]any{"sandbox_id": "sb-created"})
	require.False(t, stopRes.IsError)
	require.Contains(t, stopRes.Content[0].Text, `"state":"stopped"`)

	delRes := callMCPTool(t, srv, "sandbox_delete", map[string]any{"sandbox_id": "sb-created", "force_delete_disks": true})
	require.False(t, delRes.IsError)
	require.True(t, comp.lastDeleteReq.GetForceDeleteDisks())

	comp.mu.Lock()
	comp.execStdout = []byte("hello world\n")
	comp.execStderr = []byte("warn\n")
	comp.execExitCode = 7
	comp.execSnapshotID = "snap-auto-1"
	comp.mu.Unlock()

	execRes := callMCPTool(t, srv, "exec", map[string]any{
		"sandbox_id": "sb-main",
		"command":    []string{"echo", "hello"},
		"work_dir":   "/workspace",
		"env":        []string{"FOO=bar"},
		"stdin":      "input-bytes",
	})
	require.False(t, execRes.IsError)
	var execPayload struct {
		Stdout     string `json:"stdout"`
		Stderr     string `json:"stderr"`
		ExitCode   int32  `json:"exit_code"`
		SnapshotID string `json:"snapshot_id"`
	}
	require.NoError(t, json.Unmarshal([]byte(execRes.Content[0].Text), &execPayload))
	require.Equal(t, "hello world\n", execPayload.Stdout)
	require.Equal(t, "warn\n", execPayload.Stderr)
	require.Equal(t, int32(7), execPayload.ExitCode)
	require.Equal(t, "snap-auto-1", execPayload.SnapshotID)
	require.Equal(t, []byte("input-bytes"), comp.lastExecReq.GetStdin())

	forkRes := callMCPTool(t, srv, "fork_many", map[string]any{
		"sandbox_id": "sb-main",
		"count":      3,
		"prefix":     "worker",
	})
	require.False(t, forkRes.IsError)
	require.Equal(t, "sb-main", comp.lastForkReq.GetSourceSandboxId())
	require.Equal(t, uint32(3), comp.lastForkReq.GetCount())
	require.Equal(t, "worker", comp.lastForkReq.GetPrefix())
	require.Contains(t, forkRes.Content[0].Text, `"snap-fork-base"`)

	ckptRes := callMCPTool(t, srv, "checkpoint", map[string]any{
		"sandbox_id": "sb-main",
		"message":    "before refactor",
	})
	require.False(t, ckptRes.IsError)
	require.Equal(t, "before refactor", comp.lastCheckptReq.GetLabel())
	require.Contains(t, ckptRes.Content[0].Text, `"snapshot_id":"snap-new"`)

	diffRes := callMCPTool(t, srv, "diff", map[string]any{
		"sandbox_id":        "sb-feat",
		"target_sandbox_id": "sb-main",
		"patch":             true,
	})
	require.False(t, diffRes.IsError, diffRes.Content[0].Text)
	require.NotNil(t, stor.lastDiffBranch)
	require.Equal(t, "main", stor.lastDiffBranch.GetTargetBranch())
	require.Equal(t, "feat-branch", stor.lastDiffBranch.GetSourceBranch())
	require.Contains(t, diffRes.Content[0].Text, `--- a/app/main.go`)
	require.Contains(t, diffRes.Content[0].Text, `-old`)
	require.Contains(t, diffRes.Content[0].Text, `+new`)

	diffCommitsRes := callMCPTool(t, srv, "diff", map[string]any{
		"disk_id":  "11111111-1111-7111-8111-111111111111",
		"from_ref": "22222222-2222-7222-8222-222222222222",
		"to_ref":   "33333333-3333-7333-8333-333333333333",
		"patch":    true,
	})
	require.False(t, diffCommitsRes.IsError, diffCommitsRes.Content[0].Text)
	require.NotNil(t, stor.lastDiffCommits)
	require.Contains(t, diffCommitsRes.Content[0].Text, `README.md`)

	mergeRes := callMCPTool(t, srv, "merge", map[string]any{
		"source_sandbox_id": "sb-feat",
		"target_sandbox_id": "sb-main",
		"strip_priv_bits":   true,
	})
	require.False(t, mergeRes.IsError)
	require.Equal(t, "sb-feat", comp.lastMergeReq.GetSourceSandboxId())
	require.Equal(t, "sb-main", comp.lastMergeReq.GetTargetSandboxId())
	require.True(t, comp.lastMergeReq.GetStripPrivBits())

	rewindRes := callMCPTool(t, srv, "rewind", map[string]any{
		"sandbox_id":       "sb-main",
		"snapshot_id":      "snap-1",
		"force_vm_restore": true,
	})
	require.False(t, rewindRes.IsError)
	require.Equal(t, "snap-1", comp.lastRewindReq.GetTargetSnapshotId())
	require.Equal(t, "vm", comp.lastRewindReq.GetMode())
	require.True(t, comp.lastRewindReq.GetAllowVmRestart())

	hibRes := callMCPTool(t, srv, "hibernate", map[string]any{"sandbox_id": "sb-main"})
	require.False(t, hibRes.IsError)
	require.Contains(t, hibRes.Content[0].Text, `"hibernated"`)

	wakeRes := callMCPTool(t, srv, "wake", map[string]any{"sandbox_id": "sb-main"})
	require.False(t, wakeRes.IsError)
	require.Contains(t, wakeRes.Content[0].Text, `"running"`)

	trickyContent := "hello $(rm -rf /) `whoami` 'single' \"double\"\n"
	writeRes := callMCPTool(t, srv, "write_file", map[string]any{
		"sandbox_id": "sb-main",
		"path":       "/workspace/sub/tricky file.txt",
		"content":    trickyContent,
	})
	require.False(t, writeRes.IsError, writeRes.Content[0].Text)
	require.Equal(t, []string{"sh", "-c", `mkdir -p "$(dirname "$1")" && cat > "$1"`, "--", "/workspace/sub/tricky file.txt"}, comp.lastExecReq.GetCommand())
	require.Equal(t, []byte(trickyContent), comp.lastExecReq.GetStdin())

	readRes := callMCPTool(t, srv, "read_file", map[string]any{
		"sandbox_id": "sb-main",
		"path":       "/workspace/sub/tricky file.txt",
	})
	require.False(t, readRes.IsError, readRes.Content[0].Text)
	var readPayload struct {
		Path    string `json:"path"`
		Content string `json:"content"`
	}
	require.NoError(t, json.Unmarshal([]byte(readRes.Content[0].Text), &readPayload))
	require.Equal(t, "/workspace/sub/tricky file.txt", readPayload.Path)
	require.Equal(t, trickyContent, readPayload.Content)

	nulReadRes := callMCPTool(t, srv, "read_file", map[string]any{
		"sandbox_id": "sb-main",
		"path":       "/workspace/bad\x00path",
	})
	require.True(t, nulReadRes.IsError)
	require.Contains(t, nulReadRes.Content[0].Text, "NUL")

	rpcErrRes := callMCPTool(t, srv, "sandbox_get", map[string]any{"sandbox_id": "does-not-exist"})
	require.True(t, rpcErrRes.IsError)
	require.Contains(t, rpcErrRes.Content[0].Text, "not found")

	autoIDRes := callMCPTool(t, srv, "sandbox_create", map[string]any{})
	require.False(t, autoIDRes.IsError, autoIDRes.Content[0].Text)
	require.True(t, strings.HasPrefix(comp.lastCreateReq.GetSandboxId(), "sb-"))

	forkSnapRes := callMCPTool(t, srv, "fork_many", map[string]any{
		"snapshot_id": "snap-1",
		"count":       2,
	})
	require.False(t, forkSnapRes.IsError, forkSnapRes.Content[0].Text)
	require.Equal(t, "snap-1", comp.lastForkReq.GetFromSnapshotId())

	badCountRes := callMCPTool(t, srv, "fork_many", map[string]any{
		"sandbox_id": "sb-main",
		"count":      33,
	})
	require.True(t, badCountRes.IsError)

	diffWorkRes := callMCPTool(t, srv, "diff", map[string]any{
		"sandbox_id": "sb-main",
		"patch":      true,
	})
	require.False(t, diffWorkRes.IsError, diffWorkRes.Content[0].Text)
	require.NotNil(t, stor.lastDiffWork)
	require.Contains(t, diffWorkRes.Content[0].Text, `+work`)

	rewindCommitRes := callMCPTool(t, srv, "rewind", map[string]any{
		"sandbox_id": "sb-main",
		"target_ref": "22222222-2222-7222-8222-222222222222",
	})
	require.False(t, rewindCommitRes.IsError, rewindCommitRes.Content[0].Text)
	require.Equal(t, "22222222-2222-7222-8222-222222222222", comp.lastRewindReq.GetTargetWorkspaceCommitId())

	missingFileRes := callMCPTool(t, srv, "read_file", map[string]any{
		"sandbox_id": "sb-main",
		"path":       "/workspace/missing.txt",
	})
	require.True(t, missingFileRes.IsError)
	require.Contains(t, missingFileRes.Content[0].Text, "no such file")

	emptyWriteRes := callMCPTool(t, srv, "write_file", map[string]any{
		"sandbox_id": "sb-main",
		"path":       "/workspace/empty.txt",
		"content":    "",
	})
	require.False(t, emptyWriteRes.IsError, emptyWriteRes.Content[0].Text)
	require.Empty(t, comp.lastExecReq.GetStdin())
}
