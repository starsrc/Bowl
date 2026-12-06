package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
)

func TestStep54_SandboxStateAndJSON_GivenHibernatedAndLineageFields_ThenRendersJSONAndHuman(t *testing.T) {
	svc := newStubComputeService()
	now := timestamppb.New(time.Date(2026, 12, 6, 12, 30, 0, 0, time.UTC))
	svc.sandboxes["sb-hib"] = &computev1.Sandbox{
		SandboxId:           "sb-hib",
		SandboxInstanceUid:  "44444444-4444-7444-8444-444444444444",
		State:               computev1.SandboxState_SANDBOX_STATE_HIBERNATED,
		RootfsDiskId:        "22222222-2222-7222-8222-222222222222",
		RootfsBranch:        "sb-hib",
		WorkspaceDiskId:     "33333333-3333-7333-8333-333333333333",
		WorkspaceBranch:     "sb-hib",
		HibernateSnapshotId: "snap-hib-01",
		SourceSnapshotId:    "snap-base-01",
		ParentSandboxId:     "sb-parent-01",
		CreatedAt:           now,
		UpdatedAt:           now,
	}
	endpoint := startStubComputeH2CServer(t, svc)

	var stdout, stderr bytes.Buffer
	code := Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "get", "sb-hib"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())

	var payload map[string]any
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
	require.Equal(t, "hibernated", payload["state"])
	require.Equal(t, "snap-hib-01", payload["hibernate_snapshot_id"])
	require.Equal(t, "snap-base-01", payload["source_snapshot_id"])
	require.Equal(t, "sb-parent-01", payload["parent_sandbox_id"])

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "get", "sb-hib"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Contains(t, stdout.String(), "hibernated")
	require.Contains(t, stdout.String(), "snap-hib-01")
	require.Contains(t, stdout.String(), "snap-base-01")
	require.Contains(t, stdout.String(), "sb-parent-01")
}

func TestStep54_MapComputeRPCError_GivenResourceSpecificNotFoundAndPreconditionOrAborted_ThenPreservesResourceAndActionableDetails(t *testing.T) {
	t.Run("snapshot not found is not mislabeled as sandbox not found", func(t *testing.T) {
		err := mapComputeRPCError(
			connect.NewError(connect.CodeNotFound, errors.New("snapshot not found: snap-missing")),
			"rewind sandbox failed",
			"sb-1",
		)
		require.Equal(t, 1, err.code)
		require.Contains(t, err.Error(), "snapshot not found: snap-missing")
		require.NotContains(t, err.Error(), `sandbox "sb-1" not found`)
	})

	t.Run("process not found is not mislabeled as sandbox not found", func(t *testing.T) {
		err := mapComputeRPCError(
			connect.NewError(connect.CodeNotFound, errors.New(`process "proc-9" not found`)),
			"stream sandbox process logs failed",
			"sb-1",
		)
		require.Equal(t, 1, err.code)
		require.Contains(t, err.Error(), `process "proc-9" not found`)
		require.NotContains(t, err.Error(), `sandbox "sb-1" not found`)
	})

	t.Run("disk or branch not found is not mislabeled as sandbox not found", func(t *testing.T) {
		err := mapComputeRPCError(
			connect.NewError(connect.CodeNotFound, errors.New("disk or branch not found: branch feat missing")),
			"merge sandbox failed",
			"sb-1",
		)
		require.Equal(t, 1, err.code)
		require.Contains(t, err.Error(), "disk or branch not found")
		require.NotContains(t, err.Error(), `sandbox "sb-1" not found`)
	})

	t.Run("failed precondition snapshot blockers preserve all blocker IDs", func(t *testing.T) {
		err := mapComputeRPCError(
			connect.NewError(
				connect.CodeFailedPrecondition,
				errors.New("snapshot snap-base cannot be deleted (child_snapshots=[snap-c1], hibernated_sandboxes=[sb-hib], active_leases=[lease-7])"),
			),
			"delete snapshot failed",
			"",
		)
		require.Equal(t, 1, err.code)
		require.Contains(t, err.Error(), "child_snapshots=[snap-c1]")
		require.Contains(t, err.Error(), "hibernated_sandboxes=[sb-hib]")
		require.Contains(t, err.Error(), "active_leases=[lease-7]")
	})

	t.Run("failed precondition rewind restart surfaces conflicting inodes and CLI flag hint", func(t *testing.T) {
		err := mapComputeRPCError(
			connect.NewError(
				connect.CodeFailedPrecondition,
				errors.New("sandbox sb-1 rewind requires VM restart (open_file_conflict, conflicting_inodes=[42,99]); pass allow_vm_restart=true or mode=vm"),
			),
			"rewind sandbox failed",
			"sb-1",
		)
		require.Equal(t, 1, err.code)
		require.Contains(t, err.Error(), "conflicting_inodes=[42,99]")
		require.Contains(t, err.Error(), "--allow-vm-restart")
	})

	t.Run("failed precondition hibernated sandbox includes wake hint", func(t *testing.T) {
		err := mapComputeRPCError(
			connect.NewError(
				connect.CodeFailedPrecondition,
				errors.New("sandbox is hibernated and was not woken: sb-hib"),
			),
			"exec sandbox failed",
			"sb-hib",
		)
		require.Equal(t, 1, err.code)
		require.Contains(t, err.Error(), "bowl sandbox wake sb-hib")
	})

	t.Run("aborted merge conflict surfaces conflict details and resolution flag hint", func(t *testing.T) {
		err := mapComputeRPCError(
			connect.NewError(
				connect.CodeAborted,
				errors.New("merge conflict (2 conflicts): /a.txt(CONTENT), /b.txt(ADD_ADD)"),
			),
			"merge sandbox failed",
			"sb-target",
		)
		require.Equal(t, 1, err.code)
		require.Contains(t, err.Error(), "/a.txt(CONTENT)")
		require.Contains(t, err.Error(), "--strategy")
		require.Contains(t, err.Error(), "--resolve")
	})
}

func TestStep54_SandboxExecAutoCheckpoint_GivenFlagsAndSnapshotID_ThenForwardsFlagsAndReportsSnapshotID(t *testing.T) {
	svc := newStubComputeService()
	svc.execStartedSnapshotID = "snap-auto-77"
	svc.execStdout = []byte("cmd-output\n")
	svc.execExit = &computev1.ProcessExit{ProcId: "p-ac", Pid: 505, ExitCode: 0, Exited: true}
	endpoint := startStubComputeH2CServer(t, svc)

	t.Run("foreground JSON includes snapshot_id and forwards flags", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"--json",
			"sandbox", "exec", "sb-1",
			"--auto-checkpoint",
			"--auto-checkpoint-mode", "full_vm",
			"--", "echo", "hi",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Empty(t, stderr.String())
		require.True(t, svc.lastExecReq.GetAutoCheckpoint())
		require.Equal(t, "full_vm", svc.lastExecReq.GetAutoCheckpointMode())

		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		require.Equal(t, "snap-auto-77", payload["snapshot_id"])
		require.Equal(t, "cmd-output\n", payload["stdout"])
	})

	t.Run("foreground human writes snapshot_id to stderr without corrupting stdout", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "exec", "sb-1",
			"--auto-checkpoint",
			"--auto-checkpoint-mode", "workspace",
			"--", "echo", "hi",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "cmd-output\n", stdout.String())
		require.Contains(t, stderr.String(), "snap-auto-77")
		require.True(t, svc.lastExecReq.GetAutoCheckpoint())
		require.Equal(t, "workspace", svc.lastExecReq.GetAutoCheckpointMode())
	})

	t.Run("background JSON and human include snapshot_id", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"--json",
			"sandbox", "exec", "sb-1",
			"--bg",
			"--auto-checkpoint",
			"--", "sleep", "5",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		require.Equal(t, "snap-auto-77", payload["snapshot_id"])

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "exec", "sb-1",
			"--bg",
			"--auto-checkpoint",
			"--", "sleep", "5",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Contains(t, stdout.String(), "snap-auto-77")
	})

	t.Run("invalid auto-checkpoint-mode fails with exit 2", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "exec", "sb-1",
			"--auto-checkpoint",
			"--auto-checkpoint-mode", "bogus",
			"--", "echo", "hi",
		}, &stdout, &stderr)
		require.Equal(t, 2, code)
		require.Contains(t, stderr.String(), "--auto-checkpoint-mode")
	})
}

func TestStep54_SandboxC7Snapshots_GivenCheckpointListAndRemove_ThenMapsFlagsAndOutputsHumanAndJSON(t *testing.T) {
	svc := newStubComputeService()
	now := timestamppb.New(time.Date(2026, 12, 6, 13, 0, 0, 0, time.UTC))
	svc.snapshots = []*computev1.Snapshot{
		{
			SnapshotId:       "snap-1",
			ParentSnapshotId: "snap-0",
			SandboxId:        "sb-1",
			Kind:             "checkpoint",
			MemMode:          "diff",
			State:            "ready",
			ChildRefCount:    2,
			CreatedAt:        now,
			UpdatedAt:        now,
		},
	}
	endpoint := startStubComputeH2CServer(t, svc)

	t.Run("checkpoint JSON and human", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"--json",
			"sandbox", "checkpoint", "sb-1",
			"--label", "before-migration",
			"--mem-mode", "diff",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "sb-1", svc.lastCheckpointReq.GetSandboxId())
		require.Equal(t, "before-migration", svc.lastCheckpointReq.GetLabel())
		require.Equal(t, "diff", svc.lastCheckpointReq.GetMemMode())

		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		require.Equal(t, "snap-ckpt-1", payload["snapshot_id"])
		require.Equal(t, "checkpoint", payload["kind"])

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "checkpoint", "sb-1"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Contains(t, stdout.String(), "snap-ckpt-1")
	})

	t.Run("checkpoint invalid mem-mode returns exit 2", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{"--endpoint", endpoint, "sandbox", "checkpoint", "sb-1", "--mem-mode", "invalid"}, &stdout, &stderr)
		require.Equal(t, 2, code)
		require.Contains(t, stderr.String(), "--mem-mode")
	})

	t.Run("snapshots filters JSON and human", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"--json",
			"sandbox", "snapshots",
			"--sandbox", "sb-1",
			"--parent", "snap-0",
			"--state", "ready",
			"--kind", "checkpoint",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "sb-1", svc.lastListSnapsReq.GetSandboxId())
		require.Equal(t, "snap-0", svc.lastListSnapsReq.GetParentSnapshotId())
		require.Equal(t, "ready", svc.lastListSnapsReq.GetState())
		require.Equal(t, "checkpoint", svc.lastListSnapsReq.GetKind())

		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		snaps, ok := payload["snapshots"].([]any)
		require.True(t, ok)
		require.Len(t, snaps, 1)

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "snapshots"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Contains(t, stdout.String(), "snap-1")
		require.Contains(t, stdout.String(), "diff")
	})

	t.Run("snapshot-rm JSON human validation and blocker error", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "snapshot-rm", "snap-1"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "snap-1", svc.lastDeleteSnapReq.GetSnapshotId())
		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		require.Equal(t, "snap-1", payload["snapshot_id"])
		require.Equal(t, true, payload["deleted"])

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "snapshot-rm", "snap-1"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Contains(t, stdout.String(), "Removed snapshot snap-1")

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "snapshot-rm", "../escape"}, &stdout, &stderr)
		require.Equal(t, 2, code)

		svc.deleteSnapErr = connect.NewError(connect.CodeFailedPrecondition, errors.New("snapshot snap-1 cannot be deleted (child_snapshots=[snap-child])"))
		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "snapshot-rm", "snap-1"}, &stdout, &stderr)
		require.Equal(t, 1, code)
		require.Contains(t, stderr.String(), "child_snapshots=[snap-child]")
		svc.deleteSnapErr = nil
	})
}

func TestStep54_SandboxC7ForkAndForkMany_GivenSingleBatchAndFromSnapshot_ThenCallsUnifiedForkRPC(t *testing.T) {
	svc := newStubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	t.Run("fork single --as JSON and human", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"--json",
			"sandbox", "fork", "sb-1",
			"--as", "sb-child-1",
			"--from-snapshot", "snap-base",
			"--label", "try-1",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "sb-1", svc.lastForkReq.GetSourceSandboxId())
		require.Equal(t, []string{"sb-child-1"}, svc.lastForkReq.GetTargetSandboxIds())
		require.Equal(t, "snap-base", svc.lastForkReq.GetFromSnapshotId())
		require.Equal(t, "try-1", svc.lastForkReq.GetLabel())

		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		require.Equal(t, "snap-fork-1", payload["snapshot_id"])
		sbs, ok := payload["sandboxes"].([]any)
		require.True(t, ok)
		require.Len(t, sbs, 1)

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "fork", "sb-1", "--as", "sb-child-1"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Contains(t, stdout.String(), "snap-fork-1")
		require.Contains(t, stdout.String(), "sb-child-1")
	})

	t.Run("fork with --count and --prefix", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "fork", "sb-1",
			"--count", "2",
			"--prefix", "worker-",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, uint32(2), svc.lastForkReq.GetCount())
		require.Equal(t, "worker-", svc.lastForkReq.GetPrefix())
		require.Contains(t, stdout.String(), "worker-1")
		require.Contains(t, stdout.String(), "worker-2")
	})

	t.Run("fork-many with --targets and --from-snapshot without source positional", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"--json",
			"sandbox", "fork-many",
			"--from-snapshot", "snap-ready",
			"--targets", "agent-a,agent-b",
			"--label", "swarm-run",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Empty(t, svc.lastForkReq.GetSourceSandboxId())
		require.Equal(t, "snap-ready", svc.lastForkReq.GetFromSnapshotId())
		require.Equal(t, []string{"agent-a", "agent-b"}, svc.lastForkReq.GetTargetSandboxIds())
		require.Equal(t, "swarm-run", svc.lastForkReq.GetLabel())

		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		sbs, ok := payload["sandboxes"].([]any)
		require.True(t, ok)
		require.Len(t, sbs, 2)
	})

	t.Run("fork validation errors return exit 2", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{"--endpoint", endpoint, "sandbox", "fork", "sb-1"}, &stdout, &stderr)
		require.Equal(t, 2, code)

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "fork", "sb-1", "--as", "c1", "--count", "2"}, &stdout, &stderr)
		require.Equal(t, 2, code)

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "fork-many", "sb-1", "--count", "3", "--targets", "a,b"}, &stdout, &stderr)
		require.Equal(t, 2, code)
	})
}

func TestStep54_SandboxC7RewindMergeHibernateWake_ThenMapsFlagsDefaultsAndOutputs(t *testing.T) {
	svc := newStubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	t.Run("rewind snapshot and workspace-commit JSON and human", func(t *testing.T) {
		commitID := "55555555-5555-7555-8555-555555555555"
		svc.rewindResp = &computev1.RewindSandboxResponse{
			ModeUsed:    "vm",
			VmRestarted: true,
			Sandbox: &computev1.Sandbox{
				SandboxId: "sb-1",
				State:     computev1.SandboxState_SANDBOX_STATE_RUNNING,
				VmPid:     6543,
			},
		}

		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"--json",
			"sandbox", "rewind", "sb-1",
			"--snapshot", "snap-1",
			"--workspace-commit", commitID,
			"--mode", "auto",
			"--allow-vm-restart",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "sb-1", svc.lastRewindReq.GetSandboxId())
		require.Equal(t, "snap-1", svc.lastRewindReq.GetTargetSnapshotId())
		require.Equal(t, commitID, svc.lastRewindReq.GetTargetWorkspaceCommitId())
		require.Equal(t, "auto", svc.lastRewindReq.GetMode())
		require.True(t, svc.lastRewindReq.GetAllowVmRestart())

		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		require.Equal(t, "vm", payload["mode_used"])
		require.Equal(t, true, payload["vm_restarted"])

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "rewind", "sb-1", "--snapshot", "snap-1"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Contains(t, stdout.String(), "vm")
		require.Contains(t, stdout.String(), "true")

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "rewind", "sb-1", "--workspace-commit", commitID, "--mode", "vm"}, &stdout, &stderr)
		require.Equal(t, 2, code)
		require.Contains(t, stderr.String(), "--snapshot")
	})

	t.Run("merge defaults strip_priv_bits=true and forwards strategy resolve dry-run auto-seal message", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"--json",
			"sandbox", "merge", "sb-child",
			"--into", "sb-main",
			"--strategy", "ours",
			"--resolve", "/app/a.txt=theirs",
			"--resolve", "/app/b.txt=ours",
			"--dry-run",
			"--auto-seal",
			"-m", "merge child changes",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "sb-child", svc.lastMergeReq.GetSourceSandboxId())
		require.Equal(t, "sb-main", svc.lastMergeReq.GetTargetSandboxId())
		require.NotNil(t, svc.lastMergeReq.StripPrivBits)
		require.True(t, svc.lastMergeReq.GetStripPrivBits(), "strip_priv_bits must default to true")
		require.Equal(t, "ours", svc.lastMergeReq.GetStrategy())
		require.Equal(t, map[string]string{"/app/a.txt": "theirs", "/app/b.txt": "ours"}, svc.lastMergeReq.GetResolve())
		require.True(t, svc.lastMergeReq.GetDryRun())
		require.True(t, svc.lastMergeReq.GetAutoSeal())
		require.Equal(t, "merge child changes", svc.lastMergeReq.GetMessage())

		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		require.Equal(t, "44444444-4444-7444-8444-444444444444", payload["commit_id"])
		require.InDelta(t, 2, payload["stripped_count"], 0)
		require.Equal(t, true, payload["target_rebound"])

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "merge", "sb-child",
			"--into", "sb-main",
			"--strip-priv-bits=false",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.NotNil(t, svc.lastMergeReq.StripPrivBits)
		require.False(t, svc.lastMergeReq.GetStripPrivBits())
		require.Contains(t, stdout.String(), "Merged successfully")
		require.Contains(t, stdout.String(), "44444444-4444-7444-8444-444444444444")

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "merge", "sb-same", "--into", "sb-same"}, &stdout, &stderr)
		require.Equal(t, 2, code)
	})

	t.Run("hibernate and wake JSON and human", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "hibernate", "sb-1"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "sb-1", svc.lastHibernateReq.GetSandboxId())
		var hibPayload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &hibPayload))
		sbMap, ok := hibPayload["sandbox"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "hibernated", sbMap["state"])
		snapMap, ok := hibPayload["snapshot"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "snap-hib-99", snapMap["snapshot_id"])

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "hibernate", "sb-1"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Contains(t, stdout.String(), "hibernated")
		require.Contains(t, stdout.String(), "snap-hib-99")

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "wake", "sb-1"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "sb-1", svc.lastWakeReq.GetSandboxId())
		var wakePayload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &wakePayload))
		require.Equal(t, "running", wakePayload["state"])
		require.InDelta(t, 8888, wakePayload["vm_pid"], 0)

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{"--endpoint", endpoint, "sandbox", "wake", "sb-1"}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Contains(t, stdout.String(), "running")
		require.Contains(t, stdout.String(), "8888")
	})
}

func startStubCombinedH2CServer(
	t *testing.T,
	computeSvc computev1connect.ComputeServiceHandler,
	storageSvc storagev1connect.StorageServiceHandler,
) string {
	t.Helper()
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	mux := http.NewServeMux()
	cPattern, cHandler := computev1connect.NewComputeServiceHandler(computeSvc)
	mux.Handle(cPattern, cHandler)
	sPattern, sHandler := storagev1connect.NewStorageServiceHandler(storageSvc)
	mux.Handle(sPattern, sHandler)

	ts := httptest.NewUnstartedServer(mux)
	ts.Config.Protocols = &protocols
	ts.Start()
	t.Cleanup(ts.Close)
	return ts.URL
}

func TestStep54_SandboxDiff_GivenRangeWorkAndFromSnapshotWithPatchAndAutoSeal_ThenReusesStorageDiffAndPatchHelpers(t *testing.T) {
	computeSvc := newStubComputeService()
	wsDiskID := testDiskID1
	computeSvc.sandboxes["sb-target"] = &computev1.Sandbox{
		SandboxId:       "sb-target",
		State:           computev1.SandboxState_SANDBOX_STATE_RUNNING,
		WorkspaceDiskId: wsDiskID,
		WorkspaceBranch: "main",
	}
	computeSvc.sandboxes["sb-source"] = &computev1.Sandbox{
		SandboxId:       "sb-source",
		State:           computev1.SandboxState_SANDBOX_STATE_RUNNING,
		WorkspaceDiskId: wsDiskID,
		WorkspaceBranch: "feat",
	}
	computeSvc.sandboxes["sb-other-disk"] = &computev1.Sandbox{
		SandboxId:       "sb-other-disk",
		State:           computev1.SandboxState_SANDBOX_STATE_RUNNING,
		WorkspaceDiskId: testDiskID2,
		WorkspaceBranch: "other",
	}

	storageSvc := newFakeStorage()
	storageSvc.seedDisk(wsDiskID, "ws-shared", 1<<30, 0)
	storageSvc.seedBranch(wsDiskID, "main", fakeCommitUUID(10), 0)
	storageSvc.seedBranch(wsDiskID, "feat", fakeCommitUUID(20), 0)

	endpoint := startStubCombinedH2CServer(t, computeSvc, storageSvc)

	t.Run("range diff with --patch --auto-seal --path --page-size --page-token reuses StorageService.DiffBranches and unified diff", func(t *testing.T) {
		storageSvc.seedCommitFile(wsDiskID, fakeCommitUUID(10), 100, 0o100644, []byte("line1\nold-val\n"))
		storageSvc.seedCommitFile(wsDiskID, fakeCommitUUID(20), 200, 0o100644, []byte("line1\nnew-val\n"))
		storageSvc.diffResponse = &storagev1.DiffResponse{
			BaseCommitId:   fakeCommitUUID(5),
			TargetCommitId: fakeCommitUUID(10),
			SourceCommitId: fakeCommitUUID(20),
			Summary:        &storagev1.DiffSummary{Modified: 1},
			Entries: []*storagev1.DiffEntry{
				{
					Path:   []byte("/src/app.txt"),
					Kind:   storagev1.DiffKind_DIFF_KIND_MODIFIED,
					Target: &storagev1.DiffNodeSummary{Ino: 100, Mode: 0o100644, Size: 14},
					Source: &storagev1.DiffNodeSummary{Ino: 200, Mode: 0o100644, Size: 14},
				},
			},
			NextPageToken: "tok-next",
		}
		computeSvc.checkpointCalls = 0

		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "diff", "sb-target..sb-source",
			"--patch",
			"--auto-seal",
			"--path", "/src",
			"--page-size", "25",
			"--page-token", "tok-1",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, 2, computeSvc.checkpointCalls, "--auto-seal must seal both running sandboxes")
		require.Equal(t, wsDiskID, storageSvc.lastDiffBranchesReq.GetDiskId())
		require.Equal(t, "main", storageSvc.lastDiffBranchesReq.GetTargetBranch())
		require.Equal(t, "feat", storageSvc.lastDiffBranchesReq.GetSourceBranch())
		require.Equal(t, []byte("/src"), storageSvc.lastDiffBranchesReq.GetPathPrefix())
		require.Equal(t, uint32(25), storageSvc.lastDiffBranchesReq.GetPageSize())
		require.Equal(t, "tok-1", storageSvc.lastDiffBranchesReq.GetPageToken())
		require.Contains(t, stdout.String(), "--- a/src/app.txt")
		require.Contains(t, stdout.String(), "+++ b/src/app.txt")
		require.Contains(t, stdout.String(), "-old-val")
		require.Contains(t, stdout.String(), "+new-val")
		require.Contains(t, stdout.String(), "tok-next")

		stdout.Reset()
		stderr.Reset()
		code = Execute([]string{
			"--endpoint", endpoint,
			"--json",
			"sandbox", "diff", "sb-target..sb-source",
			"--patch",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		require.Equal(t, "sb-target", payload["target_sandbox_id"])
		require.Equal(t, "sb-source", payload["source_sandbox_id"])
		require.Equal(t, wsDiskID, payload["disk_id"])
		entries, ok := payload["entries"].([]any)
		require.True(t, ok)
		require.Len(t, entries, 1)
		firstEntry, ok := entries[0].(map[string]any)
		require.True(t, ok)
		require.Contains(t, firstEntry["patch"], "+new-val")
	})

	t.Run("range diff rejects sandboxes with different workspace_disk_id", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "diff", "sb-target..sb-other-disk",
		}, &stdout, &stderr)
		require.Equal(t, 1, code)
		require.Contains(t, stderr.String(), "workspace disk")
	})

	t.Run("work mode diffs sandbox live working layer", func(t *testing.T) {
		storageSvc.seedCommitFile(wsDiskID, fakeCommitUUID(20), 300, 0o100644, []byte("before\n"))
		storageSvc.seedLiveFile(wsDiskID, "feat", 301, []byte("after\n"))
		storageSvc.diffResponse = &storagev1.DiffResponse{
			BaseCommitId: fakeCommitUUID(20),
			Summary:      &storagev1.DiffSummary{Modified: 1},
			Entries: []*storagev1.DiffEntry{
				{
					Path:   []byte("/dirty.txt"),
					Kind:   storagev1.DiffKind_DIFF_KIND_MODIFIED,
					Base:   &storagev1.DiffNodeSummary{Ino: 300, Mode: 0o100644, Size: 7},
					Source: &storagev1.DiffNodeSummary{Ino: 301, Mode: 0o100644, Size: 6},
				},
			},
		}

		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"sandbox", "diff", "sb-source",
			"--work",
			"--patch",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, "feat", storageSvc.lastDiffWorkReq.GetBranch())
		require.Contains(t, stdout.String(), "-before")
		require.Contains(t, stdout.String(), "+after")
	})

	t.Run("from-snapshot mode diffs snapshot workspace commit against sandbox commit", func(t *testing.T) {
		cSnap := fakeCommitUUID(10)
		cHead := fakeCommitUUID(20)
		computeSvc.snapshots = []*computev1.Snapshot{
			{
				SnapshotId:        "snap-diff-base",
				SandboxId:         "sb-source",
				WorkspaceDiskId:   wsDiskID,
				WorkspaceBranch:   "feat",
				WorkspaceCommitId: cSnap,
				State:             "ready",
			},
		}
		storageSvc.seedCommitFile(wsDiskID, cSnap, 400, 0o100644, []byte("snap-v1\n"))
		storageSvc.seedCommitFile(wsDiskID, cHead, 401, 0o100644, []byte("snap-v2\n"))
		storageSvc.diffResponse = &storagev1.DiffResponse{
			BaseCommitId:   cSnap,
			SourceCommitId: cHead,
			Summary:        &storagev1.DiffSummary{Modified: 1},
			Entries: []*storagev1.DiffEntry{
				{
					Path:   []byte("/snap.txt"),
					Kind:   storagev1.DiffKind_DIFF_KIND_MODIFIED,
					Base:   &storagev1.DiffNodeSummary{Ino: 400, Mode: 0o100644, Size: 8},
					Source: &storagev1.DiffNodeSummary{Ino: 401, Mode: 0o100644, Size: 8},
				},
			},
		}

		var stdout, stderr bytes.Buffer
		code := Execute([]string{
			"--endpoint", endpoint,
			"--json",
			"sandbox", "diff", "sb-source",
			"--from-snapshot", "snap-diff-base",
			"--patch",
		}, &stdout, &stderr)
		require.Equal(t, 0, code, "stderr=%s", stderr.String())
		require.Equal(t, cSnap, storageSvc.lastDiffCommitsReq.GetBaseCommitId())
		require.Equal(t, cHead, storageSvc.lastDiffCommitsReq.GetSourceCommitId())

		var payload map[string]any
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &payload))
		require.Equal(t, "snap-diff-base", payload["from_snapshot_id"])
		entries, ok := payload["entries"].([]any)
		require.True(t, ok)
		require.Len(t, entries, 1)
		firstEntry, ok := entries[0].(map[string]any)
		require.True(t, ok)
		require.Contains(t, firstEntry["patch"], "+snap-v2")
	})
}
