package mcp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
)

const (
	maxSandboxIDBytes = 128
	maxForkCount      = 32
	maxFilePathBytes  = 4096
)

type sandboxDTO struct {
	SandboxID           string   `json:"sandbox_id"`
	SandboxInstanceUID  string   `json:"sandbox_instance_uid,omitempty"`
	State               string   `json:"state"`
	RootFSDiskID        string   `json:"rootfs_disk_id,omitempty"`
	RootFSBranch        string   `json:"rootfs_branch,omitempty"`
	WorkspaceDiskID     string   `json:"workspace_disk_id,omitempty"`
	WorkspaceBranch     string   `json:"workspace_branch,omitempty"`
	VMPID               int32    `json:"vm_pid,omitempty"`
	ParentSandboxID     string   `json:"parent_sandbox_id,omitempty"`
	SourceSnapshotID    string   `json:"source_snapshot_id,omitempty"`
	HibernateSnapshotID string   `json:"hibernate_snapshot_id,omitempty"`
	NetworkMode         string   `json:"network_mode,omitempty"`
	SecretNames         []string `json:"secret_names,omitempty"`
	MITMEnabled         bool     `json:"mitm_enabled,omitempty"`
	LastError           string   `json:"last_error,omitempty"`
	CreatedAt           string   `json:"created_at,omitempty"`
	UpdatedAt           string   `json:"updated_at,omitempty"`
}

type snapshotDTO struct {
	SnapshotID        string `json:"snapshot_id"`
	ParentSnapshotID  string `json:"parent_snapshot_id,omitempty"`
	SandboxID         string `json:"sandbox_id"`
	Kind              string `json:"kind,omitempty"`
	MemMode           string `json:"mem_mode,omitempty"`
	State             string `json:"state,omitempty"`
	RootFSDiskID      string `json:"rootfs_disk_id,omitempty"`
	RootFSCommitID    string `json:"rootfs_commit_id,omitempty"`
	WorkspaceDiskID   string `json:"workspace_disk_id,omitempty"`
	WorkspaceBranch   string `json:"workspace_branch,omitempty"`
	WorkspaceCommitID string `json:"workspace_commit_id,omitempty"`
	CreatedAt         string `json:"created_at,omitempty"`
	UpdatedAt         string `json:"updated_at,omitempty"`
}

type envList []string

func (e *envList) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*e = nil
		return nil
	}
	if trimmed[0] == '[' {
		var list []string
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return err
		}
		*e = list
		return nil
	}
	if trimmed[0] == '{' {
		var m map[string]string
		if err := json.Unmarshal(trimmed, &m); err != nil {
			return err
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		out := make([]string, 0, len(keys))
		for _, k := range keys {
			out = append(out, k+"="+m[k])
		}
		*e = out
		return nil
	}
	return errors.New("env must be an array of KEY=VALUE strings or an object")
}

func (s *Server) registerTools() {
	defs := []toolDefinition{
		{
			Name:        "sandbox_create",
			Description: "Create and start a new Bowl Firecracker sandbox",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"sandbox_id":   map[string]any{"type": "string", "description": "Optional sandbox identifier (auto-generated if omitted)"},
					"vcpus":        map[string]any{"type": "integer", "minimum": 1, "description": "Number of vCPUs"},
					"mem_mib":      map[string]any{"type": "integer", "minimum": 1, "description": "Memory size in MiB"},
					"network_mode": map[string]any{"type": "string", "enum": []string{"none", "egress"}, "description": "Network mode: none or egress"},
					"secret_names": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Host vault secret names to inject as Ghost Credentials"},
					"mitm_enabled": map[string]any{"type": "boolean", "description": "Enable TLS MITM credential substitution proxy"},
				},
			},
			handler: s.toolSandboxCreate,
		},
		{
			Name:        "sandbox_get",
			Description: "Get metadata and state for a sandbox",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"sandbox_id"},
				"properties": map[string]any{
					"sandbox_id": map[string]any{"type": "string", "description": "Target sandbox ID"},
				},
			},
			handler: s.toolSandboxGet,
		},
		{
			Name:        "sandbox_list",
			Description: "List active sandboxes or all historical sandbox records",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"include_all": map[string]any{"type": "boolean", "description": "Include historical stopped and deleted sandbox records"},
				},
			},
			handler: s.toolSandboxList,
		},
		{
			Name:        "sandbox_stop",
			Description: "Gracefully stop a running sandbox",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"sandbox_id"},
				"properties": map[string]any{
					"sandbox_id": map[string]any{"type": "string", "description": "Target sandbox ID"},
				},
			},
			handler: s.toolSandboxStop,
		},
		{
			Name:        "sandbox_delete",
			Description: "Stop and delete a sandbox record and its managed disks",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"sandbox_id"},
				"properties": map[string]any{
					"sandbox_id":         map[string]any{"type": "string", "description": "Target sandbox ID"},
					"force_delete_disks": map[string]any{"type": "boolean", "description": "Also delete externally attached disks"},
				},
			},
			handler: s.toolSandboxDelete,
		},
		{
			Name:        "exec",
			Description: "Execute a command inside a running sandbox and collect stdout, stderr, and exit code",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"sandbox_id", "command"},
				"properties": map[string]any{
					"sandbox_id": map[string]any{"type": "string", "description": "Target sandbox ID"},
					"command":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "minItems": 1, "description": "Command argv array"},
					"work_dir":   map[string]any{"type": "string", "description": "Working directory inside the sandbox"},
					"env":        map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Environment variables in KEY=VALUE format"},
					"stdin":      map[string]any{"type": "string", "description": "Optional standard input text"},
				},
			},
			handler: s.toolExec,
		},
		{
			Name:        "fork_many",
			Description: "Fork one or more CoW child sandboxes from a running sandbox or ready snapshot",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"count"},
				"properties": map[string]any{
					"sandbox_id":  map[string]any{"type": "string", "description": "Source running sandbox ID"},
					"snapshot_id": map[string]any{"type": "string", "description": "Source ready snapshot ID"},
					"count":       map[string]any{"type": "integer", "minimum": 1, "maximum": 32, "description": "Number of forked sandboxes (1-32)"},
					"prefix":      map[string]any{"type": "string", "description": "Optional prefix for generated sandbox IDs"},
				},
			},
			handler: s.toolForkMany,
		},
		{
			Name:        "checkpoint",
			Description: "Capture a consistent VM memory and workspace snapshot for a running sandbox",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"sandbox_id"},
				"properties": map[string]any{
					"sandbox_id":  map[string]any{"type": "string", "description": "Target running sandbox ID"},
					"snapshot_id": map[string]any{"type": "string", "description": "Optional snapshot label or identifier"},
					"message":     map[string]any{"type": "string", "description": "Optional checkpoint label or message"},
				},
			},
			handler: s.toolCheckpoint,
		},
		{
			Name:        "diff",
			Description: "Show workspace filesystem differences between sandboxes, branches, commits, or a live working layer",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"sandbox_id":        map[string]any{"type": "string", "description": "Source or target sandbox ID"},
					"target_sandbox_id": map[string]any{"type": "string", "description": "Target sandbox ID to diff against"},
					"disk_id":           map[string]any{"type": "string", "description": "Explicit workspace disk UUID"},
					"from_ref":          map[string]any{"type": "string", "description": "Base branch name, commit UUID, or snapshot ID"},
					"to_ref":            map[string]any{"type": "string", "description": "Target branch name, commit UUID, or 'work'"},
					"patch":             map[string]any{"type": "boolean", "description": "Include unified diff patches for changed files"},
				},
			},
			handler: func(ctx context.Context, rawArgs json.RawMessage) (any, error) {
				return s.toolDiff(ctx, rawArgs)
			},
		},
		{
			Name:        "merge",
			Description: "Merge workspace changes from a source sandbox branch into a target sandbox branch",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"source_sandbox_id", "target_sandbox_id"},
				"properties": map[string]any{
					"source_sandbox_id": map[string]any{"type": "string", "description": "Source sandbox ID"},
					"target_sandbox_id": map[string]any{"type": "string", "description": "Target sandbox ID"},
					"strip_priv_bits":   map[string]any{"type": "boolean", "description": "Strip SUID/SGID and security.capability bits from merged entries"},
				},
			},
			handler: s.toolMerge,
		},
		{
			Name:        "rewind",
			Description: "Rewind a running sandbox online at the workspace layer or via full VM snapshot restore",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"sandbox_id"},
				"properties": map[string]any{
					"sandbox_id":       map[string]any{"type": "string", "description": "Target running sandbox ID"},
					"target_ref":       map[string]any{"type": "string", "description": "Target snapshot ID or workspace commit UUID"},
					"snapshot_id":      map[string]any{"type": "string", "description": "Target snapshot ID"},
					"force_vm_restore": map[string]any{"type": "boolean", "description": "Force full VM snapshot restore"},
				},
			},
			handler: s.toolRewind,
		},
		{
			Name:        "hibernate",
			Description: "Hibernate a running sandbox to a snapshot and stop its live VM",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"sandbox_id"},
				"properties": map[string]any{
					"sandbox_id": map[string]any{"type": "string", "description": "Target running sandbox ID"},
				},
			},
			handler: s.toolHibernate,
		},
		{
			Name:        "wake",
			Description: "Wake a hibernated sandbox back to running state",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"sandbox_id"},
				"properties": map[string]any{
					"sandbox_id": map[string]any{"type": "string", "description": "Target hibernated sandbox ID"},
				},
			},
			handler: s.toolWake,
		},
		{
			Name:        "read_file",
			Description: "Read a file from inside a running sandbox",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"sandbox_id", "path"},
				"properties": map[string]any{
					"sandbox_id": map[string]any{"type": "string", "description": "Target running sandbox ID"},
					"path":       map[string]any{"type": "string", "description": "File path inside the sandbox"},
				},
			},
			handler: s.toolReadFile,
		},
		{
			Name:        "write_file",
			Description: "Write content safely to a file inside a running sandbox",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"sandbox_id", "path", "content"},
				"properties": map[string]any{
					"sandbox_id": map[string]any{"type": "string", "description": "Target running sandbox ID"},
					"path":       map[string]any{"type": "string", "description": "File path inside the sandbox"},
					"content":    map[string]any{"type": "string", "description": "File content to write"},
				},
			},
			handler: s.toolWriteFile,
		},
	}

	s.tools = defs
	s.toolByName = make(map[string]toolDefinition, len(defs))
	for _, d := range defs {
		s.toolByName[d.Name] = d
	}
}

func decodeToolArgs(raw []byte, dst any) error {
	if err := json.Unmarshal(raw, dst); err != nil {
		return &invalidParamsError{msg: "invalid tool arguments: " + err.Error()}
	}
	return nil
}

func validateSandboxID(raw string) error {
	if raw == "" {
		return errors.New("sandbox_id is required")
	}
	if len(raw) > maxSandboxIDBytes {
		return fmt.Errorf("sandbox_id cannot exceed %d bytes", maxSandboxIDBytes)
	}
	if strings.ContainsRune(raw, '\x00') || strings.ContainsRune(raw, '/') {
		return errors.New("sandbox_id cannot contain NUL or '/' characters")
	}
	return nil
}

func validateFilePath(raw string) error {
	if raw == "" {
		return errors.New("path is required")
	}
	if len(raw) > maxFilePathBytes {
		return fmt.Errorf("path cannot exceed %d bytes", maxFilePathBytes)
	}
	if strings.ContainsRune(raw, '\x00') {
		return errors.New("path cannot contain NUL bytes")
	}
	return nil
}

func generateSandboxID() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return "sb-" + hex.EncodeToString(buf[:]), nil
}

func isUUID(raw string) bool {
	if len(raw) != 36 {
		return false
	}
	for i := range len(raw) {
		c := raw[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

func parseNetworkMode(raw string) (computev1.NetworkMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, nil
	case "none":
		return computev1.NetworkMode_NETWORK_MODE_NONE, nil
	case "egress":
		return computev1.NetworkMode_NETWORK_MODE_EGRESS, nil
	default:
		return computev1.NetworkMode_NETWORK_MODE_UNSPECIFIED, fmt.Errorf("invalid network_mode %q: must be none or egress", raw)
	}
}

func sandboxStateLabel(st computev1.SandboxState) string {
	switch st {
	case computev1.SandboxState_SANDBOX_STATE_SPAWNING:
		return "spawning"
	case computev1.SandboxState_SANDBOX_STATE_RUNNING:
		return "running"
	case computev1.SandboxState_SANDBOX_STATE_STOPPING:
		return "stopping"
	case computev1.SandboxState_SANDBOX_STATE_STOPPED:
		return "stopped"
	case computev1.SandboxState_SANDBOX_STATE_FAILED:
		return "failed"
	case computev1.SandboxState_SANDBOX_STATE_ORPHANED:
		return "orphaned"
	case computev1.SandboxState_SANDBOX_STATE_HIBERNATED:
		return "hibernated"
	default:
		return "unspecified"
	}
}

func networkModeLabel(m computev1.NetworkMode) string {
	switch m {
	case computev1.NetworkMode_NETWORK_MODE_NONE:
		return "none"
	case computev1.NetworkMode_NETWORK_MODE_EGRESS:
		return "egress"
	default:
		return ""
	}
}

func toSandboxDTO(sb *computev1.Sandbox) sandboxDTO {
	if sb == nil {
		return sandboxDTO{}
	}
	var createdAt, updatedAt string
	if sb.GetCreatedAt() != nil {
		createdAt = sb.GetCreatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	if sb.GetUpdatedAt() != nil {
		updatedAt = sb.GetUpdatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	var netMode string
	if sb.GetNetwork() != nil {
		netMode = networkModeLabel(sb.GetNetwork().GetMode())
	}
	return sandboxDTO{
		SandboxID:           sb.GetSandboxId(),
		SandboxInstanceUID:  sb.GetSandboxInstanceUid(),
		State:               sandboxStateLabel(sb.GetState()),
		RootFSDiskID:        sb.GetRootfsDiskId(),
		RootFSBranch:        sb.GetRootfsBranch(),
		WorkspaceDiskID:     sb.GetWorkspaceDiskId(),
		WorkspaceBranch:     sb.GetWorkspaceBranch(),
		VMPID:               sb.GetVmPid(),
		ParentSandboxID:     sb.GetParentSandboxId(),
		SourceSnapshotID:    sb.GetSourceSnapshotId(),
		HibernateSnapshotID: sb.GetHibernateSnapshotId(),
		NetworkMode:         netMode,
		SecretNames:         append([]string(nil), sb.GetSecretNames()...),
		MITMEnabled:         sb.GetMitmEnabled(),
		LastError:           sb.GetLastError(),
		CreatedAt:           createdAt,
		UpdatedAt:           updatedAt,
	}
}

func toSnapshotDTO(sn *computev1.Snapshot) snapshotDTO {
	if sn == nil {
		return snapshotDTO{}
	}
	var createdAt, updatedAt string
	if sn.GetCreatedAt() != nil {
		createdAt = sn.GetCreatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	if sn.GetUpdatedAt() != nil {
		updatedAt = sn.GetUpdatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	return snapshotDTO{
		SnapshotID:        sn.GetSnapshotId(),
		ParentSnapshotID:  sn.GetParentSnapshotId(),
		SandboxID:         sn.GetSandboxId(),
		Kind:              sn.GetKind(),
		MemMode:           sn.GetMemMode(),
		State:             sn.GetState(),
		RootFSDiskID:      sn.GetRootfsDiskId(),
		RootFSCommitID:    sn.GetRootfsCommitId(),
		WorkspaceDiskID:   sn.GetWorkspaceDiskId(),
		WorkspaceBranch:   sn.GetWorkspaceBranch(),
		WorkspaceCommitID: sn.GetWorkspaceCommitId(),
		CreatedAt:         createdAt,
		UpdatedAt:         updatedAt,
	}
}

func (s *Server) toolSandboxCreate(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		SandboxID   string   `json:"sandbox_id"`
		VCPUs       uint32   `json:"vcpus"`
		MemMiB      uint32   `json:"mem_mib"`
		NetworkMode string   `json:"network_mode"`
		SecretNames []string `json:"secret_names"`
		MITMEnabled bool     `json:"mitm_enabled"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	sandboxID := strings.TrimSpace(args.SandboxID)
	if sandboxID == "" {
		generated, err := generateSandboxID()
		if err != nil {
			return nil, fmt.Errorf("generate sandbox_id: %w", err)
		}
		sandboxID = generated
	}
	if err := validateSandboxID(sandboxID); err != nil {
		return nil, err
	}
	netMode, err := parseNetworkMode(args.NetworkMode)
	if err != nil {
		return nil, err
	}

	resp, err := s.compute.CreateSandbox(ctx, connect.NewRequest(&computev1.CreateSandboxRequest{
		SandboxId:   sandboxID,
		Vcpus:       args.VCPUs,
		MemSizeMib:  args.MemMiB,
		NetworkMode: netMode,
		SecretNames: args.SecretNames,
		MitmEnabled: args.MITMEnabled,
	}))
	if err != nil {
		return nil, err
	}
	return toSandboxDTO(resp.Msg.GetSandbox()), nil
}

func (s *Server) toolSandboxGet(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		SandboxID string `json:"sandbox_id"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SandboxID); err != nil {
		return nil, err
	}
	resp, err := s.compute.GetSandbox(ctx, connect.NewRequest(&computev1.GetSandboxRequest{
		SandboxId: args.SandboxID,
	}))
	if err != nil {
		return nil, err
	}
	return toSandboxDTO(resp.Msg.GetSandbox()), nil
}

func (s *Server) toolSandboxList(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		IncludeAll bool `json:"include_all"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	resp, err := s.compute.ListSandboxes(ctx, connect.NewRequest(&computev1.ListSandboxesRequest{
		IncludeAll: args.IncludeAll,
	}))
	if err != nil {
		return nil, err
	}
	items := make([]sandboxDTO, 0, len(resp.Msg.GetSandboxes()))
	for _, sb := range resp.Msg.GetSandboxes() {
		items = append(items, toSandboxDTO(sb))
	}
	return map[string]any{"sandboxes": items}, nil
}

func (s *Server) toolSandboxStop(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		SandboxID string `json:"sandbox_id"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SandboxID); err != nil {
		return nil, err
	}
	resp, err := s.compute.StopSandbox(ctx, connect.NewRequest(&computev1.StopSandboxRequest{
		SandboxId: args.SandboxID,
	}))
	if err != nil {
		return nil, err
	}
	return toSandboxDTO(resp.Msg.GetSandbox()), nil
}

func (s *Server) toolSandboxDelete(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		SandboxID        string `json:"sandbox_id"`
		ForceDeleteDisks bool   `json:"force_delete_disks"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SandboxID); err != nil {
		return nil, err
	}
	_, err := s.compute.DeleteSandbox(ctx, connect.NewRequest(&computev1.DeleteSandboxRequest{
		SandboxId:        args.SandboxID,
		ForceDeleteDisks: args.ForceDeleteDisks,
	}))
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"sandbox_id":         args.SandboxID,
		"deleted":            true,
		"force_delete_disks": args.ForceDeleteDisks,
	}, nil
}

type execResultDTO struct {
	ProcID     string `json:"proc_id,omitempty"`
	PID        int32  `json:"pid,omitempty"`
	SnapshotID string `json:"snapshot_id,omitempty"`
	ExitCode   int32  `json:"exit_code"`
	Signal     int32  `json:"signal,omitempty"`
	Stdout     string `json:"stdout"`
	Stderr     string `json:"stderr"`
}

func (s *Server) runExec(ctx context.Context, req *computev1.ExecSandboxRequest) (execResultDTO, error) {
	if s.compute == nil {
		return execResultDTO{}, errors.New("compute client is not configured")
	}
	stream, err := s.compute.ExecSandbox(ctx, connect.NewRequest(req))
	if err != nil {
		return execResultDTO{}, err
	}
	defer func() { _ = stream.Close() }()

	var (
		started   *computev1.ExecStarted
		exitEv    *computev1.ProcessExit
		stdoutBuf bytes.Buffer
		stderrBuf bytes.Buffer
	)

	for stream.Receive() {
		switch ev := stream.Msg().GetEvent().(type) {
		case *computev1.ExecSandboxResponse_Started:
			started = ev.Started
		case *computev1.ExecSandboxResponse_Stdout:
			_, _ = stdoutBuf.Write(ev.Stdout)
		case *computev1.ExecSandboxResponse_Stderr:
			_, _ = stderrBuf.Write(ev.Stderr)
		case *computev1.ExecSandboxResponse_Exit:
			exitEv = ev.Exit
		}
	}
	if streamErr := stream.Err(); streamErr != nil {
		return execResultDTO{}, streamErr
	}

	res := execResultDTO{
		Stdout: stdoutBuf.String(),
		Stderr: stderrBuf.String(),
	}
	if started != nil {
		res.ProcID = started.GetProcId()
		res.PID = started.GetPid()
		res.SnapshotID = started.GetSnapshotId()
	}
	if exitEv != nil {
		if exitEv.GetProcId() != "" {
			res.ProcID = exitEv.GetProcId()
		}
		if exitEv.GetPid() != 0 {
			res.PID = exitEv.GetPid()
		}
		res.ExitCode = exitEv.GetExitCode()
		res.Signal = exitEv.GetSignal()
	}
	return res, nil
}

func (s *Server) toolExec(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	var args struct {
		SandboxID string   `json:"sandbox_id"`
		Command   []string `json:"command"`
		WorkDir   string   `json:"work_dir"`
		Env       envList  `json:"env"`
		Stdin     string   `json:"stdin"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SandboxID); err != nil {
		return nil, err
	}
	if len(args.Command) == 0 {
		return nil, errors.New("command must contain at least one element")
	}
	if strings.ContainsRune(args.WorkDir, '\x00') {
		return nil, errors.New("work_dir cannot contain NUL bytes")
	}
	var stdinBytes []byte
	if args.Stdin != "" {
		stdinBytes = []byte(args.Stdin)
	}
	return s.runExec(ctx, &computev1.ExecSandboxRequest{
		SandboxId: args.SandboxID,
		Command:   args.Command,
		WorkDir:   args.WorkDir,
		Env:       []string(args.Env),
		Stdin:     stdinBytes,
	})
}

func (s *Server) toolForkMany(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		SandboxID  string `json:"sandbox_id"`
		SnapshotID string `json:"snapshot_id"`
		Count      uint32 `json:"count"`
		Prefix     string `json:"prefix"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	sourceID := strings.TrimSpace(args.SandboxID)
	snapID := strings.TrimSpace(args.SnapshotID)
	if sourceID == "" && snapID == "" {
		return nil, errors.New("either sandbox_id or snapshot_id is required")
	}
	if sourceID != "" && snapID != "" {
		return nil, errors.New("cannot specify both sandbox_id and snapshot_id")
	}
	if sourceID != "" {
		if err := validateSandboxID(sourceID); err != nil {
			return nil, err
		}
	}
	if args.Count < 1 || args.Count > maxForkCount {
		return nil, fmt.Errorf("count must be in [1, %d], got %d", maxForkCount, args.Count)
	}
	if strings.ContainsRune(args.Prefix, '\x00') || strings.ContainsRune(args.Prefix, '/') {
		return nil, errors.New("prefix cannot contain NUL or '/' characters")
	}

	resp, err := s.compute.ForkSandbox(ctx, connect.NewRequest(&computev1.ForkSandboxRequest{
		SourceSandboxId: sourceID,
		FromSnapshotId:  snapID,
		Count:           args.Count,
		Prefix:          args.Prefix,
	}))
	if err != nil {
		return nil, err
	}
	items := make([]sandboxDTO, 0, len(resp.Msg.GetSandboxes()))
	for _, sb := range resp.Msg.GetSandboxes() {
		items = append(items, toSandboxDTO(sb))
	}
	return map[string]any{
		"snapshot_id": resp.Msg.GetSnapshotId(),
		"sandboxes":   items,
	}, nil
}

func (s *Server) toolCheckpoint(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		SandboxID  string `json:"sandbox_id"`
		SnapshotID string `json:"snapshot_id"`
		Message    string `json:"message"`
		MemMode    string `json:"mem_mode"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SandboxID); err != nil {
		return nil, err
	}
	label := strings.TrimSpace(args.Message)
	if label == "" {
		label = strings.TrimSpace(args.SnapshotID)
	}
	if strings.ContainsRune(label, '\x00') {
		return nil, errors.New("checkpoint label/message cannot contain NUL bytes")
	}

	resp, err := s.compute.CheckpointSandbox(ctx, connect.NewRequest(&computev1.CheckpointSandboxRequest{
		SandboxId: args.SandboxID,
		Label:     label,
		MemMode:   strings.TrimSpace(args.MemMode),
	}))
	if err != nil {
		return nil, err
	}
	return toSnapshotDTO(resp.Msg.GetSnapshot()), nil
}

func (s *Server) toolMerge(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		SourceSandboxID string `json:"source_sandbox_id"`
		TargetSandboxID string `json:"target_sandbox_id"`
		StripPrivBits   *bool  `json:"strip_priv_bits"`
		Strategy        string `json:"strategy"`
		DryRun          bool   `json:"dry_run"`
		AutoSeal        bool   `json:"auto_seal"`
		Message         string `json:"message"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SourceSandboxID); err != nil {
		return nil, fmt.Errorf("invalid source_sandbox_id: %w", err)
	}
	if err := validateSandboxID(args.TargetSandboxID); err != nil {
		return nil, fmt.Errorf("invalid target_sandbox_id: %w", err)
	}
	if args.SourceSandboxID == args.TargetSandboxID {
		return nil, errors.New("source_sandbox_id and target_sandbox_id must be different")
	}

	resp, err := s.compute.MergeSandbox(ctx, connect.NewRequest(&computev1.MergeSandboxRequest{
		SourceSandboxId: args.SourceSandboxID,
		TargetSandboxId: args.TargetSandboxID,
		StripPrivBits:   args.StripPrivBits,
		Strategy:        strings.TrimSpace(args.Strategy),
		DryRun:          args.DryRun,
		AutoSeal:        args.AutoSeal,
		Message:         args.Message,
	}))
	if err != nil {
		return nil, err
	}
	msg := resp.Msg
	return map[string]any{
		"source_sandbox_id": args.SourceSandboxID,
		"target_sandbox_id": args.TargetSandboxID,
		"base_commit_id":    msg.GetBaseCommitId(),
		"target_commit_id":  msg.GetTargetCommitId(),
		"source_commit_id":  msg.GetSourceCommitId(),
		"commit_id":         msg.GetCommitId(),
		"fast_forward":      msg.GetFastForward(),
		"up_to_date":        msg.GetUpToDate(),
		"stripped_count":    msg.GetStrippedCount(),
		"added":             msg.GetAdded(),
		"modified":          msg.GetModified(),
		"deleted":           msg.GetDeleted(),
		"conflicts":         msg.GetConflicts(),
		"target_rebound":    msg.GetTargetRebound(),
	}, nil
}

func (s *Server) toolRewind(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		SandboxID      string `json:"sandbox_id"`
		TargetRef      string `json:"target_ref"`
		SnapshotID     string `json:"snapshot_id"`
		ForceVMRestore bool   `json:"force_vm_restore"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SandboxID); err != nil {
		return nil, err
	}
	snapID := strings.TrimSpace(args.SnapshotID)
	targetRef := strings.TrimSpace(args.TargetRef)
	if snapID == "" && targetRef == "" {
		return nil, errors.New("either snapshot_id or target_ref is required")
	}

	req := &computev1.RewindSandboxRequest{
		SandboxId: args.SandboxID,
	}
	switch {
	case snapID != "":
		req.TargetSnapshotId = snapID
	case isUUID(targetRef) && !args.ForceVMRestore:
		req.TargetWorkspaceCommitId = targetRef
	default:
		req.TargetSnapshotId = targetRef
	}
	if args.ForceVMRestore {
		req.Mode = "vm"
		req.AllowVmRestart = true
	}

	resp, err := s.compute.RewindSandbox(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	var sbPtr *sandboxDTO
	if resp.Msg.GetSandbox() != nil {
		dto := toSandboxDTO(resp.Msg.GetSandbox())
		sbPtr = &dto
	}
	return map[string]any{
		"mode_used":    resp.Msg.GetModeUsed(),
		"vm_restarted": resp.Msg.GetVmRestarted(),
		"sandbox":      sbPtr,
	}, nil
}

func (s *Server) toolHibernate(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		SandboxID string `json:"sandbox_id"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SandboxID); err != nil {
		return nil, err
	}
	resp, err := s.compute.HibernateSandbox(ctx, connect.NewRequest(&computev1.HibernateSandboxRequest{
		SandboxId: args.SandboxID,
	}))
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"sandbox":  toSandboxDTO(resp.Msg.GetSandbox()),
		"snapshot": toSnapshotDTO(resp.Msg.GetSnapshot()),
	}, nil
}

func (s *Server) toolWake(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	if s.compute == nil {
		return nil, errors.New("compute client is not configured")
	}
	var args struct {
		SandboxID string `json:"sandbox_id"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SandboxID); err != nil {
		return nil, err
	}
	resp, err := s.compute.WakeSandbox(ctx, connect.NewRequest(&computev1.WakeSandboxRequest{
		SandboxId: args.SandboxID,
	}))
	if err != nil {
		return nil, err
	}
	return toSandboxDTO(resp.Msg.GetSandbox()), nil
}

func (s *Server) toolReadFile(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	var args struct {
		SandboxID string `json:"sandbox_id"`
		Path      string `json:"path"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SandboxID); err != nil {
		return nil, err
	}
	if err := validateFilePath(args.Path); err != nil {
		return nil, err
	}
	res, err := s.runExec(ctx, &computev1.ExecSandboxRequest{
		SandboxId: args.SandboxID,
		Command:   []string{"cat", "--", args.Path},
	})
	if err != nil {
		return nil, err
	}
	if res.ExitCode != 0 || res.Signal != 0 {
		msg := strings.TrimSpace(res.Stderr)
		if msg == "" {
			msg = fmt.Sprintf("read_file failed with exit_code=%d signal=%d", res.ExitCode, res.Signal)
		}
		return nil, errors.New(msg)
	}
	return map[string]any{
		"sandbox_id": args.SandboxID,
		"path":       args.Path,
		"content":    res.Stdout,
		"bytes":      len(res.Stdout),
	}, nil
}

func (s *Server) toolWriteFile(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	var args struct {
		SandboxID string  `json:"sandbox_id"`
		Path      string  `json:"path"`
		Content   *string `json:"content"`
	}
	if err := decodeToolArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	if err := validateSandboxID(args.SandboxID); err != nil {
		return nil, err
	}
	if err := validateFilePath(args.Path); err != nil {
		return nil, err
	}
	if args.Content == nil {
		return nil, errors.New("content is required")
	}
	content := *args.Content
	res, err := s.runExec(ctx, &computev1.ExecSandboxRequest{
		SandboxId: args.SandboxID,
		Command:   []string{"sh", "-c", `mkdir -p "$(dirname "$1")" && cat > "$1"`, "--", args.Path},
		Stdin:     []byte(content),
	})
	if err != nil {
		return nil, err
	}
	if res.ExitCode != 0 || res.Signal != 0 {
		msg := strings.TrimSpace(res.Stderr)
		if msg == "" {
			msg = fmt.Sprintf("write_file failed with exit_code=%d signal=%d", res.ExitCode, res.Signal)
		}
		return nil, errors.New(msg)
	}
	return map[string]any{
		"sandbox_id":    args.SandboxID,
		"path":          args.Path,
		"bytes_written": len(content),
	}, nil
}
