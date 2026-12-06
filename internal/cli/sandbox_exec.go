package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/internal/rpc"
)

type sandboxExecBgJSON struct {
	ProcID     string `json:"proc_id"`
	PID        int32  `json:"pid"`
	SnapshotID string `json:"snapshot_id,omitempty"`
}

type sandboxExecJSON struct {
	ProcID     string `json:"proc_id"`
	PID        int32  `json:"pid"`
	SnapshotID string `json:"snapshot_id,omitempty"`
	ExitCode   int32  `json:"exit_code"`
	Signal     int32  `json:"signal"`
	Stdout     string `json:"stdout"`
	Stderr     string `json:"stderr"`
}

func parseAutoCheckpointMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return "", nil
	case "workspace":
		return "workspace", nil
	case "full_vm":
		return "full_vm", nil
	default:
		return "", fmt.Errorf("invalid --auto-checkpoint-mode %q: must be workspace or full_vm", raw)
	}
}

func newSandboxExecCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		background         bool
		workDir            string
		envFlags           []string
		autoCheckpoint     bool
		autoCheckpointMode string
	)

	cmd := &cobra.Command{
		Use:   "exec <sandbox-id> [--bg] [--workdir <dir>] [--env K=V]... [--auto-checkpoint] [--auto-checkpoint-mode workspace|full_vm] -- <cmd...>",
		Short: "Execute a command inside a running sandbox",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}
			command := args[1:]
			if len(command) == 0 {
				return usageExitErr(errors.New("command is required"), true)
			}
			env, err := validateEnvPairs(envFlags)
			if err != nil {
				return usageExitErr(err, false)
			}
			if strings.ContainsRune(workDir, '\x00') {
				return usageExitErr(errors.New("--workdir cannot contain NUL bytes"), false)
			}
			normalizedMode, err := parseAutoCheckpointMode(autoCheckpointMode)
			if err != nil {
				return usageExitErr(err, false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			stream, rpcErr := client.ExecSandbox(context.Background(), connect.NewRequest(&computev1.ExecSandboxRequest{
				SandboxId:          sandboxID,
				Command:            command,
				Env:                env,
				WorkDir:            workDir,
				Background:         background,
				AutoCheckpoint:     autoCheckpoint,
				AutoCheckpointMode: normalizedMode,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "bowl sandbox exec transport/rpc error", sandboxID)
			}
			defer func() { _ = stream.Close() }()

			var (
				started   *computev1.ExecStarted
				exitEv    *computev1.ProcessExit
				stdoutBuf bytes.Buffer
				stderrBuf bytes.Buffer
			)

			stdout := cmd.OutOrStdout()
			stderr := cmd.ErrOrStderr()

			for stream.Receive() {
				msg := stream.Msg()
				switch ev := msg.GetEvent().(type) {
				case *computev1.ExecSandboxResponse_Started:
					started = ev.Started
					if !rootOpts.jsonOut && !background && started != nil && started.GetSnapshotId() != "" {
						fmt.Fprintf(stderr, "Auto-checkpoint snapshot: %s\n", started.GetSnapshotId())
					}
				case *computev1.ExecSandboxResponse_Stdout:
					if rootOpts.jsonOut {
						_, _ = stdoutBuf.Write(ev.Stdout)
					} else if len(ev.Stdout) > 0 {
						_, _ = stdout.Write(ev.Stdout)
					}
				case *computev1.ExecSandboxResponse_Stderr:
					if rootOpts.jsonOut {
						_, _ = stderrBuf.Write(ev.Stderr)
					} else if len(ev.Stderr) > 0 {
						_, _ = stderr.Write(ev.Stderr)
					}
				case *computev1.ExecSandboxResponse_Exit:
					exitEv = ev.Exit
				}
			}

			if streamErr := stream.Err(); streamErr != nil {
				return mapComputeRPCError(streamErr, "bowl sandbox exec transport/rpc error", sandboxID)
			}

			if background {
				var procID string
				var pid int32
				var snapshotID string
				if started != nil {
					procID = started.GetProcId()
					pid = started.GetPid()
					snapshotID = started.GetSnapshotId()
				}
				if rootOpts.jsonOut {
					if code := writeDiskJSON(stdout, stderr, sandboxExecBgJSON{
						ProcID:     procID,
						PID:        pid,
						SnapshotID: snapshotID,
					}); code != 0 {
						return &cliExitError{code: code, silent: true}
					}
					return nil
				}
				if snapshotID != "" {
					fmt.Fprintf(stdout, "Started background process %s (pid %d, snapshot %s)\n", procID, pid, snapshotID)
				} else {
					fmt.Fprintf(stdout, "Started background process %s (pid %d)\n", procID, pid)
				}
				return nil
			}

			if rootOpts.jsonOut {
				res := sandboxExecJSON{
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
				if code := writeDiskJSON(stdout, stderr, res); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
			}

			if code := processExitToExitCode(exitEv); code != 0 {
				return &cliExitError{code: code, silent: true}
			}
			return nil
		},
	}

	flags := cmd.Flags()
	flags.BoolVar(&background, "bg", false, "Start process in background and return immediately with proc_id and pid")
	flags.StringVar(&workDir, "workdir", "", "Working directory inside the sandbox")
	flags.StringArrayVar(&envFlags, "env", nil, "Environment variable in KEY=VALUE form (repeatable)")
	flags.BoolVar(&autoCheckpoint, "auto-checkpoint", false, "Capture an automatic checkpoint before executing the command")
	flags.StringVar(&autoCheckpointMode, "auto-checkpoint-mode", "", "Auto-checkpoint mode: workspace or full_vm")
	return cmd
}

func isLogsPTYOrForegroundError(err error) bool {
	if connectErr, ok := errors.AsType[*connect.Error](err); ok && connectErr.Code() == connect.CodeInvalidArgument {
		lower := strings.ToLower(connectErr.Message())
		return strings.Contains(lower, "pty") ||
			strings.Contains(lower, "not a background") ||
			strings.Contains(lower, "connectsandboxprocess")
	}
	return false
}

func newSandboxLogsCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "logs <sandbox-id> <proc-id>",
		Short: "Stream stdout/stderr logs of a background exec process",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			procID := args[1]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}
			if err := validateProcID(procID); err != nil {
				return usageExitErr(err, false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			stream, rpcErr := client.ConnectSandboxProcess(context.Background(), connect.NewRequest(&computev1.ConnectSandboxProcessRequest{
				SandboxId: sandboxID,
				ProcId:    procID,
			}))
			if rpcErr != nil {
				return mapLogsRPCError(rpcErr, sandboxID, procID)
			}
			defer func() { _ = stream.Close() }()

			var exitEv *computev1.ProcessExit
			stdout := cmd.OutOrStdout()
			stderr := cmd.ErrOrStderr()

			for stream.Receive() {
				msg := stream.Msg()
				switch ev := msg.GetEvent().(type) {
				case *computev1.ConnectSandboxProcessResponse_Stdout:
					if len(ev.Stdout) > 0 {
						_, _ = stdout.Write(ev.Stdout)
					}
				case *computev1.ConnectSandboxProcessResponse_Stderr:
					if len(ev.Stderr) > 0 {
						_, _ = stderr.Write(ev.Stderr)
					}
				case *computev1.ConnectSandboxProcessResponse_Exit:
					exitEv = ev.Exit
				}
			}

			if streamErr := stream.Err(); streamErr != nil {
				return mapLogsRPCError(streamErr, sandboxID, procID)
			}

			if code := processExitToExitCode(exitEv); code != 0 {
				return &cliExitError{code: code, silent: true}
			}
			return nil
		},
	}
}

func mapLogsRPCError(err error, sandboxID, procID string) *cliExitError {
	if isLogsPTYOrForegroundError(err) {
		return &cliExitError{
			code: 1,
			err: fmt.Errorf(
				"process %q cannot be streamed with `bowl sandbox logs` because it is a PTY or foreground process; for PTY sessions run `bowl sandbox pty %s --attach %s`, or launch background exec with `bowl sandbox exec %s --bg -- <cmd>`",
				procID, sandboxID, procID, sandboxID,
			),
		}
	}
	return mapComputeRPCError(err, "stream sandbox process logs failed", sandboxID)
}
