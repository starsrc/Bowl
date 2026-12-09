package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
)

func newTestCobraCommand() (cmd *cobra.Command, stdout, stderr *bytes.Buffer) {
	stdout = &bytes.Buffer{}
	stderr = &bytes.Buffer{}
	cmd = &cobra.Command{}
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)
	return cmd, stdout, stderr
}

func TestWithComputeClientSetupError(t *testing.T) {
	rt := &cliRuntime{}
	rootOpts := &rootOptions{endpoint: "://bad-endpoint"}
	called := false

	err := rt.withComputeClient(rootOpts, func(_ computev1connect.ComputeServiceClient) error {
		called = true
		return nil
	})

	require.False(t, called)
	var exitErr *cliExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 2, exitErr.code)
}

func TestWithComputeClientCallbackError(t *testing.T) {
	rt := &cliRuntime{}
	rootOpts := &rootOptions{endpoint: "http://127.0.0.1:8080"}
	wantErr := errors.New("boom")

	err := rt.withComputeClient(rootOpts, func(client computev1connect.ComputeServiceClient) error {
		require.NotNil(t, client)
		return wantErr
	})

	require.ErrorIs(t, err, wantErr)
}

func TestWithComputeClientContextTimeout(t *testing.T) {
	rt := &cliRuntime{}
	rootOpts := &rootOptions{endpoint: "http://127.0.0.1:8080"}

	err := rt.withComputeClientContext(rootOpts, 2*time.Second, func(ctx context.Context, client computev1connect.ComputeServiceClient) error {
		require.NotNil(t, client)
		_, hasDeadline := ctx.Deadline()
		require.True(t, hasDeadline)
		return nil
	})
	require.NoError(t, err)

	err = rt.withComputeClientContext(rootOpts, 0, func(ctx context.Context, client computev1connect.ComputeServiceClient) error {
		require.NotNil(t, client)
		_, hasDeadline := ctx.Deadline()
		require.False(t, hasDeadline)
		return nil
	})
	require.NoError(t, err)
}

func TestWriteSandboxJSON(t *testing.T) {
	cmd, stdout, stderr := newTestCobraCommand()
	err := writeSandboxJSON(cmd, map[string]string{"sandbox_id": "sb-1"})
	require.NoError(t, err)
	require.Empty(t, stderr.String())

	var decoded map[string]string
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &decoded))
	require.Equal(t, "sb-1", decoded["sandbox_id"])

	badCmd, badStdout, badStderr := newTestCobraCommand()
	err = writeSandboxJSON(badCmd, make(chan int))
	var exitErr *cliExitError
	require.ErrorAs(t, err, &exitErr)
	require.NotEqual(t, 0, exitErr.code)
	require.True(t, exitErr.silent)
	require.Empty(t, badStdout.String())
	require.NotEmpty(t, badStderr.String())
}

func TestWriteSandboxOutput(t *testing.T) {
	cmdJSON, stdoutJSON, _ := newTestCobraCommand()
	humanCalled := false
	err := writeSandboxOutput(cmdJSON, &rootOptions{jsonOut: true}, map[string]bool{"ok": true}, func(_ io.Writer) {
		humanCalled = true
	})
	require.NoError(t, err)
	require.False(t, humanCalled)
	require.Contains(t, stdoutJSON.String(), `"ok": true`)

	cmdText, stdoutText, _ := newTestCobraCommand()
	err = writeSandboxOutput(cmdText, &rootOptions{jsonOut: false}, map[string]bool{"ok": true}, func(w io.Writer) {
		fmt.Fprintln(w, "human output")
	})
	require.NoError(t, err)
	require.Equal(t, "human output\n", stdoutText.String())

	cmdNil, stdoutNil, _ := newTestCobraCommand()
	err = writeSandboxOutput(cmdNil, &rootOptions{jsonOut: false}, nil, nil)
	require.NoError(t, err)
	require.Empty(t, stdoutNil.String())
}

func TestWriteSandboxDetail(t *testing.T) {
	cmdNil, _, _ := newTestCobraCommand()
	err := writeSandboxDetail(cmdNil, &rootOptions{}, nil)
	var exitErr *cliExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 1, exitErr.code)
	require.ErrorContains(t, err, "server returned empty sandbox metadata")

	sb := &computev1.Sandbox{
		SandboxId:          "sb-detail",
		SandboxInstanceUid: "11111111-1111-7111-8111-111111111111",
		State:              computev1.SandboxState_SANDBOX_STATE_RUNNING,
	}

	cmdJSON, stdoutJSON, _ := newTestCobraCommand()
	require.NoError(t, writeSandboxDetail(cmdJSON, &rootOptions{jsonOut: true}, sb))
	var parsed sandboxJSON
	require.NoError(t, json.Unmarshal(stdoutJSON.Bytes(), &parsed))
	require.Equal(t, "sb-detail", parsed.SandboxID)
	require.Equal(t, "running", parsed.State)

	cmdText, stdoutText, _ := newTestCobraCommand()
	require.NoError(t, writeSandboxDetail(cmdText, &rootOptions{jsonOut: false}, sb))
	require.Contains(t, stdoutText.String(), "Sandbox ID:     sb-detail")
	require.Contains(t, stdoutText.String(), "State:          running")
}

func TestNewSingleSandboxCmd(t *testing.T) {
	rt := &cliRuntime{}
	rootOpts := &rootOptions{endpoint: "http://127.0.0.1:8080"}

	invoked := false
	cmd := newSingleSandboxCmd(rt, rootOpts, singleSandboxCmdSpec{
		use:     "inspect <sandbox-id>",
		aliases: []string{"show"},
		short:   "Inspect a sandbox",
		timeout: time.Second,
		errOp:   "inspect sandbox failed",
		invoke: func(_ context.Context, _ computev1connect.ComputeServiceClient, _ string) (*computev1.Sandbox, error) {
			invoked = true
			return nil, nil
		},
	})
	cmd.SetArgs([]string{"bad/id"})
	err := cmd.Execute()
	require.False(t, invoked)
	var exitErr *cliExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 2, exitErr.code)

	errCmd := newSingleSandboxCmd(rt, rootOpts, singleSandboxCmdSpec{
		use:   "inspect <sandbox-id>",
		short: "Inspect a sandbox",
		errOp: "inspect sandbox failed",
		invoke: func(_ context.Context, _ computev1connect.ComputeServiceClient, _ string) (*computev1.Sandbox, error) {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("missing"))
		},
	})
	errCmd.SetArgs([]string{"sb-404"})
	err = errCmd.Execute()
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 1, exitErr.code)
	require.ErrorContains(t, err, `inspect sandbox failed: sandbox "sb-404" not found`)

	emptyCmd := newSingleSandboxCmd(rt, rootOpts, singleSandboxCmdSpec{
		use:   "inspect <sandbox-id>",
		short: "Inspect a sandbox",
		errOp: "inspect sandbox failed",
		invoke: func(_ context.Context, _ computev1connect.ComputeServiceClient, _ string) (*computev1.Sandbox, error) {
			return nil, nil
		},
	})
	emptyCmd.SetArgs([]string{"sb-empty"})
	err = emptyCmd.Execute()
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 1, exitErr.code)
	require.ErrorContains(t, err, "server returned empty sandbox metadata")

	var stdout bytes.Buffer
	okCmd := newSingleSandboxCmd(rt, &rootOptions{endpoint: "http://127.0.0.1:8080", jsonOut: true}, singleSandboxCmdSpec{
		use:     "inspect <sandbox-id>",
		short:   "Inspect a sandbox",
		timeout: 3 * time.Second,
		errOp:   "inspect sandbox failed",
		invoke: func(ctx context.Context, _ computev1connect.ComputeServiceClient, sandboxID string) (*computev1.Sandbox, error) {
			_, hasDeadline := ctx.Deadline()
			require.True(t, hasDeadline)
			return &computev1.Sandbox{
				SandboxId: sandboxID,
				State:     computev1.SandboxState_SANDBOX_STATE_STOPPED,
			}, nil
		},
	})
	okCmd.SetOut(&stdout)
	okCmd.SetArgs([]string{"sb-ok"})
	require.NoError(t, okCmd.Execute())

	var parsed sandboxJSON
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &parsed))
	require.Equal(t, "sb-ok", parsed.SandboxID)
	require.Equal(t, "stopped", parsed.State)
}
