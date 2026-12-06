package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/spf13/cobra"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/internal/rpc"
)

const (
	ptyDetachByte  byte   = 0x1d
	defaultPTYCols uint32 = 80
	defaultPTYRows uint32 = 24
	ptyReadBufSize        = 4096
)

type ptySize struct {
	Cols uint32
	Rows uint32
}

type ptyTerminal interface {
	IsTTY(r io.Reader) bool
	MakeRaw(r io.Reader) (func(), error)
	Size(r io.Reader) (ptySize, bool)
	WatchResize(ctx context.Context, r io.Reader) <-chan ptySize
}

func newSandboxPTYCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		attachID string
		cols     uint32
		rows     uint32
		workDir  string
		envFlags []string
	)

	cmd := &cobra.Command{
		Use:   "pty <sandbox-id> [--attach <pty-id>] [--cols N] [--rows N] [--workdir <dir>] [--env K=V]... [-- <cmd...>]",
		Short: "Start or attach to an interactive PTY session inside a sandbox (Ctrl-] to detach)",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}
			command := args[1:]

			if attachID != "" {
				if err := validateProcID(attachID); err != nil {
					return usageExitErr(err, false)
				}
				if len(command) > 0 || workDir != "" || len(envFlags) > 0 {
					return usageExitErr(errors.New("--attach cannot be combined with a command, --workdir, or --env"), false)
				}
			} else {
				if len(command) == 0 {
					command = []string{"/bin/sh"}
				}
				if strings.ContainsRune(workDir, '\x00') {
					return usageExitErr(errors.New("--workdir cannot contain NUL bytes"), false)
				}
			}
			env, err := validateEnvPairs(envFlags)
			if err != nil {
				return usageExitErr(err, false)
			}

			stdin := rt.diskStdin
			if stdin == nil {
				stdin = os.Stdin
			}
			term := rt.ptyTerm
			if term == nil {
				term = defaultPTYTerminal()
			}

			initCols, initRows := resolvePTYDimensions(term, stdin, cols, rows)
			if initCols < 1 || initCols > 65535 || initRows < 1 || initRows > 65535 {
				return usageExitErr(errors.New("--cols and --rows must be between 1 and 65535"), false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			stream := client.PTYSandbox(ctx)
			var sendMu sync.Mutex
			sendMsg := func(req *computev1.PTYSandboxRequest) error {
				sendMu.Lock()
				defer sendMu.Unlock()
				return stream.Send(req)
			}
			closeReq := func() {
				sendMu.Lock()
				_ = stream.CloseRequest()
				sendMu.Unlock()
			}
			defer func() {
				closeReq()
				_ = stream.CloseResponse()
			}()

			var initReq *computev1.PTYSandboxRequest
			if attachID != "" {
				initReq = &computev1.PTYSandboxRequest{
					Event: &computev1.PTYSandboxRequest_Attach{
						Attach: &computev1.PTYAttachInit{
							SandboxId:        sandboxID,
							PtyId:            attachID,
							ReplayScrollback: true,
						},
					},
				}
			} else {
				initReq = &computev1.PTYSandboxRequest{
					Event: &computev1.PTYSandboxRequest_Spawn{
						Spawn: &computev1.PTYSpawnInit{
							SandboxId: sandboxID,
							Command:   command,
							Env:       env,
							WorkDir:   workDir,
							Cols:      initCols,
							Rows:      initRows,
						},
					},
				}
			}

			if sendErr := sendMsg(initReq); sendErr != nil {
				return mapComputeRPCError(sendErr, "start PTY session failed", sandboxID)
			}

			if term.IsTTY(stdin) {
				restore, rawErr := term.MakeRaw(stdin)
				if rawErr == nil && restore != nil {
					defer restore()
				}
			}

			var (
				ptyIDMu  sync.Mutex
				activeID = attachID
				detached bool
				resizeWG sync.WaitGroup
			)
			setActiveID := func(id string) {
				if id == "" {
					return
				}
				ptyIDMu.Lock()
				activeID = id
				ptyIDMu.Unlock()
			}
			getActiveID := func() string {
				ptyIDMu.Lock()
				defer ptyIDMu.Unlock()
				return activeID
			}

			resizeCh := term.WatchResize(ctx, stdin)
			if resizeCh != nil {
				resizeWG.Go(func() {
					for {
						select {
						case <-ctx.Done():
							return
						case sz, ok := <-resizeCh:
							if !ok {
								return
							}
							if sz.Cols < 1 || sz.Cols > 65535 || sz.Rows < 1 || sz.Rows > 65535 {
								continue
							}
							if rErr := sendMsg(&computev1.PTYSandboxRequest{
								Event: &computev1.PTYSandboxRequest_Resize{
									Resize: &computev1.PTYResize{
										Cols: sz.Cols,
										Rows: sz.Rows,
									},
								},
							}); rErr != nil {
								return
							}
						}
					}
				})
			}

			detachCh := make(chan struct{}, 1)
			go func() {
				buf := make([]byte, ptyReadBufSize)
				for {
					n, rErr := stdin.Read(buf)
					if n > 0 {
						chunk := buf[:n]
						if idx := bytes.IndexByte(chunk, ptyDetachByte); idx >= 0 {
							if idx > 0 {
								prefix := append([]byte(nil), chunk[:idx]...)
								if sErr := sendMsg(&computev1.PTYSandboxRequest{
									Event: &computev1.PTYSandboxRequest_Stdin{Stdin: prefix},
								}); sErr != nil {
									return
								}
							}
							_ = sendMsg(&computev1.PTYSandboxRequest{
								Event: &computev1.PTYSandboxRequest_Detach{Detach: &computev1.PTYDetach{}},
							})
							closeReq()
							select {
							case detachCh <- struct{}{}:
							default:
							}
							return
						}
						payload := append([]byte(nil), chunk...)
						if sErr := sendMsg(&computev1.PTYSandboxRequest{
							Event: &computev1.PTYSandboxRequest_Stdin{Stdin: payload},
						}); sErr != nil {
							return
						}
					}
					if rErr != nil {
						return
					}
				}
			}()

			stdout := cmd.OutOrStdout()
			stderr := cmd.ErrOrStderr()
			var exitEv *computev1.ProcessExit
			var takeoverEv *computev1.PTYTakeoverNotice

			for {
				resp, rErr := stream.Receive()
				if rErr != nil {
					if errors.Is(rErr, io.EOF) {
						break
					}
					select {
					case <-detachCh:
						detached = true
					default:
					}
					if detached {
						break
					}
					cancel()
					resizeWG.Wait()
					return mapComputeRPCError(rErr, "PTY session failed", sandboxID)
				}

				switch ev := resp.GetEvent().(type) {
				case *computev1.PTYSandboxResponse_Ready:
					if ev.Ready != nil {
						setActiveID(ev.Ready.GetPtyId())
					}
				case *computev1.PTYSandboxResponse_Output:
					if len(ev.Output) > 0 {
						_, _ = stdout.Write(ev.Output)
					}
				case *computev1.PTYSandboxResponse_Takeover:
					takeoverEv = ev.Takeover
				case *computev1.PTYSandboxResponse_Exit:
					exitEv = ev.Exit
				}
			}

			cancel()
			resizeWG.Wait()

			select {
			case <-detachCh:
				detached = true
			default:
			}

			if takeoverEv != nil {
				ptyID := takeoverEv.GetPtyId()
				if ptyID == "" {
					ptyID = getActiveID()
				}
				reason := takeoverEv.GetReason()
				if reason == "" {
					reason = "session taken over by another client"
				}
				fmt.Fprintf(stderr, "\r\nPTY session %s was taken over: %s\r\n", ptyID, reason)
				return nil
			}

			if detached {
				fmt.Fprintf(stderr, "\r\nDetached from PTY session %s\r\n", getActiveID())
				return nil
			}

			if code := processExitToExitCode(exitEv); code != 0 {
				return &cliExitError{code: code, silent: true}
			}
			return nil
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&attachID, "attach", "", "Attach to an existing PTY session ID")
	flags.Uint32Var(&cols, "cols", 0, "Initial terminal columns (defaults to current TTY width or 80)")
	flags.Uint32Var(&rows, "rows", 0, "Initial terminal rows (defaults to current TTY height or 24)")
	flags.StringVar(&workDir, "workdir", "", "Working directory inside the sandbox")
	flags.StringArrayVar(&envFlags, "env", nil, "Environment variable in KEY=VALUE form (repeatable)")
	return cmd
}

func resolvePTYDimensions(term ptyTerminal, stdin io.Reader, flagCols, flagRows uint32) (cols, rows uint32) {
	cols = flagCols
	rows = flagRows
	if (cols == 0 || rows == 0) && term != nil {
		if sz, ok := term.Size(stdin); ok {
			if cols == 0 && sz.Cols > 0 {
				cols = sz.Cols
			}
			if rows == 0 && sz.Rows > 0 {
				rows = sz.Rows
			}
		}
	}
	if cols == 0 {
		cols = defaultPTYCols
	}
	if rows == 0 {
		rows = defaultPTYRows
	}
	return cols, rows
}
