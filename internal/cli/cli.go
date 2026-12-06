package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/hostuds"
	"github.com/starsrc/bowl/internal/version"
)

const (
	EnvDiskID     = "BOWL_DISK"
	defaultBranch = "main"
)

type cliRuntime struct {
	diskHTTPClient    *http.Client
	computeHTTPClient *http.Client
	diskStdin         io.Reader
	mcpCtx            context.Context
	ptyTerm           ptyTerminal

	hostMountClientFn func(socketPath string) *hostuds.Client

	mountInfoPath     string
	mountInfoLstat    func(string) (os.FileInfo, error)
	mountInfoReadlink func(string) (string, error)

	statsReadFile    func(string) ([]byte, error)
	localFUSEUnmount func(ctx context.Context, mountPoint string, force bool) error
}

func defaultCLIRuntime() *cliRuntime {
	return &cliRuntime{
		diskStdin: os.Stdin,
		ptyTerm:   defaultPTYTerminal(),

		hostMountClientFn: hostuds.NewClient,

		mountInfoPath:     "/proc/self/mountinfo",
		mountInfoLstat:    os.Lstat,
		mountInfoReadlink: os.Readlink,

		statsReadFile:    os.ReadFile,
		localFUSEUnmount: runLocalFUSEUnmount,
	}
}

type rootOptions struct {
	endpoint string
	token    string
	jsonOut  bool
	diskID   string
}

type cliExitError struct {
	code      int
	err       error
	silent    bool
	showUsage bool
}

func (e *cliExitError) Error() string {
	if e.err != nil {
		return e.err.Error()
	}
	return ""
}

func (e *cliExitError) Unwrap() error {
	return e.err
}

func usageExitErr(err error, showUsage bool) error {
	return &cliExitError{code: 2, err: err, showUsage: showUsage}
}

func runtimeExitErr(err error) error {
	return &cliExitError{code: 1, err: err}
}

func resolveDiskScope(flagVal string) (string, error) {
	raw := strings.TrimSpace(flagVal)
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv(EnvDiskID))
	}
	if raw == "" {
		return "", fmt.Errorf("disk ID is required: pass -d/--disk or set %s", EnvDiskID)
	}
	return parseNonNilUUID(raw, "disk-id")
}

func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print client version information",
		Args:  cobra.NoArgs,
		Run: func(cmd *cobra.Command, _ []string) {
			fmt.Fprintf(cmd.OutOrStdout(), "bowl version %s\n", version.Version)
		},
	}
}

func newRootCmd(rt *cliRuntime, args []string, stdout, stderr io.Writer) *cobra.Command {
	rootOpts := &rootOptions{}

	rootCmd := &cobra.Command{
		Use:           "bowl",
		Short:         "Distributed virtual disk Linux FUSE client",
		Version:       version.Version,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args: func(cmd *cobra.Command, posArgs []string) error {
			if len(posArgs) > 0 {
				return fmt.Errorf("unknown command %q for %q", posArgs[0], cmd.CommandPath())
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			fmt.Fprint(cmd.ErrOrStderr(), cmd.UsageString())
			return &cliExitError{code: 2, silent: true}
		},
	}

	pflags := rootCmd.PersistentFlags()
	pflags.StringVar(&rootOpts.endpoint, "endpoint", "", "StorageService base URL, defaults to $BOWL_STORAGE_ENDPOINT or http://127.0.0.1:9000")
	pflags.StringVar(&rootOpts.token, "token", "", "Bearer authentication token for StorageService, defaults to $BOWL_TOKEN")
	pflags.BoolVar(&rootOpts.jsonOut, "json", false, "Output result in JSON format")
	pflags.StringVarP(&rootOpts.diskID, "disk", "d", "", "Target virtual disk UUID, defaults to $BOWL_DISK")

	rootCmd.SetOut(stdout)
	rootCmd.SetErr(stderr)
	if args == nil {
		args = []string{}
	}
	rootCmd.SetArgs(args)

	rootCmd.AddCommand(
		newDiskCmd(rt, rootOpts),
		newSandboxCmd(rt, rootOpts),
		newBranchCmd(rt, rootOpts),
		newCommitCmd(rt, rootOpts),
		newLeaseCmd(rt, rootOpts),
		newDiffCmd(rt, rootOpts),
		newBlkCmd(rt, rootOpts),
		newMountCmd(rt, rootOpts),
		newUmountCmd(rt, rootOpts),
		newStatsCmd(rt, rootOpts),
		newMCPCmd(rt, rootOpts),
		newVersionCmd(),
	)

	return rootCmd
}

func Execute(args []string, stdout, stderr io.Writer) int {
	return executeWithRuntime(defaultCLIRuntime(), args, stdout, stderr)
}

func executeWithRuntime(rt *cliRuntime, args []string, stdout, stderr io.Writer) int {
	if rt == nil {
		rt = defaultCLIRuntime()
	}
	rootCmd := newRootCmd(rt, args, stdout, stderr)
	executedCmd, err := rootCmd.ExecuteC()
	if err == nil {
		return 0
	}

	if exitErr, ok := errors.AsType[*cliExitError](err); ok {
		if !exitErr.silent && exitErr.err != nil {
			fmt.Fprintf(stderr, "Error: %v\n", exitErr.err)
		}
		if exitErr.showUsage && executedCmd != nil {
			fmt.Fprintf(stderr, "\n%s", executedCmd.UsageString())
		}
		return exitErr.code
	}

	fmt.Fprintf(stderr, "Error: %v\n", err)
	if executedCmd != nil {
		fmt.Fprintf(stderr, "\n%s", executedCmd.UsageString())
	}
	return 2
}
