package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/mcp"
	"github.com/starsrc/bowl/internal/rpc"
	"github.com/starsrc/bowl/internal/version"
)

const (
	envMCPHTTPToken = "BOWL_MCP_HTTP_TOKEN"
)

func parseMCPTransport(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "stdio":
		return "stdio", nil
	case "http":
		return "http", nil
	default:
		return "", fmt.Errorf("invalid --transport %q: must be stdio or http", raw)
	}
}

func newMCPCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		transport      string
		listenAddr     string
		httpToken      string
		allowedOrigins []string
	)

	cmd := &cobra.Command{
		Use:   "mcp",
		Short: "Run the native Bowl Model Context Protocol (MCP) server",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			mode, err := parseMCPTransport(transport)
			if err != nil {
				return usageExitErr(err, false)
			}

			resolvedHTTPToken := httpToken
			if resolvedHTTPToken == "" {
				resolvedHTTPToken = os.Getenv(envMCPHTTPToken)
			}

			computeClient, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(computeClient)

			storageClient, exitCode, err := rt.newDiskStorageClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseIdleConnections(storageClient)

			srv := mcp.NewServer(mcp.Config{
				Compute:        computeClient,
				Storage:        storageClient,
				HTTPAuthToken:  resolvedHTTPToken,
				AllowedOrigins: allowedOrigins,
				ServerVersion:  version.Version,
			})

			baseCtx := rt.mcpCtx
			if baseCtx == nil {
				baseCtx = context.Background()
			}
			ctx, stop := signal.NotifyContext(baseCtx, os.Interrupt, syscall.SIGTERM)
			defer stop()

			switch mode {
			case "stdio":
				in := rt.diskStdin
				if in == nil {
					in = os.Stdin
				}
				if serveErr := srv.ServeStdio(ctx, in, cmd.OutOrStdout()); serveErr != nil {
					return runtimeExitErr(fmt.Errorf("mcp stdio server failed: %w", serveErr))
				}
				return nil
			case "http":
				addr := strings.TrimSpace(listenAddr)
				if addr == "" {
					addr = mcp.DefaultListenAddr
				}
				if serveErr := srv.ServeHTTP(ctx, addr); serveErr != nil {
					return runtimeExitErr(fmt.Errorf("mcp http server failed: %w", serveErr))
				}
				return nil
			default:
				return usageExitErr(fmt.Errorf("invalid --transport %q: must be stdio or http", transport), false)
			}
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&transport, "transport", "stdio", "MCP transport mode: stdio or http")
	flags.StringVar(&listenAddr, "listen", mcp.DefaultListenAddr, "Listen address for Streamable HTTP transport")
	flags.StringVar(&httpToken, "http-token", "", "Optional Bearer authentication token for HTTP mode, defaults to $BOWL_MCP_HTTP_TOKEN")
	flags.StringArrayVar(&allowedOrigins, "allow-origin", nil, "Additional allowed Origin header for HTTP mode (repeatable)")
	return cmd
}
