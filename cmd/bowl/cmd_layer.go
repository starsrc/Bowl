package main

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func (a *app) newLayerCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "layer",
		Short: "Manage OCI 1.1 layers (rootfs, tool, data)",
	}

	var pullReq api.PullLayerRequest
	pullCmd := &cobra.Command{
		Use:   "pull <ref>",
		Short: "Pull an OCI image, Bowl layer artifact, or GitHub Release (.oci.tar)",
		Args:  cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			pullReq.Ref = args[0]
			info, err := c.PullLayer(cmd.Context(), pullReq)
			if err != nil {
				return err
			}
			return a.printLayer(info)
		}),
	}
	pullCmd.Flags().StringVar(&pullReq.OS, "os", "", "Target OS (default: linux)")
	pullCmd.Flags().StringVar(&pullReq.Arch, "arch", "", "Target architecture (default: host arch)")
	pullCmd.Flags().BoolVar(&pullReq.PlainHTTP, "plain-http", false, "Use plain HTTP for registry communication")
	pullCmd.Flags().StringVar(&pullReq.Username, "username", "", "Registry username")
	pullCmd.Flags().StringVar(&pullReq.Password, "password", "", "Registry password")

	var (
		kind       string
		includeAll bool
	)
	lsCmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List cached layers",
		Args:    cobra.NoArgs,
		RunE: a.exec(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			items, err := c.ListLayers(cmd.Context(), kind, includeAll)
			if err != nil {
				return err
			}
			return a.printLayerList(items)
		}),
	}
	lsCmd.Flags().StringVar(&kind, "kind", "", "Filter by kind (rootfs|tool|data)")
	lsCmd.Flags().BoolVar(&includeAll, "all", false, "Include internal cache:// layers")

	var (
		buildFile     string
		buildContext  string
		buildTarget   string
		buildPlatform string
		buildNoCache  bool
	)
	buildCmd := &cobra.Command{
		Use:   "build",
		Short: "Build named layer(s) from an Envfile",
		Args:  cobra.NoArgs,
		RunE: a.exec(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			osName, arch, err := parsePlatformFlag(buildPlatform)
			if err != nil {
				return err
			}
			envfile, ctxTar, err := readEnvfileAndContext(a.deps.stdin, buildFile, buildContext)
			if err != nil {
				return err
			}
			if ctxTar != nil {
				defer ctxTar.Close()
			}
			items, err := c.BuildLayers(cmd.Context(), api.BuildLayersRequest{
				Envfile: envfile,
				Target:  buildTarget,
				OS:      osName,
				Arch:    arch,
				NoCache: buildNoCache,
			}, ctxTar)
			if err != nil {
				return err
			}
			return a.printLayerList(items)
		}),
	}
	buildCmd.Flags().StringVarP(&buildFile, "file", "f", "", "Path to Envfile (defaults to stdin)")
	buildCmd.Flags().StringVar(&buildContext, "context", "", "Build context directory for COPY sources")
	buildCmd.Flags().StringVar(&buildTarget, "target", "", "Build only the specified AS <ref> block")
	buildCmd.Flags().StringVar(&buildPlatform, "platform", "", "Target platform (<os>/<arch>)")
	buildCmd.Flags().BoolVar(&buildNoCache, "no-cache", false, "Bypass build block cache")

	var inspectPlatform string
	inspectCmd := &cobra.Command{
		Use:   "inspect <ref>",
		Short: "Inspect a cached layer artifact",
		Args:  cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			osName, arch, err := parsePlatformFlag(inspectPlatform)
			if err != nil {
				return err
			}
			info, err := c.GetLayer(cmd.Context(), args[0], osName, arch)
			if err != nil {
				return err
			}
			return a.printLayer(info)
		}),
	}
	inspectCmd.Flags().StringVar(&inspectPlatform, "platform", "", "Target platform (<os>/<arch>)")

	var pushReq api.PushLayerRequest
	pushCmd := &cobra.Command{
		Use:   "push <local-ref> <target-ref>",
		Short: "Push a cached Bowl layer artifact to an OCI 1.1 registry",
		Args:  cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			pushReq.LocalRef = args[0]
			pushReq.TargetRef = args[1]
			resp, err := c.PushLayer(cmd.Context(), pushReq)
			if err != nil {
				return err
			}
			return a.writeKV(resp, resp.Digest, [][2]string{
				{"TARGET_REF", resp.TargetRef},
				{"DIGEST", resp.Digest},
			})
		}),
	}
	pushCmd.Flags().BoolVar(&pushReq.PlainHTTP, "plain-http", false, "Use plain HTTP for registry communication")
	pushCmd.Flags().StringVar(&pushReq.Username, "username", "", "Registry username")
	pushCmd.Flags().StringVar(&pushReq.Password, "password", "", "Registry password")

	var rmPlatform string
	rmCmd := &cobra.Command{
		Use:     "rm <ref>",
		Aliases: []string{"remove", "delete"},
		Short:   "Remove a cached layer reference",
		Args:    cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			osName, arch, err := parsePlatformFlag(rmPlatform)
			if err != nil {
				return err
			}
			if err := c.DeleteLayer(cmd.Context(), args[0], osName, arch); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.stdout, map[string]any{"deleted": true, "id": args[0]})
			}
			_, err = fmt.Fprintln(a.deps.stdout, args[0])
			return err
		}),
	}
	rmCmd.Flags().StringVar(&rmPlatform, "platform", "", "Target platform (<os>/<arch>)")

	var pruneCache bool
	pruneCmd := &cobra.Command{
		Use:   "prune",
		Short: "Garbage-collect unreferenced layer artifacts and blobs",
		Args:  cobra.NoArgs,
		RunE: a.exec(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			resp, err := c.PruneLayers(cmd.Context(), pruneCache)
			if err != nil {
				return err
			}
			return a.writeKV(resp, strconv.FormatInt(resp.ReclaimedBytes, 10), [][2]string{
				{"DELETED_ARTIFACTS", strconv.FormatInt(resp.DeletedArtifacts, 10)},
				{"DELETED_BLOBS", strconv.FormatInt(resp.DeletedBlobs, 10)},
				{"RECLAIMED_BYTES", strconv.FormatInt(resp.ReclaimedBytes, 10)},
			})
		}),
	}
	pruneCmd.Flags().BoolVar(&pruneCache, "cache", false, "Also prune internal cache:// layer references")

	cmd.AddCommand(
		pullCmd,
		lsCmd,
		inspectCmd,
		buildCmd,
		pushCmd,
		&cobra.Command{
			Use:   "export <ref> <dest.oci.tar>",
			Short: "Export a cached layer as a portable OCI Image Layout archive (.oci.tar)",
			Args:  cobra.ExactArgs(2),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				absDest, err := filepath.Abs(args[1])
				if err != nil {
					return err
				}
				if err := c.ExportLayer(cmd.Context(), api.ExportLayerRequest{
					Ref:      args[0],
					DestPath: absDest,
				}); err != nil {
					return err
				}
				return a.writeKV(
					map[string]string{"ref": args[0], "dest_path": absDest},
					absDest,
					[][2]string{{"REF", args[0]}, {"DEST_PATH", absDest}},
				)
			}),
		},
		rmCmd,
		pruneCmd,
	)

	return cmd
}

func (a *app) printLayerList(items []api.LayerInfo) error {
	return writeListOutput(
		a, items,
		func(l api.LayerInfo) string {
			if len(l.Refs) > 0 {
				return l.Refs[0]
			}
			return l.Digest
		},
		[]string{"REF", "KIND", "PLATFORM", "NAME", "VERSION", "PREFIX", "SIZE", "DIGEST"},
		func(l api.LayerInfo) []string {
			ref := l.Digest
			if len(l.Refs) > 0 {
				ref = l.Refs[0]
			}
			dgst := dash(l.Digest)
			if len(l.Digest) > 19 {
				dgst = l.Digest[:19]
			}
			return []string{
				ref,
				dash(l.Kind),
				formatPlatform(l.Compat.OS, l.Compat.Arch),
				dash(l.Name),
				dash(l.Version),
				dash(l.Prefix),
				strconv.FormatInt(l.TotalSize, 10),
				dgst,
			}
		},
	)
}

func (a *app) printLayer(l api.LayerInfo) error {
	compat := formatPlatform(l.Compat.OS, l.Compat.Arch)
	if l.Compat.ABI != "" {
		compat += " (" + l.Compat.ABI + ")"
	}
	rows := [][2]string{
		{"DIGEST", l.Digest},
		{"KIND", dash(l.Kind)},
		{"NAME", dash(l.Name)},
		{"VERSION", dash(l.Version)},
		{"PREFIX", dash(l.Prefix)},
		{"COMPAT", compat},
		{"DETECTED_ABI", dash(l.DetectedABI)},
		{"TOTAL_SIZE", strconv.FormatInt(l.TotalSize, 10)},
		{"REFS", dash(strings.Join(l.Refs, ","))},
		{"CREATED_AT", formatTime(l.CreatedAt)},
	}
	if l.Runtime != nil {
		if len(l.Runtime.Path) > 0 {
			rows = append(rows, [2]string{"RUNTIME_PATH", strings.Join(l.Runtime.Path, ":")})
		}
		if l.Runtime.Workdir != "" {
			rows = append(rows, [2]string{"WORKDIR", l.Runtime.Workdir})
		}
		if l.Runtime.User != "" {
			rows = append(rows, [2]string{"USER", l.Runtime.User})
		}
	}
	return a.writeKV(l, l.Digest, rows)
}
