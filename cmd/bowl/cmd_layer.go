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

	cmd.AddCommand(
		a.newLayerPullCmd(),
		a.newLayerLsCmd(),
		a.newLayerInspectCmd(),
		a.newLayerPackCmd(),
		a.newLayerExtractCmd(),
		a.newLayerPushCmd(),
		a.newLayerExportCmd(),
		a.newLayerRmCmd(),
		a.newLayerPruneCmd(),
	)

	return cmd
}

func (a *app) newLayerPullCmd() *cobra.Command {
	var req api.PullLayerRequest

	cmd := &cobra.Command{
		Use:   "pull <ref>",
		Short: "Pull an OCI image, Bowl layer artifact, or GitHub Release (.oci.tar)",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			req.Ref = args[0]
			info, err := c.PullLayer(cmd.Context(), req)
			if err != nil {
				return err
			}
			return a.printLayer(info)
		}),
	}
	cmd.Flags().StringVar(&req.OS, "os", "", "Target OS (default: linux)")
	cmd.Flags().StringVar(&req.Arch, "arch", "", "Target architecture (default: host arch)")
	cmd.Flags().BoolVar(&req.PlainHTTP, "plain-http", false, "Use plain HTTP for registry communication")
	cmd.Flags().StringVar(&req.Username, "username", "", "Registry username")
	cmd.Flags().StringVar(&req.Password, "password", "", "Registry password")
	return cmd
}

func (a *app) newLayerLsCmd() *cobra.Command {
	var kind string

	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List cached layers",
		Args:    cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			items, err := c.ListLayers(cmd.Context(), kind)
			if err != nil {
				return err
			}
			return writeListOutput(
				a.deps.Stdout, a.jsonOut, a.quiet, items,
				func(l api.LayerInfo) string {
					if len(l.Refs) > 0 {
						return l.Refs[0]
					}
					return l.Digest
				},
				[]string{"REF", "KIND", "NAME", "VERSION", "PREFIX", "SIZE", "DIGEST"},
				func(l api.LayerInfo) []string {
					ref := l.Digest
					if len(l.Refs) > 0 {
						ref = l.Refs[0]
					}
					return []string{
						ref,
						dash(l.Kind),
						dash(l.Name),
						dash(l.Version),
						dash(l.Prefix),
						strconv.FormatInt(l.TotalSize, 10),
						shortDigest(l.Digest),
					}
				},
			)
		}),
	}
	cmd.Flags().StringVar(&kind, "kind", "", "Filter by kind (rootfs|tool|data)")
	return cmd
}

func (a *app) newLayerInspectCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <ref>",
		Short: "Inspect a cached layer artifact",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			info, err := c.GetLayer(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return a.printLayer(info)
		}),
	}
}

func (a *app) newLayerPackCmd() *cobra.Command {
	var manifestPath string
	var targetRef string

	cmd := &cobra.Command{
		Use:   "pack [dir]",
		Short: "Pack a local directory with bowl-layer.yaml into a Bowl OCI 1.1 layer",
		Args:  cobra.MaximumNArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			dir := "."
			if len(args) == 1 {
				dir = args[0]
			}
			absDir, err := filepath.Abs(dir)
			if err != nil {
				return err
			}
			var absManifest string
			if strings.TrimSpace(manifestPath) != "" {
				absManifest, err = filepath.Abs(manifestPath)
				if err != nil {
					return err
				}
			}
			info, err := c.PackLayer(cmd.Context(), api.PackLayerRequest{
				Dir:          absDir,
				ManifestPath: absManifest,
				Ref:          targetRef,
			})
			if err != nil {
				return err
			}
			return a.printLayer(info)
		}),
	}
	cmd.Flags().StringVarP(&manifestPath, "manifest", "f", "", "Path to bowl-layer.yaml (default: <dir>/bowl-layer.yaml)")
	cmd.Flags().StringVar(&targetRef, "ref", "", "Optional target local ref (default: local://<name>:<version>)")
	return cmd
}

func (a *app) newLayerExtractCmd() *cobra.Command {
	var req api.ExtractLayerRequest
	var pathEntries []string
	var envEntries []string

	cmd := &cobra.Command{
		Use:   "extract <vol-id>",
		Short: "Extract a Bowl OCI 1.1 layer from a volume commit (whole, subpath, or diff)",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			req.VolumeID = args[0]
			if len(pathEntries) > 0 || len(envEntries) > 0 {
				envMap, err := parseKeyValueFlags(envEntries)
				if err != nil {
					return err
				}
				req.Runtime = &api.LayerRuntimeInfo{
					Path: pathEntries,
					Env:  envMap,
				}
			}
			info, err := c.ExtractLayer(cmd.Context(), req)
			if err != nil {
				return err
			}
			return a.printLayer(info)
		}),
	}
	cmd.Flags().StringVar(&req.Ref, "ref", "main", "Source branch or commit ref")
	cmd.Flags().StringVar(&req.BaseRef, "base-ref", "", "Base branch or commit ref (for diff mode)")
	cmd.Flags().StringVar(&req.Mode, "mode", "whole", "Extract mode (whole|subpath|diff)")
	cmd.Flags().StringVar(&req.Subpath, "subpath", "", "Subpath to extract (required for subpath mode)")
	cmd.Flags().StringVar(&req.Kind, "kind", "", "Layer kind (rootfs|tool|data)")
	cmd.Flags().StringVar(&req.Name, "name", "", "Layer name (required)")
	cmd.Flags().StringVar(&req.Version, "version", "", "Layer version (required)")
	cmd.Flags().StringVar(&req.Prefix, "prefix", "", "Target prefix")
	cmd.Flags().StringVar(&req.Compat.OS, "os", "", "Target OS")
	cmd.Flags().StringVar(&req.Compat.Arch, "arch", "", "Target architecture")
	cmd.Flags().StringVar(&req.Compat.ABI, "abi", "", "Target ABI (static|glibc|musl|any)")
	cmd.Flags().StringSliceVar(&pathEntries, "path", nil, "Runtime PATH entries (repeatable)")
	cmd.Flags().StringSliceVar(&envEntries, "env", nil, "Runtime ENV entries KEY=VAL (repeatable)")
	cmd.Flags().StringVar(&req.Compression, "compression", "", "Compression algorithm (zstd|gzip)")
	cmd.Flags().StringVar(&req.TargetRef, "target-ref", "", "Optional target local ref")
	return cmd
}

func (a *app) newLayerPushCmd() *cobra.Command {
	var req api.PushLayerRequest

	cmd := &cobra.Command{
		Use:   "push <local-ref> <target-ref>",
		Short: "Push a cached Bowl layer artifact to an OCI 1.1 registry",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			req.LocalRef = args[0]
			req.TargetRef = args[1]
			resp, err := c.PushLayer(cmd.Context(), req)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.Digest)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"TARGET_REF", resp.TargetRef},
				{"DIGEST", resp.Digest},
			})
		}),
	}
	cmd.Flags().BoolVar(&req.PlainHTTP, "plain-http", false, "Use plain HTTP for registry communication")
	cmd.Flags().StringVar(&req.Username, "username", "", "Registry username")
	cmd.Flags().StringVar(&req.Password, "password", "", "Registry password")
	return cmd
}

func (a *app) newLayerExportCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "export <ref> <dest.oci.tar>",
		Short: "Export a cached layer as a portable OCI Image Layout archive (.oci.tar)",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			absDest, err := filepath.Abs(args[1])
			if err != nil {
				return err
			}
			resp, err := c.ExportLayer(cmd.Context(), api.ExportLayerRequest{
				Ref:      args[0],
				DestPath: absDest,
			})
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.DestPath)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"REF", resp.Ref},
				{"DEST_PATH", resp.DestPath},
			})
		}),
	}
}

func (a *app) newLayerRmCmd() *cobra.Command {
	return a.newSingleIDRmCmd("rm <ref>", "Remove a cached layer reference", (*client.Client).DeleteLayer)
}

func (a *app) newLayerPruneCmd() *cobra.Command {
	var req api.PruneLayersRequest

	cmd := &cobra.Command{
		Use:   "prune",
		Short: "Garbage-collect unreferenced layer blobs and optional compose cache entries",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			resp, err := c.PruneLayers(cmd.Context(), req)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, strconv.FormatInt(resp.ReclaimedBytes, 10))
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"DELETED_ARTIFACTS", strconv.FormatInt(resp.DeletedArtifacts, 10)},
				{"DELETED_BLOBS", strconv.FormatInt(resp.DeletedBlobs, 10)},
				{"RECLAIMED_BYTES", strconv.FormatInt(resp.ReclaimedBytes, 10)},
				{"EVICTED_COMPOSE_ENTRIES", strconv.FormatInt(resp.EvictedComposeEntries, 10)},
			})
		}),
	}
	cmd.Flags().BoolVar(&req.EvictComposeCache, "compose-cache", false, "Also evict cached composed trees")
	cmd.Flags().IntVar(&req.KeepComposeEntries, "keep-compose", 0, "Number of most recent compose cache entries to keep")
	return cmd
}

func (a *app) printLayer(l api.LayerInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, l)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, l.Digest)
	}
	compat := fmt.Sprintf("%s/%s", dash(l.Compat.OS), dash(l.Compat.Arch))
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
		{"REFS", joinOrDash(l.Refs)},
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
	return writeKV(a.deps.Stdout, rows)
}

func shortDigest(d string) string {
	if len(d) <= 19 {
		return dash(d)
	}
	return d[:19]
}

func parseKeyValueFlags(items []string) (map[string]string, error) {
	if len(items) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(items))
	for _, item := range items {
		k, v, ok := strings.Cut(item, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			return nil, usageError("invalid KEY=VALUE entry %q", item)
		}
		out[k] = v
	}
	return out, nil
}

func parseLayerMountFlag(raw string) (api.LayerMountSpec, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return api.LayerMountSpec{}, usageError("layer ref must not be empty")
	}
	if idx := strings.Index(s, ":mount="); idx > 0 {
		return parseLayerMountOptions(s[:idx], s[idx+1:])
	}
	if idx := strings.Index(s, ":strategy="); idx > 0 {
		return parseLayerMountOptions(s[:idx], s[idx+1:])
	}
	return api.LayerMountSpec{Ref: s}, nil
}

func parseLayerMountOptions(ref, optStr string) (api.LayerMountSpec, error) {
	spec := api.LayerMountSpec{Ref: strings.TrimSpace(ref)}
	if spec.Ref == "" {
		return api.LayerMountSpec{}, usageError("layer ref must not be empty")
	}
	for part := range strings.SplitSeq(optStr, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			return api.LayerMountSpec{}, usageError("invalid layer option %q", part)
		}
		switch strings.TrimSpace(k) {
		case "mount", "mount_path":
			spec.MountPath = strings.TrimSpace(v)
		case "strategy":
			spec.Strategy = strings.TrimSpace(v)
		default:
			return api.LayerMountSpec{}, usageError("unknown layer option %q", k)
		}
	}
	return spec, nil
}
