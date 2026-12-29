package main

import (
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func (a *app) newEnvCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "env",
		Short: "Manage versioned rootfs environments and read-only ext4 images",
	}

	cmd.AddCommand(
		a.newEnvCreateCmd(),
		a.newEnvLsCmd(),
		a.newEnvInspectCmd(),
		a.newEnvPublishCmd(),
		a.newEnvVersionsCmd(),
		a.newEnvActivateCmd(),
		a.newEnvPrepareCmd(),
		a.newEnvPruneCmd(),
		a.newEnvRmCmd(),
	)

	return cmd
}

func (a *app) newEnvCreateCmd() *cobra.Command {
	var req api.CreateEnvRequest
	var layerSpecs []string
	var envOverrides []string

	cmd := &cobra.Command{
		Use:   "create [name]",
		Short: "Create an environment recipe (and optionally publish and activate v1)",
		Args:  cobra.MaximumNArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if len(args) == 1 && strings.TrimSpace(req.Name) == "" {
				req.Name = args[0]
			}
			if len(layerSpecs) > 0 {
				req.Layers = make([]api.LayerMountSpec, 0, len(layerSpecs))
				for _, raw := range layerSpecs {
					lm, err := parseLayerMountFlag(raw)
					if err != nil {
						return err
					}
					req.Layers = append(req.Layers, lm)
				}
			}
			if len(envOverrides) > 0 {
				envMap, err := parseKeyValueFlags(envOverrides)
				if err != nil {
					return err
				}
				req.EnvOverrides = envMap
			}
			resp, err := c.CreateEnv(cmd.Context(), req)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.Env.ID)
			}
			rows := [][2]string{
				{"ID", resp.Env.ID},
				{"NAME", dash(resp.Env.Name)},
				{"DESCRIPTION", dash(resp.Env.Description)},
				{"ACTIVE_VERSION", strconv.FormatInt(int64(resp.Env.ActiveVersion), 10)},
				{"LATEST_VERSION", strconv.FormatInt(int64(resp.Env.LatestVersion), 10)},
			}
			if resp.Version != nil {
				rows = append(rows, [2]string{"STACK_DIGEST", dash(resp.Version.StackDigest)})
			}
			return writeKV(a.deps.Stdout, rows)
		}),
	}
	cmd.Flags().StringVar(&req.ID, "id", "", "Optional recipe ID")
	cmd.Flags().StringVar(&req.Name, "name", "", "Environment recipe name")
	cmd.Flags().StringVar(&req.Description, "description", "", "Environment description")
	cmd.Flags().StringVar(&req.Rootfs, "rootfs", "", "Base rootfs layer ref (e.g. oci://ubuntu:24.04)")
	cmd.Flags().StringArrayVar(&layerSpecs, "layer", nil, "Additional layer ref (<ref> or <ref>:mount=/path,strategy=overwrite; repeatable)")
	cmd.Flags().StringVar(&req.OS, "os", "", "Target OS")
	cmd.Flags().StringVar(&req.Arch, "arch", "", "Target architecture")
	cmd.Flags().StringSliceVar(&envOverrides, "env", nil, "Override conflicting layer ENV key (KEY=VAL; repeatable)")
	cmd.Flags().StringVarP(&req.Message, "message", "m", "", "Initial version message")
	cmd.Flags().StringVar(&req.Author, "author", "", "Initial version author")
	return cmd
}

func (a *app) newEnvLsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List environment recipes",
		Args:    cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			envs, err := c.ListEnvs(cmd.Context())
			if err != nil {
				return err
			}
			return writeListOutput(
				a.deps.Stdout, a.jsonOut, a.quiet, envs,
				func(e api.EnvInfo) string { return e.Name },
				[]string{"ID", "NAME", "ACTIVE", "LATEST", "UPDATED_AT"},
				func(e api.EnvInfo) []string {
					return []string{
						e.ID,
						dash(e.Name),
						strconv.FormatInt(int64(e.ActiveVersion), 10),
						strconv.FormatInt(int64(e.LatestVersion), 10),
						formatTime(e.UpdatedAt),
					}
				},
			)
		}),
	}
}

func (a *app) newEnvInspectCmd() *cobra.Command {
	var version int32

	cmd := &cobra.Command{
		Use:   "inspect <id-or-name>",
		Short: "Inspect an environment recipe or a specific version",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if cmd.Flags().Changed("version") {
				ver, err := c.GetEnvVersion(cmd.Context(), args[0], version)
				if err != nil {
					return err
				}
				return a.printEnvVersion(ver)
			}
			rec, err := c.GetEnv(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return a.printEnv(rec)
		}),
	}
	cmd.Flags().Int32Var(&version, "version", 0, "Inspect a specific version number (0 resolves active version)")
	return cmd
}

func (a *app) newEnvPublishCmd() *cobra.Command {
	var req api.PublishEnvVersionRequest
	var layerSpecs []string
	var envOverrides []string

	cmd := &cobra.Command{
		Use:   "publish <id-or-name>",
		Short: "Publish a new version of an environment recipe",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if len(layerSpecs) > 0 {
				req.Layers = make([]api.LayerMountSpec, 0, len(layerSpecs))
				for _, raw := range layerSpecs {
					lm, err := parseLayerMountFlag(raw)
					if err != nil {
						return err
					}
					req.Layers = append(req.Layers, lm)
				}
			}
			if len(envOverrides) > 0 {
				envMap, err := parseKeyValueFlags(envOverrides)
				if err != nil {
					return err
				}
				req.EnvOverrides = envMap
			}
			ver, err := c.PublishEnvVersion(cmd.Context(), args[0], req)
			if err != nil {
				return err
			}
			return a.printEnvVersion(ver)
		}),
	}
	cmd.Flags().StringVar(&req.Rootfs, "rootfs", "", "Base rootfs layer ref (e.g. oci://ubuntu:24.04)")
	cmd.Flags().StringArrayVar(&layerSpecs, "layer", nil, "Additional layer ref (<ref> or <ref>:mount=/path,strategy=overwrite; repeatable)")
	cmd.Flags().StringVar(&req.OS, "os", "", "Target OS")
	cmd.Flags().StringVar(&req.Arch, "arch", "", "Target architecture")
	cmd.Flags().StringSliceVar(&envOverrides, "env", nil, "Override conflicting layer ENV key (KEY=VAL; repeatable)")
	cmd.Flags().BoolVar(&req.Activate, "activate", false, "Activate the newly published version immediately")
	cmd.Flags().StringVarP(&req.Message, "message", "m", "", "Version message")
	cmd.Flags().StringVar(&req.Author, "author", "", "Version author")
	return cmd
}

func (a *app) newEnvVersionsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "versions <id-or-name>",
		Short: "List all versions of an environment recipe",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			versions, err := c.ListEnvVersions(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return writeListOutput(
				a.deps.Stdout, a.jsonOut, a.quiet, versions,
				func(v api.EnvVersionInfo) string { return strconv.FormatInt(int64(v.Version), 10) },
				[]string{"VERSION", "STACK_DIGEST", "ROOTFS", "ABI", "MESSAGE", "CREATED_AT"},
				func(v api.EnvVersionInfo) []string {
					return []string{
						strconv.FormatInt(int64(v.Version), 10),
						shortDigest(v.StackDigest),
						dash(v.Rootfs),
						dash(v.DetectedABI),
						dash(v.Message),
						formatTime(v.CreatedAt),
					}
				},
			)
		}),
	}
}

func (a *app) newEnvActivateCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "activate <id-or-name> <version>",
		Short: "Activate or roll back an environment recipe to a version",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			parsed, err := strconv.ParseInt(strings.TrimSpace(args[1]), 10, 32)
			if err != nil || parsed <= 0 {
				return usageError("invalid version %q", args[1])
			}
			rec, err := c.ActivateEnvVersion(cmd.Context(), args[0], int32(parsed))
			if err != nil {
				return err
			}
			return a.printEnv(rec)
		}),
	}
}

func (a *app) newEnvPrepareCmd() *cobra.Command {
	var version int32

	cmd := &cobra.Command{
		Use:   "prepare <id-or-name>",
		Short: "Prepare the read-only ext4 image for the active or requested environment version",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			img, err := c.PrepareEnv(cmd.Context(), args[0], version)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, img)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, img.StackDigest)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"STACK_DIGEST", img.StackDigest},
				{"DISK_SIZE_BYTES", strconv.FormatInt(img.DiskSizeBytes, 10)},
				{"INODE_COUNT", strconv.FormatInt(img.InodeCount, 10)},
				{"DETECTED_ABI", dash(img.DetectedABI)},
				{"CACHE_HIT", strconv.FormatBool(img.CacheHit)},
				{"BLOBS", strconv.Itoa(len(img.BlobDigests))},
				{"CREATED_AT", formatTime(img.CreatedAt)},
				{"LAST_USED_AT", formatTime(img.LastUsedAt)},
			})
		}),
	}
	cmd.Flags().Int32Var(&version, "version", 0, "Version number to prepare (0 uses active version)")
	return cmd
}

func (a *app) newEnvPruneCmd() *cobra.Command {
	var req api.PruneEnvsRequest

	cmd := &cobra.Command{
		Use:   "prune",
		Short: "Prune unused cached environment images and unpacked blobs",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			resp, err := c.PruneEnvs(cmd.Context(), req)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, strconv.FormatInt(resp.FreedObjects, 10))
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"DELETED_IMAGES", strconv.FormatInt(resp.DeletedImages, 10)},
				{"DELETED_BLOBS", strconv.FormatInt(resp.DeletedBlobs, 10)},
				{"FREED_OBJECTS", strconv.FormatInt(resp.FreedObjects, 10)},
			})
		}),
	}
	cmd.Flags().IntVar(&req.KeepEntries, "keep", 0, "Keep at most N most recently used eligible images")
	cmd.Flags().StringVar(&req.MaxAge, "max-age", "", "Evict eligible images unused for longer than this duration (e.g. 24h)")
	cmd.Flags().BoolVar(&req.EvictAll, "all", false, "Evict all eligible cached images")
	cmd.Flags().BoolVar(&req.IncludeReferenced, "include-referenced", false, "Also allow evicting images still referenced by recipe versions")
	return cmd
}

func (a *app) newEnvRmCmd() *cobra.Command {
	return a.newSingleIDRmCmd("rm <id-or-name>", "Delete an environment recipe", (*client.Client).DeleteEnv)
}

func (a *app) printEnv(e api.EnvInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, e)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, e.ID)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"ID", e.ID},
		{"NAME", dash(e.Name)},
		{"DESCRIPTION", dash(e.Description)},
		{"ACTIVE_VERSION", strconv.FormatInt(int64(e.ActiveVersion), 10)},
		{"LATEST_VERSION", strconv.FormatInt(int64(e.LatestVersion), 10)},
		{"CREATED_AT", formatTime(e.CreatedAt)},
		{"UPDATED_AT", formatTime(e.UpdatedAt)},
	})
}

func (a *app) printEnvVersion(v api.EnvVersionInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, v)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, strconv.FormatInt(int64(v.Version), 10))
	}
	layerRefs := make([]string, len(v.Layers))
	for i, l := range v.Layers {
		layerRefs[i] = l.Ref
	}
	rows := [][2]string{
		{"RECIPE_ID", v.RecipeID},
		{"VERSION", strconv.FormatInt(int64(v.Version), 10)},
		{"STACK_DIGEST", dash(v.StackDigest)},
		{"ROOTFS", dash(v.Rootfs)},
		{"LAYERS", joinOrDash(layerRefs)},
		{"DETECTED_ABI", dash(v.DetectedABI)},
		{"MESSAGE", dash(v.Message)},
		{"AUTHOR", dash(v.Author)},
		{"CREATED_AT", formatTime(v.CreatedAt)},
	}
	if v.Runtime != nil {
		if len(v.Runtime.Path) > 0 {
			rows = append(rows, [2]string{"RUNTIME_PATH", strings.Join(v.Runtime.Path, ":")})
		}
		if v.Runtime.Workdir != "" {
			rows = append(rows, [2]string{"WORKDIR", v.Runtime.Workdir})
		}
		if v.Runtime.User != "" {
			rows = append(rows, [2]string{"USER", v.Runtime.User})
		}
	}
	return writeKV(a.deps.Stdout, rows)
}
