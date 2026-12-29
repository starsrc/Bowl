package main

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func (a *app) newVolumeCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "volume",
		Aliases: []string{"vol"},
		Short:   "Manage versioned volumes",
	}

	cmd.AddCommand(
		a.newVolumeCreateCmd(),
		a.newVolumeLsCmd(),
		a.newVolumeInspectCmd(),
		a.newVolumeQuotaCmd(),
		a.newVolumeRmCmd(),
		a.newVolumeBranchCmd(),
		a.newVolumeCommitCmd(),
		a.newVolumeLogCmd(),
		a.newVolumeResolveCmd(),
		a.newVolumeDiffCmd(),
		a.newVolumeMergeCmd(),
		a.newVolumeFSCmd(),
		a.newVolumeMountsCmd(),
	)

	return cmd
}

func (a *app) newVolumeCreateCmd() *cobra.Command {
	var req api.CreateVolumeRequest
	var layerSpecs []string
	var envOverrides []string

	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create a volume (empty or composed from rootfs + layers)",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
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
			resp, err := c.CreateVolume(cmd.Context(), req)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.Volume.ID)
			}
			rows := [][2]string{
				{"ID", resp.Volume.ID},
				{"NAME", dash(resp.Volume.Name)},
				{"KIND", dash(resp.Volume.Kind)},
				{"DEFAULT_BRANCH", dash(resp.Volume.DefaultBranch)},
				{"COMMIT_ID", dash(resp.Commit.ID)},
			}
			if len(resp.Volume.LayerRefs) > 0 {
				rows = append(rows, [2]string{"LAYERS", strings.Join(resp.Volume.LayerRefs, ", ")})
			}
			return writeKV(a.deps.Stdout, rows)
		}),
	}
	cmd.Flags().StringVar(&req.ID, "id", "", "Optional volume ID")
	cmd.Flags().StringVar(&req.Name, "name", "", "Volume name")
	cmd.Flags().StringVar(&req.Kind, "kind", "", "Volume kind (data|rootfs)")
	cmd.Flags().StringVar(&req.Rootfs, "rootfs", "", "Base rootfs layer ref (e.g. oci://ubuntu:24.04)")
	cmd.Flags().StringArrayVar(&layerSpecs, "layer", nil, "Additional layer ref (<ref> or <ref>:mount=/path,strategy=overwrite; repeatable)")
	cmd.Flags().StringVar(&req.OS, "os", "", "Target OS for layer composition")
	cmd.Flags().StringVar(&req.Arch, "arch", "", "Target architecture for layer composition")
	cmd.Flags().StringSliceVar(&envOverrides, "env", nil, "Override conflicting layer ENV key (KEY=VAL; repeatable)")
	cmd.Flags().StringVar(&req.DefaultBranch, "branch", "", "Default branch name")
	cmd.Flags().Int64Var(&req.Quota.MaxBytes, "max-bytes", 0, "Quota max bytes")
	cmd.Flags().Int64Var(&req.Quota.MaxFiles, "max-files", 0, "Quota max files")
	cmd.Flags().StringVarP(&req.Message, "message", "m", "", "Initial commit message")
	cmd.Flags().StringVar(&req.Author, "author", "", "Initial commit author")
	return cmd
}

func (a *app) newVolumeLsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List volumes",
		Args:    cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			vols, err := c.ListVolumes(cmd.Context())
			if err != nil {
				return err
			}
			return writeListOutput(
				a.deps.Stdout, a.jsonOut, a.quiet, vols,
				func(v api.VolumeInfo) string { return v.ID },
				[]string{"ID", "NAME", "KIND", "DEFAULT_BRANCH", "IMAGE", "CREATED_AT"},
				func(v api.VolumeInfo) []string {
					return []string{
						v.ID,
						dash(v.Name),
						dash(v.Kind),
						dash(v.DefaultBranch),
						dash(v.ImageRef),
						formatTime(v.CreatedAt),
					}
				},
			)
		}),
	}
}

func (a *app) newVolumeInspectCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <vol-id>",
		Short: "Inspect a volume",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			v, err := c.GetVolume(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return a.printVolume(v)
		}),
	}
}

func (a *app) newVolumeQuotaCmd() *cobra.Command {
	var maxBytes int64
	var maxFiles int64

	cmd := &cobra.Command{
		Use:   "quota <vol-id>",
		Short: "Update volume quota",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			v, err := c.UpdateVolumeQuota(cmd.Context(), args[0], api.UpdateQuotaRequest{
				MaxBytes: maxBytes,
				MaxFiles: maxFiles,
			})
			if err != nil {
				return err
			}
			return a.printVolume(v)
		}),
	}
	cmd.Flags().Int64Var(&maxBytes, "max-bytes", 0, "Quota max bytes")
	cmd.Flags().Int64Var(&maxFiles, "max-files", 0, "Quota max files")
	return cmd
}

func (a *app) newVolumeRmCmd() *cobra.Command {
	return a.newSingleIDRmCmd("rm <vol-id>", "Remove a volume", (*client.Client).DeleteVolume)
}

func (a *app) newVolumeBranchCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "branch",
		Aliases: []string{"br"},
		Short:   "Manage volume branches",
	}

	cmd.AddCommand(
		a.newVolumeBranchCreateCmd(),
		a.newVolumeBranchLsCmd(),
		a.newVolumeBranchInspectCmd(),
		a.newVolumeBranchResetCmd(),
		a.newVolumeBranchRmCmd(),
	)

	return cmd
}

func (a *app) newVolumeCommitCmd() *cobra.Command {
	var req api.VolumeCommitRequest

	cmd := &cobra.Command{
		Use:   "commit <vol-id>",
		Short: "Commit a volume branch's uncommitted changes",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ci, err := c.CommitVolume(cmd.Context(), args[0], req)
			if err != nil {
				return err
			}
			return a.printCommit(ci)
		}),
	}
	cmd.Flags().StringVar(&req.Branch, "branch", "", "Branch to commit (defaults to volume default branch)")
	cmd.Flags().StringVarP(&req.Message, "message", "m", "", "Commit message")
	cmd.Flags().StringVar(&req.Author, "author", "", "Commit author")
	return cmd
}

func (a *app) newVolumeBranchCreateCmd() *cobra.Command {
	var fromRef string

	cmd := &cobra.Command{
		Use:   "create <vol-id> <name> [from-ref]",
		Short: "Create a branch",
		Args:  cobra.RangeArgs(2, 3),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ref := fromRef
			if len(args) == 3 {
				ref = args[2]
			}
			br, err := c.CreateBranch(cmd.Context(), args[0], api.CreateBranchRequest{
				Name:    args[1],
				FromRef: ref,
			})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	cmd.Flags().StringVar(&fromRef, "from", "", "Source branch or commit ref")
	return cmd
}

func (a *app) newVolumeBranchLsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "ls <vol-id>",
		Aliases: []string{"list"},
		Short:   "List volume branches",
		Args:    cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			brs, err := c.ListBranches(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return writeListOutput(
				a.deps.Stdout, a.jsonOut, a.quiet, brs,
				func(b api.BranchInfo) string { return b.Name },
				[]string{"NAME", "COMMIT_ID", "UPDATED_AT"},
				func(b api.BranchInfo) []string {
					return []string{
						b.Name,
						dash(b.CommitID),
						formatTime(b.UpdatedAt),
					}
				},
			)
		}),
	}
}

func (a *app) newVolumeBranchInspectCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <vol-id> <name>",
		Short: "Inspect a branch",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			br, err := c.GetBranch(cmd.Context(), args[0], args[1])
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
}

func (a *app) newVolumeBranchResetCmd() *cobra.Command {
	var prune bool

	cmd := &cobra.Command{
		Use:   "reset <vol-id> <name> <target-ref>",
		Short: "Reset a branch to a target ref",
		Args:  cobra.ExactArgs(3),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			br, err := c.ResetBranch(cmd.Context(), args[0], api.ResetBranchRequest{
				Name:      args[1],
				TargetRef: args[2],
				Prune:     prune,
			})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	cmd.Flags().BoolVar(&prune, "prune", false, "Prune unreachable commits")
	return cmd
}

func (a *app) newVolumeBranchRmCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "rm <vol-id> <name>",
		Aliases: []string{"remove", "delete"},
		Short:   "Delete a branch",
		Args:    cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := c.DeleteBranch(cmd.Context(), args[0], args[1]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{
					"deleted":   true,
					"volume_id": args[0],
					"branch":    args[1],
				})
			}
			return writeQuiet(a.deps.Stdout, args[1])
		}),
	}
}

func (a *app) newVolumeLogCmd() *cobra.Command {
	var ref string
	var limit int
	var offset int

	cmd := &cobra.Command{
		Use:   "log <vol-id>",
		Short: "Show commit history",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			commits, err := c.LogCommits(cmd.Context(), args[0], ref, limit, offset)
			if err != nil {
				return err
			}
			return writeListOutput(
				a.deps.Stdout, a.jsonOut, a.quiet, commits,
				func(ci api.CommitInfo) string { return ci.ID },
				[]string{"ID", "AUTHOR", "MESSAGE", "CREATED_AT"},
				func(ci api.CommitInfo) []string {
					return []string{
						ci.ID,
						dash(ci.Author),
						dash(ci.Message),
						formatTime(ci.CreatedAt),
					}
				},
			)
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "", "Starting branch or commit ref")
	cmd.Flags().IntVar(&limit, "limit", 0, "Maximum number of commits")
	cmd.Flags().IntVar(&offset, "offset", 0, "Result offset")
	return cmd
}

func (a *app) newVolumeResolveCmd() *cobra.Command {
	var ref string

	cmd := &cobra.Command{
		Use:   "resolve <vol-id> [ref]",
		Short: "Resolve a ref to a commit",
		Args:  cobra.RangeArgs(1, 2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			targetRef := ref
			if len(args) == 2 && targetRef == "" {
				targetRef = args[1]
			}
			ci, err := c.ResolveRef(cmd.Context(), args[0], targetRef)
			if err != nil {
				return err
			}
			return a.printCommit(ci)
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "", "Branch or commit ref")
	return cmd
}

func (a *app) newVolumeDiffCmd() *cobra.Command {
	var subpath string

	cmd := &cobra.Command{
		Use:   "diff <vol-id> <base-ref> <target-ref>",
		Short: "Diff two volume refs",
		Args:  cobra.ExactArgs(3),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			entries, err := c.DiffVolume(cmd.Context(), args[0], args[1], args[2], subpath)
			if err != nil {
				return err
			}
			return writeListOutput(
				a.deps.Stdout, a.jsonOut, a.quiet, entries,
				func(e api.DiffEntryInfo) string { return e.Path },
				[]string{"KIND", "PATH", "OLD_KIND", "NEW_KIND"},
				func(e api.DiffEntryInfo) []string {
					return []string{
						dash(e.Kind),
						e.Path,
						dash(e.OldKind),
						dash(e.NewKind),
					}
				},
			)
		}),
	}
	cmd.Flags().StringVar(&subpath, "subpath", "", "Limit diff to subpath")
	return cmd
}

func (a *app) newVolumeMergeCmd() *cobra.Command {
	var req api.MergeRequest

	cmd := &cobra.Command{
		Use:   "merge <vol-id>",
		Short: "Merge a source ref into a target branch",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			resp, err := c.MergeVolume(cmd.Context(), args[0], req)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.Commit.ID)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"COMMIT_ID", dash(resp.Commit.ID)},
				{"FAST_FORWARD", strconv.FormatBool(resp.FastForward)},
				{"ALREADY_UP_TO_DATE", strconv.FormatBool(resp.AlreadyUpToDate)},
			})
		}),
	}
	cmd.Flags().StringVar(&req.TargetBranch, "target", "", "Target branch")
	cmd.Flags().StringVar(&req.SourceRef, "source", "", "Source branch or commit ref")
	cmd.Flags().StringVar(&req.Subpath, "subpath", "", "Optional subpath to merge")
	cmd.Flags().StringVar(&req.Strategy, "strategy", "", "Conflict strategy (fail|ours|theirs)")
	cmd.Flags().BoolVar(&req.NoFastForward, "no-ff", false, "Disable fast-forward merge")
	cmd.Flags().StringVarP(&req.Message, "message", "m", "", "Merge commit message")
	cmd.Flags().StringVar(&req.Author, "author", "", "Merge commit author")
	return cmd
}

func (a *app) newVolumeFSCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "fs",
		Short: "Read and write files inside a volume",
	}

	cmd.AddCommand(
		a.newVolumeFSLsCmd(),
		a.newVolumeFSStatCmd(),
		a.newVolumeFSCatCmd(),
		a.newVolumeFSWriteCmd(),
		a.newVolumeFSRmCmd(),
	)

	return cmd
}

func (a *app) newVolumeFSLsCmd() *cobra.Command {
	var ref string

	cmd := &cobra.Command{
		Use:     "ls <vol-id> [path]",
		Aliases: []string{"list"},
		Short:   "List directory entries in a volume",
		Args:    cobra.RangeArgs(1, 2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			path := "/"
			if len(args) == 2 {
				path = args[1]
			}
			entries, err := c.ReadDir(cmd.Context(), args[0], ref, path)
			if err != nil {
				return err
			}
			return writeListOutput(
				a.deps.Stdout, a.jsonOut, a.quiet, entries,
				func(e api.DirEntryInfo) string { return e.Name },
				[]string{"NAME", "KIND", "INO"},
				func(e api.DirEntryInfo) []string {
					return []string{
						e.Name,
						dash(e.Kind),
						strconv.FormatUint(e.Ino, 10),
					}
				},
			)
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "", "Branch or commit ref")
	return cmd
}

func (a *app) newVolumeFSStatCmd() *cobra.Command {
	var ref string

	cmd := &cobra.Command{
		Use:   "stat <vol-id> <path>",
		Short: "Stat a path in a volume",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			attr, err := c.StatPath(cmd.Context(), args[0], ref, args[1])
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, attr)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, strconv.FormatUint(attr.Ino, 10))
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"INO", strconv.FormatUint(attr.Ino, 10)},
				{"KIND", dash(attr.Kind)},
				{"MODE", fmt.Sprintf("0%o", attr.Mode)},
				{"UID", strconv.FormatUint(uint64(attr.UID), 10)},
				{"GID", strconv.FormatUint(uint64(attr.GID), 10)},
				{"NLINK", strconv.FormatUint(uint64(attr.Nlink), 10)},
				{"SIZE", strconv.FormatInt(attr.Size, 10)},
				{"MTIME", formatTime(attr.Mtime)},
			})
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "", "Branch or commit ref")
	return cmd
}

func (a *app) newVolumeFSCatCmd() *cobra.Command {
	var ref string

	cmd := &cobra.Command{
		Use:   "cat <vol-id> <path>",
		Short: "Stream raw file bytes to stdout",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			rc, err := c.ReadFile(cmd.Context(), args[0], ref, args[1])
			if err != nil {
				return err
			}
			defer rc.Close()
			_, err = io.Copy(a.deps.Stdout, rc)
			return err
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "", "Branch or commit ref")
	return cmd
}

func (a *app) newVolumeFSWriteCmd() *cobra.Command {
	var branch string
	var modeStr string
	var filePath string

	cmd := &cobra.Command{
		Use:   "write <vol-id> <path>",
		Short: "Write file bytes from stdin or local file into branch uncommitted upper tree",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			modeVal, err := strconv.ParseUint(modeStr, 8, 32)
			if err != nil || modeVal > 0o7777 {
				return usageError("invalid octal file mode %q", modeStr)
			}
			body := a.deps.Stdin
			if filePath != "" {
				f, err := os.Open(filePath)
				if err != nil {
					return err
				}
				defer f.Close()
				body = f
			}
			br, err := c.WriteFile(cmd.Context(), args[0], branch, args[1], body, client.PathWriteOptions{
				Mode: uint32(modeVal),
			})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	cmd.Flags().StringVar(&branch, "branch", "", "Target branch")
	cmd.Flags().StringVar(&modeStr, "mode", "0644", "Octal file mode")
	cmd.Flags().StringVarP(&filePath, "file", "f", "", "Read content from local file instead of stdin")
	return cmd
}

func (a *app) newVolumeFSRmCmd() *cobra.Command {
	var branch string

	cmd := &cobra.Command{
		Use:     "rm <vol-id> <path>",
		Aliases: []string{"remove", "delete"},
		Short:   "Remove a file or directory in a volume branch uncommitted upper tree",
		Args:    cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			br, err := c.DeletePath(cmd.Context(), args[0], branch, args[1])
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	cmd.Flags().StringVar(&branch, "branch", "", "Target branch")
	return cmd
}

func (a *app) newVolumeMountsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "mounts <vol-id>",
		Short: "List active volume mounts",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			mounts, err := c.ListMounts(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return writeListOutput(
				a.deps.Stdout, a.jsonOut, a.quiet, mounts,
				func(m api.MountInfo) string { return m.ID },
				[]string{"ID", "BRANCH", "MODE", "HOLDER_ID", "EXPIRES_AT"},
				func(m api.MountInfo) []string {
					return []string{
						m.ID,
						dash(m.Branch),
						dash(m.Mode),
						dash(m.HolderID),
						formatTime(m.ExpiresAt),
					}
				},
			)
		}),
	}
}

func (a *app) printVolume(v api.VolumeInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, v)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, v.ID)
	}
	rows := [][2]string{
		{"ID", v.ID},
		{"NAME", dash(v.Name)},
		{"KIND", dash(v.Kind)},
		{"IMAGE", dash(v.ImageRef)},
		{"LAYERS", joinOrDash(v.LayerRefs)},
		{"DEFAULT_BRANCH", dash(v.DefaultBranch)},
		{"MAX_BYTES", strconv.FormatInt(v.Quota.MaxBytes, 10)},
		{"MAX_FILES", strconv.FormatInt(v.Quota.MaxFiles, 10)},
		{"CREATED_AT", formatTime(v.CreatedAt)},
		{"UPDATED_AT", formatTime(v.UpdatedAt)},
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

func (a *app) printBranch(br api.BranchInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, br)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, br.Name)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"VOLUME_ID", br.VolumeID},
		{"NAME", br.Name},
		{"COMMIT_ID", dash(br.CommitID)},
		{"HAS_UNCOMMITTED_UPPER", strconv.FormatBool(br.HasUncommittedUpper)},
		{"UPPER_BYTES", strconv.FormatInt(br.UpperBytes, 10)},
		{"UPPER_FILES", strconv.FormatInt(br.UpperFiles, 10)},
		{"CREATED_AT", formatTime(br.CreatedAt)},
		{"UPDATED_AT", formatTime(br.UpdatedAt)},
	})
}

func (a *app) printCommit(ci api.CommitInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, ci)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, ci.ID)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"ID", ci.ID},
		{"VOLUME_ID", dash(ci.VolumeID)},
		{"PARENTS", joinOrDash(ci.ParentIDs)},
		{"MESSAGE", dash(ci.Message)},
		{"AUTHOR", dash(ci.Author)},
		{"BYTES", strconv.FormatInt(ci.Usage.Bytes, 10)},
		{"FILES", strconv.FormatInt(ci.Usage.Files, 10)},
		{"CREATED_AT", formatTime(ci.CreatedAt)},
	})
}
