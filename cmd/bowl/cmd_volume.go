package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

type fuseMountOptions struct {
	VolumeID   string
	Branch     string
	CommitID   string
	Mode       string
	Mountpoint string
	AllowOther bool
	Foreground bool
}

type mountOutput struct {
	api.MountInfo
	PID int `json:"pid,omitempty"`
}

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
		a.newVolumeForkCmd(),
		a.newVolumeCommitCmd(),
		a.newVolumeLogCmd(),
		a.newVolumeResolveCmd(),
		a.newVolumeDiffCmd(),
		a.newVolumeMergeCmd(),
		a.newVolumeFSCmd(),
		a.newVolumeMountsCmd(),
		a.newVolumeMountCmd(),
		a.newVolumeUmountCmd(),
	)

	return cmd
}

func (a *app) newVolumeCreateCmd() *cobra.Command {
	var req api.CreateVolumeRequest

	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create a mutable versioned volume",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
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
			return writeKV(a.deps.Stdout, [][2]string{
				{"ID", resp.Volume.ID},
				{"NAME", dash(resp.Volume.Name)},
				{"DEFAULT_BRANCH", dash(resp.Volume.DefaultBranch)},
				{"COMMIT_ID", dash(resp.Commit.ID)},
			})
		}),
	}
	cmd.Flags().StringVar(&req.Name, "name", "", "Volume name")
	cmd.Flags().Int64Var(&req.Quota.MaxBytes, "max-bytes", 0, "Quota max bytes")
	cmd.Flags().Int64Var(&req.Quota.MaxFiles, "max-files", 0, "Quota max files")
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
				[]string{"ID", "NAME", "DEFAULT_BRANCH", "CREATED_AT"},
				func(v api.VolumeInfo) []string {
					return []string{
						v.ID,
						dash(v.Name),
						dash(v.DefaultBranch),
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

func (a *app) newVolumeForkCmd() *cobra.Command {
	var fromRef string

	cmd := &cobra.Command{
		Use:   "fork <vol-id> <name> [from-ref]",
		Short: "Fork a volume branch from a ref",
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
	cmd.Flags().StringVar(&fromRef, "from", "main", "Source branch or commit ref")
	return cmd
}

func (a *app) newVolumeCommitCmd() *cobra.Command {
	var req api.VolumeCommitRequest

	cmd := &cobra.Command{
		Use:   "commit <vol-id>",
		Short: "Commit a volume branch's working tree",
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
	cmd.Flags().StringVar(&req.ExpectedParent, "expected-parent", "", "Expected parent commit ID")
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
	cmd.Flags().StringVar(&fromRef, "from", "main", "Source branch or commit ref")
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
				[]string{"NAME", "COMMIT_ID", "DIRTY", "UPDATED_AT"},
				func(b api.BranchInfo) []string {
					return []string{
						b.Name,
						dash(b.CommitID),
						strconv.FormatBool(b.Dirty),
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

	cmd := &cobra.Command{
		Use:   "log <vol-id>",
		Short: "Show commit history",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			commits, err := c.LogCommits(cmd.Context(), args[0], ref, limit)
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
	cmd.Flags().StringVar(&ref, "ref", "main", "Starting branch or commit ref")
	cmd.Flags().IntVar(&limit, "limit", 0, "Maximum number of commits")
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
			if len(args) == 2 && !cmd.Flags().Changed("ref") {
				targetRef = args[1]
			}
			ci, err := c.ResolveRef(cmd.Context(), args[0], targetRef)
			if err != nil {
				return err
			}
			return a.printCommit(ci)
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "main", "Branch or commit ref")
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
			p := "/"
			if len(args) == 2 {
				p = args[1]
			}
			entries, err := c.ReadDir(cmd.Context(), args[0], ref, p)
			if err != nil {
				return err
			}
			return writeListOutput(
				a.deps.Stdout, a.jsonOut, a.quiet, entries,
				func(e api.DirEntryInfo) string { return e.Name },
				[]string{"NAME", "KIND", "SIZE", "MTIME"},
				func(e api.DirEntryInfo) []string {
					return []string{
						e.Name,
						dash(e.Kind),
						strconv.FormatInt(e.Size, 10),
						formatTime(e.Mtime),
					}
				},
			)
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "main", "Branch or commit ref")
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
				return writeQuiet(a.deps.Stdout, attr.Kind)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"KIND", dash(attr.Kind)},
				{"MODE", fmt.Sprintf("0%o", attr.Mode)},
				{"UID", strconv.FormatUint(uint64(attr.UID), 10)},
				{"GID", strconv.FormatUint(uint64(attr.GID), 10)},
				{"SIZE", strconv.FormatInt(attr.Size, 10)},
				{"MTIME", formatTime(attr.Mtime)},
				{"CTIME", formatTime(attr.Ctime)},
			})
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "main", "Branch or commit ref")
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
	cmd.Flags().StringVar(&ref, "ref", "main", "Branch or commit ref")
	return cmd
}

func (a *app) newVolumeFSWriteCmd() *cobra.Command {
	var branch string
	var modeStr string
	var filePath string
	var offset int64

	cmd := &cobra.Command{
		Use:   "write <vol-id> <path>",
		Short: "Write file bytes from stdin or local file into a volume branch",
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
			opts := client.PathWriteOptions{Mode: uint32(modeVal)}
			var br api.BranchInfo
			if cmd.Flags().Changed("offset") {
				if offset < 0 {
					return usageError("invalid offset %d", offset)
				}
				br, err = c.WriteFileAt(cmd.Context(), args[0], branch, args[1], offset, body, opts)
			} else {
				br, err = c.WriteFile(cmd.Context(), args[0], branch, args[1], body, opts)
			}
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	cmd.Flags().StringVar(&branch, "branch", "main", "Target branch")
	cmd.Flags().StringVar(&modeStr, "mode", "0644", "Octal file mode")
	cmd.Flags().StringVarP(&filePath, "file", "f", "", "Read content from local file instead of stdin")
	cmd.Flags().Int64Var(&offset, "offset", 0, "Byte offset for partial-range write")
	return cmd
}

func (a *app) newVolumeFSRmCmd() *cobra.Command {
	var branch string

	cmd := &cobra.Command{
		Use:     "rm <vol-id> <path>",
		Aliases: []string{"remove", "delete"},
		Short:   "Remove a file or directory in a volume branch",
		Args:    cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			br, err := c.DeletePath(cmd.Context(), args[0], branch, args[1], client.PathDeleteOptions{})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	cmd.Flags().StringVar(&branch, "branch", "main", "Target branch")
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
				[]string{"ID", "BRANCH", "COMMIT_ID", "MODE", "MOUNTPOINT", "CREATED_AT", "EXPIRES_AT"},
				func(m api.MountInfo) []string {
					return []string{
						m.ID,
						dash(m.Branch),
						dash(m.CommitID),
						dash(m.Mode),
						dash(m.Mountpoint),
						formatTime(m.CreatedAt),
						formatTime(m.ExpiresAt),
					}
				},
			)
		}),
	}
}

func (a *app) newVolumeMountCmd() *cobra.Command {
	var opts fuseMountOptions

	cmd := &cobra.Command{
		Use:   "mount <vol-id> <mountpoint>",
		Short: "Mount a volume branch or commit via FUSE",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if opts.Branch != "" && opts.CommitID != "" {
				return usageError("cannot specify both --branch and --commit")
			}
			if opts.Mode != "" && opts.Mode != "ro" && opts.Mode != "rw" {
				return usageError("invalid mount mode %q (must be ro or rw)", opts.Mode)
			}
			absMount, err := filepath.Abs(args[1])
			if err != nil {
				return err
			}
			opts.VolumeID = args[0]
			opts.Mountpoint = absMount
			return a.mountVolume(cmd, c, opts)
		}),
	}
	cmd.Flags().StringVar(&opts.Branch, "branch", "", "Branch to mount (defaults to volume default branch)")
	cmd.Flags().StringVar(&opts.CommitID, "commit", "", "Commit ID to mount read-only")
	cmd.Flags().StringVar(&opts.Mode, "mode", "", "Mount mode (ro|rw)")
	cmd.Flags().BoolVar(&opts.AllowOther, "allow-other", false, "Allow other users to access the mount")
	cmd.Flags().BoolVar(&opts.Foreground, "foreground", false, "Run FUSE mount in foreground")
	return cmd
}

func (a *app) newVolumeUmountCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "umount <mountpoint>",
		Aliases: []string{"unmount"},
		Short:   "Unmount a FUSE-mounted volume",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			a.enteredRun = true
			absMount, err := filepath.Abs(args[0])
			if err != nil {
				return err
			}
			return unmountVolume(absMount)
		},
	}
}

func (a *app) printVolume(v api.VolumeInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, v)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, v.ID)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"ID", v.ID},
		{"NAME", dash(v.Name)},
		{"DEFAULT_BRANCH", dash(v.DefaultBranch)},
		{"MAX_BYTES", strconv.FormatInt(v.Quota.MaxBytes, 10)},
		{"MAX_FILES", strconv.FormatInt(v.Quota.MaxFiles, 10)},
		{"CREATED_AT", formatTime(v.CreatedAt)},
		{"UPDATED_AT", formatTime(v.UpdatedAt)},
	})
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
		{"DIRTY", strconv.FormatBool(br.Dirty)},
		{"BYTES", strconv.FormatInt(br.Usage.Bytes, 10)},
		{"FILES", strconv.FormatInt(br.Usage.Files, 10)},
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

func (a *app) printMount(m mountOutput) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, m)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, m.ID)
	}
	pairs := [][2]string{
		{"ID", m.ID},
		{"VOLUME_ID", dash(m.VolumeID)},
		{"BRANCH", dash(m.Branch)},
		{"COMMIT_ID", dash(m.CommitID)},
		{"MODE", dash(m.Mode)},
		{"MOUNTPOINT", dash(m.Mountpoint)},
		{"EXPIRES_AT", formatTime(m.ExpiresAt)},
	}
	if m.PID > 0 {
		pairs = append(pairs, [2]string{"PID", strconv.Itoa(m.PID)})
	}
	return writeKV(a.deps.Stdout, pairs)
}
