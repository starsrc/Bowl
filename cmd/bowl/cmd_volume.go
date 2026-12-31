package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

type fuseMountOptions struct {
	volumeID   string
	branch     string
	commitID   string
	mode       string
	mountpoint string
	allowOther bool
	foreground bool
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

	var createReq api.CreateVolumeRequest
	createCmd := &cobra.Command{
		Use:   "create",
		Short: "Create a mutable versioned volume",
		Args:  cobra.NoArgs,
		RunE: a.exec(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			resp, err := c.CreateVolume(cmd.Context(), createReq)
			if err != nil {
				return err
			}
			return a.writeKV(resp, resp.Volume.ID, [][2]string{
				{"ID", resp.Volume.ID},
				{"NAME", dash(resp.Volume.Name)},
				{"DEFAULT_BRANCH", dash(resp.Volume.DefaultBranch)},
				{"COMMIT_ID", dash(resp.Commit.ID)},
			})
		}),
	}
	createCmd.Flags().StringVar(&createReq.Name, "name", "", "Volume name")
	createCmd.Flags().Int64Var(&createReq.Quota.MaxBytes, "max-bytes", 0, "Quota max bytes")
	createCmd.Flags().Int64Var(&createReq.Quota.MaxFiles, "max-files", 0, "Quota max files")

	var quotaReq api.UpdateQuotaRequest
	quotaCmd := &cobra.Command{
		Use:   "quota <vol-id>",
		Short: "Update volume quota",
		Args:  cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			v, err := c.UpdateVolumeQuota(cmd.Context(), args[0], quotaReq)
			if err != nil {
				return err
			}
			return a.writeKV(v, v.ID, [][2]string{
				{"ID", v.ID},
				{"NAME", dash(v.Name)},
				{"DEFAULT_BRANCH", dash(v.DefaultBranch)},
				{"MAX_BYTES", strconv.FormatInt(v.Quota.MaxBytes, 10)},
				{"MAX_FILES", strconv.FormatInt(v.Quota.MaxFiles, 10)},
				{"CREATED_AT", formatTime(v.CreatedAt)},
				{"UPDATED_AT", formatTime(v.UpdatedAt)},
			})
		}),
	}
	quotaCmd.Flags().Int64Var(&quotaReq.MaxBytes, "max-bytes", 0, "Quota max bytes")
	quotaCmd.Flags().Int64Var(&quotaReq.MaxFiles, "max-files", 0, "Quota max files")

	branchCmd := &cobra.Command{
		Use:     "branch",
		Aliases: []string{"br"},
		Short:   "Manage volume branches",
	}
	var brFromRef string
	brCreateCmd := &cobra.Command{
		Use:   "create <vol-id> <name> [from-ref]",
		Short: "Create a branch",
		Args:  cobra.RangeArgs(2, 3),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ref := brFromRef
			if len(args) == 3 {
				ref = args[2]
			}
			br, err := c.CreateBranch(cmd.Context(), args[0], api.CreateBranchRequest{Name: args[1], FromRef: ref})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	brCreateCmd.Flags().StringVar(&brFromRef, "from", "main", "Source branch or commit ref")

	var resetPrune bool
	brResetCmd := &cobra.Command{
		Use:   "reset <vol-id> <name> <target-ref>",
		Short: "Reset a branch to a target ref",
		Args:  cobra.ExactArgs(3),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			br, err := c.ResetBranch(cmd.Context(), args[0], api.ResetBranchRequest{
				Name:      args[1],
				TargetRef: args[2],
				Prune:     resetPrune,
			})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	brResetCmd.Flags().BoolVar(&resetPrune, "prune", false, "Prune unreachable commits")

	branchCmd.AddCommand(
		brCreateCmd,
		&cobra.Command{
			Use:     "ls <vol-id>",
			Aliases: []string{"list"},
			Short:   "List volume branches",
			Args:    cobra.ExactArgs(1),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				brs, err := c.ListBranches(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				return writeListOutput(
					a, brs,
					func(b api.BranchInfo) string { return b.Name },
					[]string{"NAME", "COMMIT_ID", "DIRTY", "UPDATED_AT"},
					func(b api.BranchInfo) []string {
						return []string{b.Name, dash(b.CommitID), strconv.FormatBool(b.Dirty), formatTime(b.UpdatedAt)}
					},
				)
			}),
		},
		&cobra.Command{
			Use:   "inspect <vol-id> <name>",
			Short: "Inspect a branch",
			Args:  cobra.ExactArgs(2),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				br, err := c.GetBranch(cmd.Context(), args[0], args[1])
				if err != nil {
					return err
				}
				return a.printBranch(br)
			}),
		},
		brResetCmd,
		&cobra.Command{
			Use:     "rm <vol-id> <name>",
			Aliases: []string{"remove", "delete"},
			Short:   "Delete a branch",
			Args:    cobra.ExactArgs(2),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				if err := c.DeleteBranch(cmd.Context(), args[0], args[1]); err != nil {
					return err
				}
				if a.jsonOut {
					return writeJSON(a.deps.stdout, map[string]any{"deleted": true, "volume_id": args[0], "branch": args[1]})
				}
				_, err := fmt.Fprintln(a.deps.stdout, args[1])
				return err
			}),
		},
	)

	var forkFromRef string
	forkCmd := &cobra.Command{
		Use:   "fork <vol-id> <name> [from-ref]",
		Short: "Fork a volume branch from a ref",
		Args:  cobra.RangeArgs(2, 3),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ref := forkFromRef
			if len(args) == 3 {
				ref = args[2]
			}
			br, err := c.CreateBranch(cmd.Context(), args[0], api.CreateBranchRequest{Name: args[1], FromRef: ref})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	forkCmd.Flags().StringVar(&forkFromRef, "from", "main", "Source branch or commit ref")

	var commitReq api.VolumeCommitRequest
	commitCmd := &cobra.Command{
		Use:   "commit <vol-id>",
		Short: "Commit a volume branch's working tree",
		Args:  cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ci, err := c.CommitVolume(cmd.Context(), args[0], commitReq)
			if err != nil {
				return err
			}
			return a.writeKV(ci, ci.ID, [][2]string{
				{"ID", ci.ID},
				{"VOLUME_ID", dash(ci.VolumeID)},
				{"PARENTS", dash(strings.Join(ci.ParentIDs, ","))},
				{"MESSAGE", dash(ci.Message)},
				{"AUTHOR", dash(ci.Author)},
				{"BYTES", strconv.FormatInt(ci.Usage.Bytes, 10)},
				{"FILES", strconv.FormatInt(ci.Usage.Files, 10)},
				{"CREATED_AT", formatTime(ci.CreatedAt)},
			})
		}),
	}
	commitCmd.Flags().StringVar(&commitReq.Branch, "branch", "", "Branch to commit (defaults to volume default branch)")
	commitCmd.Flags().StringVarP(&commitReq.Message, "message", "m", "", "Commit message")
	commitCmd.Flags().StringVar(&commitReq.Author, "author", "", "Commit author")
	commitCmd.Flags().StringVar(&commitReq.ExpectedParent, "expected-parent", "", "Expected parent commit ID")

	var logRef string
	var logLimit int
	logCmd := &cobra.Command{
		Use:   "log <vol-id>",
		Short: "Show commit history",
		Args:  cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			commits, err := c.LogCommits(cmd.Context(), args[0], logRef, logLimit)
			if err != nil {
				return err
			}
			return writeListOutput(
				a, commits,
				func(ci api.CommitInfo) string { return ci.ID },
				[]string{"ID", "AUTHOR", "MESSAGE", "CREATED_AT"},
				func(ci api.CommitInfo) []string {
					return []string{ci.ID, dash(ci.Author), dash(ci.Message), formatTime(ci.CreatedAt)}
				},
			)
		}),
	}
	logCmd.Flags().StringVar(&logRef, "ref", "main", "Starting branch or commit ref")
	logCmd.Flags().IntVar(&logLimit, "limit", 0, "Maximum number of commits")

	var resolveRef string
	resolveCmd := &cobra.Command{
		Use:   "resolve <vol-id> [ref]",
		Short: "Resolve a ref to a commit",
		Args:  cobra.RangeArgs(1, 2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ref := resolveRef
			if len(args) == 2 {
				ref = args[1]
			}
			ci, err := c.ResolveRef(cmd.Context(), args[0], ref)
			if err != nil {
				return err
			}
			return a.writeKV(ci, ci.ID, [][2]string{
				{"ID", ci.ID},
				{"VOLUME_ID", dash(ci.VolumeID)},
				{"PARENTS", dash(strings.Join(ci.ParentIDs, ","))},
				{"MESSAGE", dash(ci.Message)},
				{"AUTHOR", dash(ci.Author)},
				{"BYTES", strconv.FormatInt(ci.Usage.Bytes, 10)},
				{"FILES", strconv.FormatInt(ci.Usage.Files, 10)},
				{"CREATED_AT", formatTime(ci.CreatedAt)},
			})
		}),
	}
	resolveCmd.Flags().StringVar(&resolveRef, "ref", "main", "Branch or commit ref")

	var diffSubpath string
	diffCmd := &cobra.Command{
		Use:   "diff <vol-id> <base-ref> <target-ref>",
		Short: "Diff two volume refs",
		Args:  cobra.ExactArgs(3),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			entries, err := c.DiffVolume(cmd.Context(), args[0], args[1], args[2], diffSubpath)
			if err != nil {
				return err
			}
			return writeListOutput(
				a, entries,
				func(e api.DiffEntryInfo) string { return e.Path },
				[]string{"KIND", "PATH", "OLD_KIND", "NEW_KIND"},
				func(e api.DiffEntryInfo) []string {
					return []string{dash(e.Kind), e.Path, dash(e.OldKind), dash(e.NewKind)}
				},
			)
		}),
	}
	diffCmd.Flags().StringVar(&diffSubpath, "subpath", "", "Limit diff to subpath")

	var mergeReq api.MergeRequest
	mergeCmd := &cobra.Command{
		Use:   "merge <vol-id>",
		Short: "Merge a source ref into a target branch",
		Args:  cobra.ExactArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			resp, err := c.MergeVolume(cmd.Context(), args[0], mergeReq)
			if err != nil {
				return err
			}
			return a.writeKV(resp, resp.Commit.ID, [][2]string{
				{"COMMIT_ID", dash(resp.Commit.ID)},
				{"FAST_FORWARD", strconv.FormatBool(resp.FastForward)},
				{"ALREADY_UP_TO_DATE", strconv.FormatBool(resp.AlreadyUpToDate)},
			})
		}),
	}
	mergeCmd.Flags().StringVar(&mergeReq.TargetBranch, "target", "", "Target branch")
	mergeCmd.Flags().StringVar(&mergeReq.SourceRef, "source", "", "Source branch or commit ref")
	mergeCmd.Flags().StringVar(&mergeReq.Strategy, "strategy", "", "Conflict strategy (fail|ours|theirs)")
	mergeCmd.Flags().BoolVar(&mergeReq.NoFastForward, "no-ff", false, "Disable fast-forward merge")
	mergeCmd.Flags().StringVarP(&mergeReq.Message, "message", "m", "", "Merge commit message")
	mergeCmd.Flags().StringVar(&mergeReq.Author, "author", "", "Merge commit author")

	fsCmd := &cobra.Command{
		Use:   "fs",
		Short: "Read and write files inside a volume",
	}
	var fsLsRef string
	fsLsCmd := &cobra.Command{
		Use:     "ls <vol-id> [path]",
		Aliases: []string{"list"},
		Short:   "List directory entries in a volume",
		Args:    cobra.RangeArgs(1, 2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			p := "/"
			if len(args) == 2 {
				p = args[1]
			}
			entries, err := c.ReadDir(cmd.Context(), args[0], fsLsRef, p)
			if err != nil {
				return err
			}
			return writeListOutput(
				a, entries,
				func(e api.DirEntryInfo) string { return e.Name },
				[]string{"NAME", "KIND", "SIZE", "MTIME"},
				func(e api.DirEntryInfo) []string {
					return []string{e.Name, dash(e.Kind), strconv.FormatInt(e.Size, 10), formatTime(e.Mtime)}
				},
			)
		}),
	}
	fsLsCmd.Flags().StringVar(&fsLsRef, "ref", "main", "Branch or commit ref")

	var fsStatRef string
	fsStatCmd := &cobra.Command{
		Use:   "stat <vol-id> <path>",
		Short: "Stat a path in a volume",
		Args:  cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			attr, err := c.StatPath(cmd.Context(), args[0], fsStatRef, args[1])
			if err != nil {
				return err
			}
			return a.writeKV(attr, attr.Kind, [][2]string{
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
	fsStatCmd.Flags().StringVar(&fsStatRef, "ref", "main", "Branch or commit ref")

	var fsCatRef string
	fsCatCmd := &cobra.Command{
		Use:   "cat <vol-id> <path>",
		Short: "Stream raw file bytes to stdout",
		Args:  cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			rc, err := c.ReadFile(cmd.Context(), args[0], fsCatRef, args[1])
			if err != nil {
				return err
			}
			defer rc.Close()
			_, err = io.Copy(a.deps.stdout, rc)
			return err
		}),
	}
	fsCatCmd.Flags().StringVar(&fsCatRef, "ref", "main", "Branch or commit ref")

	var fsWriteBranch, fsWriteMode, fsWriteFile string
	var fsWriteOffset int64
	fsWriteCmd := &cobra.Command{
		Use:   "write <vol-id> <path>",
		Short: "Write file bytes from stdin or local file into a volume branch",
		Args:  cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			modeVal, err := strconv.ParseUint(fsWriteMode, 8, 32)
			if err != nil || modeVal > 0o7777 {
				return usageError("invalid octal file mode %q", fsWriteMode)
			}
			body := a.deps.stdin
			if fsWriteFile != "" {
				f, err := os.Open(fsWriteFile)
				if err != nil {
					return err
				}
				defer f.Close()
				body = f
			}
			opts := client.PathWriteOptions{Mode: uint32(modeVal)}
			var br api.BranchInfo
			if cmd.Flags().Changed("offset") {
				br, err = c.WriteFileAt(cmd.Context(), args[0], fsWriteBranch, args[1], fsWriteOffset, body, opts)
			} else {
				br, err = c.WriteFile(cmd.Context(), args[0], fsWriteBranch, args[1], body, opts)
			}
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	fsWriteCmd.Flags().StringVar(&fsWriteBranch, "branch", "main", "Target branch")
	fsWriteCmd.Flags().StringVar(&fsWriteMode, "mode", "0644", "Octal file mode")
	fsWriteCmd.Flags().StringVarP(&fsWriteFile, "file", "f", "", "Read content from local file instead of stdin")
	fsWriteCmd.Flags().Int64Var(&fsWriteOffset, "offset", 0, "Byte offset for partial-range write")

	var fsRmBranch string
	fsRmCmd := &cobra.Command{
		Use:     "rm <vol-id> <path>",
		Aliases: []string{"remove", "delete"},
		Short:   "Remove a file or directory in a volume branch",
		Args:    cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			br, err := c.DeletePath(cmd.Context(), args[0], fsRmBranch, args[1], client.PathDeleteOptions{})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	fsRmCmd.Flags().StringVar(&fsRmBranch, "branch", "main", "Target branch")

	fsCmd.AddCommand(fsLsCmd, fsStatCmd, fsCatCmd, fsWriteCmd, fsRmCmd)

	var mountOpts fuseMountOptions
	mountCmd := &cobra.Command{
		Use:   "mount <vol-id> <mountpoint>",
		Short: "Mount a volume branch or commit via FUSE",
		Args:  cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			absMount, err := filepath.Abs(args[1])
			if err != nil {
				return err
			}
			mountOpts.volumeID = args[0]
			mountOpts.mountpoint = absMount
			return a.mountVolume(cmd, c, mountOpts)
		}),
	}
	mountCmd.Flags().StringVar(&mountOpts.branch, "branch", "", "Branch to mount (defaults to volume default branch)")
	mountCmd.Flags().StringVar(&mountOpts.commitID, "commit", "", "Commit ID to mount read-only")
	mountCmd.Flags().StringVar(&mountOpts.mode, "mode", "", "Mount mode (ro|rw)")
	mountCmd.Flags().BoolVar(&mountOpts.allowOther, "allow-other", false, "Allow other users to access the mount")
	mountCmd.Flags().BoolVar(&mountOpts.foreground, "foreground", false, "Run FUSE mount in foreground")

	cmd.AddCommand(
		createCmd,
		&cobra.Command{
			Use:     "ls",
			Aliases: []string{"list"},
			Short:   "List volumes",
			Args:    cobra.NoArgs,
			RunE: a.exec(func(cmd *cobra.Command, _ []string, c *client.Client) error {
				vols, err := c.ListVolumes(cmd.Context())
				if err != nil {
					return err
				}
				return writeListOutput(
					a, vols,
					func(v api.VolumeInfo) string { return v.ID },
					[]string{"ID", "NAME", "DEFAULT_BRANCH", "CREATED_AT"},
					func(v api.VolumeInfo) []string {
						return []string{v.ID, dash(v.Name), dash(v.DefaultBranch), formatTime(v.CreatedAt)}
					},
				)
			}),
		},
		&cobra.Command{
			Use:   "inspect <vol-id>",
			Short: "Inspect a volume",
			Args:  cobra.ExactArgs(1),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				v, err := c.GetVolume(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				return a.writeKV(v, v.ID, [][2]string{
					{"ID", v.ID},
					{"NAME", dash(v.Name)},
					{"DEFAULT_BRANCH", dash(v.DefaultBranch)},
					{"MAX_BYTES", strconv.FormatInt(v.Quota.MaxBytes, 10)},
					{"MAX_FILES", strconv.FormatInt(v.Quota.MaxFiles, 10)},
					{"CREATED_AT", formatTime(v.CreatedAt)},
					{"UPDATED_AT", formatTime(v.UpdatedAt)},
				})
			}),
		},
		quotaCmd,
		&cobra.Command{
			Use:     "rm <vol-id>",
			Aliases: []string{"remove", "delete"},
			Short:   "Remove a volume",
			Args:    cobra.ExactArgs(1),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				if err := c.DeleteVolume(cmd.Context(), args[0]); err != nil {
					return err
				}
				if a.jsonOut {
					return writeJSON(a.deps.stdout, map[string]any{"deleted": true, "id": args[0]})
				}
				_, err := fmt.Fprintln(a.deps.stdout, args[0])
				return err
			}),
		},
		branchCmd,
		forkCmd,
		commitCmd,
		logCmd,
		resolveCmd,
		diffCmd,
		mergeCmd,
		fsCmd,
		&cobra.Command{
			Use:   "mounts <vol-id>",
			Short: "List active volume mounts",
			Args:  cobra.ExactArgs(1),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				mounts, err := c.ListMounts(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				return writeListOutput(
					a, mounts,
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
		},
		mountCmd,
		&cobra.Command{
			Use:     "umount <mountpoint>",
			Aliases: []string{"unmount"},
			Short:   "Unmount a FUSE-mounted volume",
			Args:    cobra.ExactArgs(1),
			RunE: func(_ *cobra.Command, args []string) error {
				a.enteredRun = true
				absMount, err := filepath.Abs(args[0])
				if err != nil {
					return err
				}
				return unmountVolume(absMount)
			},
		},
	)

	return cmd
}

func (a *app) printBranch(br api.BranchInfo) error {
	return a.writeKV(br, br.Name, [][2]string{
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
