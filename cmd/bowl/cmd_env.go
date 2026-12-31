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

func (a *app) newEnvCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "env",
		Short: "Manage versioned rootfs environments",
	}

	var filePath string
	applyCmd := &cobra.Command{
		Use:   "apply <name> <version>",
		Short: "Apply an Envfile to create an immutable environment version",
		Args:  cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			var (
				raw []byte
				err error
			)
			if filePath == "" {
				raw, err = io.ReadAll(a.deps.stdin)
			} else {
				raw, err = os.ReadFile(filePath)
			}
			if err != nil {
				return err
			}
			v, err := c.ApplyEnv(cmd.Context(), args[0], args[1], string(raw))
			if err != nil {
				return err
			}
			rows := [][2]string{
				{"NAME", v.EnvName},
				{"VERSION", v.Version},
				{"ENVFILE_HASH", dash(v.EnvfileHash)},
				{"DETECTED_ABI", dash(v.DetectedABI)},
				{"DISK_SIZE_BYTES", strconv.FormatInt(v.DiskSizeBytes, 10)},
				{"INODE_COUNT", strconv.FormatInt(v.InodeCount, 10)},
				{"BLOBS", strconv.Itoa(len(v.BlobDigests))},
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
			return a.writeKV(v, v.EnvName+":"+v.Version, rows)
		}),
	}
	applyCmd.Flags().StringVarP(&filePath, "file", "f", "", "Path to Envfile (defaults to stdin)")

	cmd.AddCommand(
		applyCmd,
		&cobra.Command{
			Use:     "ls [name]",
			Aliases: []string{"list"},
			Short:   "List environment versions",
			Args:    cobra.MaximumNArgs(1),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				var name string
				if len(args) == 1 {
					name = args[0]
				}
				versions, err := c.ListEnvs(cmd.Context(), name)
				if err != nil {
					return err
				}
				return writeListOutput(
					a, versions,
					func(v api.EnvVersionInfo) string { return v.EnvName + ":" + v.Version },
					[]string{"NAME", "VERSION", "ABI", "DISK_BYTES", "INODES", "CREATED_AT"},
					func(v api.EnvVersionInfo) []string {
						return []string{
							v.EnvName,
							v.Version,
							dash(v.DetectedABI),
							strconv.FormatInt(v.DiskSizeBytes, 10),
							strconv.FormatInt(v.InodeCount, 10),
							formatTime(v.CreatedAt),
						}
					},
				)
			}),
		},
		&cobra.Command{
			Use:   "inspect <name> [version]",
			Short: "Inspect an environment version (defaults to latest)",
			Args:  cobra.RangeArgs(1, 2),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				ver := "latest"
				if len(args) == 2 {
					ver = args[1]
				}
				v, err := c.GetEnv(cmd.Context(), args[0], ver)
				if err != nil {
					return err
				}
				rows := [][2]string{
					{"NAME", v.EnvName},
					{"VERSION", v.Version},
					{"ENVFILE_HASH", dash(v.EnvfileHash)},
					{"DETECTED_ABI", dash(v.DetectedABI)},
					{"DISK_SIZE_BYTES", strconv.FormatInt(v.DiskSizeBytes, 10)},
					{"INODE_COUNT", strconv.FormatInt(v.InodeCount, 10)},
					{"BLOBS", strconv.Itoa(len(v.BlobDigests))},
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
				return a.writeKV(v, v.EnvName+":"+v.Version, rows)
			}),
		},
		&cobra.Command{
			Use:     "rm <name> [version]",
			Aliases: []string{"remove", "delete"},
			Short:   "Delete an environment or a specific version",
			Args:    cobra.RangeArgs(1, 2),
			RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
				var ver string
				if len(args) == 2 {
					ver = args[1]
				}
				if err := c.DeleteEnv(cmd.Context(), args[0], ver); err != nil {
					return err
				}
				target := args[0]
				if ver != "" {
					target += ":" + ver
				}
				if a.jsonOut {
					return writeJSON(a.deps.stdout, map[string]any{"deleted": true, "target": target})
				}
				_, err := fmt.Fprintln(a.deps.stdout, target)
				return err
			}),
		},
		&cobra.Command{
			Use:   "prune",
			Short: "Prune unreferenced unpacked env blobs and objects",
			Args:  cobra.NoArgs,
			RunE: a.exec(func(cmd *cobra.Command, _ []string, c *client.Client) error {
				resp, err := c.PruneEnvs(cmd.Context())
				if err != nil {
					return err
				}
				return a.writeKV(resp, strconv.FormatInt(resp.FreedObjects, 10), [][2]string{
					{"DELETED_BLOBS", strconv.FormatInt(resp.DeletedBlobs, 10)},
					{"FREED_OBJECTS", strconv.FormatInt(resp.FreedObjects, 10)},
				})
			}),
		},
	)

	return cmd
}
