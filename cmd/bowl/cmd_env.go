package main

import (
	"archive/tar"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/env"
)

func (a *app) newEnvCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "env",
		Short: "Manage versioned rootfs environments",
	}

	var (
		filePath      string
		contextDir    string
		applyPlatform string
		noCache       bool
		applyVCPU     int
		applyMemoryMB int
		applyDiskSize int64
	)
	applyCmd := &cobra.Command{
		Use:   "apply <name> <version>",
		Short: "Apply an Envfile to create an immutable environment version",
		Args:  cobra.ExactArgs(2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			osName, arch, err := parsePlatformFlag(applyPlatform)
			if err != nil {
				return err
			}
			envfile, ctxTar, err := readEnvfileAndContext(a.deps.stdin, filePath, contextDir)
			if err != nil {
				return err
			}
			if ctxTar != nil {
				defer ctxTar.Close()
			}
			v, err := c.ApplyEnv(cmd.Context(), args[0], args[1], api.ApplyEnvRequest{
				Envfile:       envfile,
				OS:            osName,
				Arch:          arch,
				NoCache:       noCache,
				VCPU:          applyVCPU,
				MemoryMB:      applyMemoryMB,
				DiskSizeBytes: applyDiskSize,
			}, ctxTar)
			if err != nil {
				return err
			}
			return a.printEnvVersion(v)
		}),
	}
	applyCmd.Flags().StringVarP(&filePath, "file", "f", "", "Path to Envfile (defaults to stdin)")
	applyCmd.Flags().StringVar(&contextDir, "context", "", "Build context directory for COPY sources")
	applyCmd.Flags().StringVar(&applyPlatform, "platform", "", "Target platform (<os>/<arch>)")
	applyCmd.Flags().BoolVar(&noCache, "no-cache", false, "Bypass build block cache")
	applyCmd.Flags().IntVar(&applyVCPU, "vcpu", 0, "Bound vCPU count")
	applyCmd.Flags().IntVar(&applyMemoryMB, "memory-mb", 0, "Bound memory in MiB")
	applyCmd.Flags().Int64Var(&applyDiskSize, "rootfs-size", 0, "Bound rootfs disk size in bytes")

	var lsPlatform string
	lsCmd := &cobra.Command{
		Use:     "ls [name]",
		Aliases: []string{"list"},
		Short:   "List environment versions",
		Args:    cobra.MaximumNArgs(1),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			osName, arch, err := parsePlatformFlag(lsPlatform)
			if err != nil {
				return err
			}
			var name string
			if len(args) == 1 {
				name = args[0]
			}
			versions, err := c.ListEnvs(cmd.Context(), name, osName, arch)
			if err != nil {
				return err
			}
			return writeListOutput(
				a, versions,
				func(v api.EnvVersionInfo) string { return v.EnvName + ":" + v.Version },
				[]string{"NAME", "VERSION", "PLATFORM", "ABI", "VCPU", "MEM_MB", "DISK_BYTES", "INODES", "CREATED_AT"},
				func(v api.EnvVersionInfo) []string {
					return []string{
						v.EnvName,
						v.Version,
						formatPlatform(v.OS, v.Arch),
						dash(v.DetectedABI),
						strconv.Itoa(v.VCPU),
						strconv.Itoa(v.MemoryMB),
						strconv.FormatInt(v.DiskSizeBytes, 10),
						strconv.FormatInt(v.InodeCount, 10),
						formatTime(v.CreatedAt),
					}
				},
			)
		}),
	}
	lsCmd.Flags().StringVar(&lsPlatform, "platform", "", "Filter by platform (<os>/<arch>)")

	var inspectPlatform string
	inspectCmd := &cobra.Command{
		Use:   "inspect <name> [version]",
		Short: "Inspect an environment version (defaults to latest)",
		Args:  cobra.RangeArgs(1, 2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			osName, arch, err := parsePlatformFlag(inspectPlatform)
			if err != nil {
				return err
			}
			ver := "latest"
			if len(args) == 2 {
				ver = args[1]
			}
			v, err := c.GetEnv(cmd.Context(), args[0], ver, osName, arch)
			if err != nil {
				return err
			}
			return a.printEnvVersion(v)
		}),
	}
	inspectCmd.Flags().StringVar(&inspectPlatform, "platform", "", "Target platform (<os>/<arch>)")

	var rmPlatform string
	rmCmd := &cobra.Command{
		Use:     "rm <name> [version]",
		Aliases: []string{"remove", "delete"},
		Short:   "Delete an environment or a specific version",
		Args:    cobra.RangeArgs(1, 2),
		RunE: a.exec(func(cmd *cobra.Command, args []string, c *client.Client) error {
			osName, arch, err := parsePlatformFlag(rmPlatform)
			if err != nil {
				return err
			}
			var ver string
			if len(args) == 2 {
				ver = args[1]
			}
			if err := c.DeleteEnv(cmd.Context(), args[0], ver, osName, arch); err != nil {
				return err
			}
			target := args[0]
			if ver != "" {
				target += ":" + ver
			}
			if a.jsonOut {
				return writeJSON(a.deps.stdout, map[string]any{"deleted": true, "target": target})
			}
			_, err = fmt.Fprintln(a.deps.stdout, target)
			return err
		}),
	}
	rmCmd.Flags().StringVar(&rmPlatform, "platform", "", "Target platform (<os>/<arch>)")

	cmd.AddCommand(
		applyCmd,
		lsCmd,
		inspectCmd,
		rmCmd,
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

func (a *app) printEnvVersion(v api.EnvVersionInfo) error {
	rows := [][2]string{
		{"NAME", v.EnvName},
		{"VERSION", v.Version},
		{"PLATFORM", formatPlatform(v.OS, v.Arch)},
		{"ENVFILE_HASH", dash(v.EnvfileHash)},
		{"DETECTED_ABI", dash(v.DetectedABI)},
		{"VCPU", strconv.Itoa(v.VCPU)},
		{"MEMORY_MB", strconv.Itoa(v.MemoryMB)},
		{"DISK_SIZE_BYTES", strconv.FormatInt(v.DiskSizeBytes, 10)},
		{"INODE_COUNT", strconv.FormatInt(v.InodeCount, 10)},
		{"BLOBS", strconv.Itoa(len(v.BlobDigests))},
		{"CREATED_AT", formatTime(v.CreatedAt)},
	}
	if v.GoldenSnapshot != nil {
		rows = append(rows,
			[2]string{"GOLDEN_KERNEL_ID", dash(v.GoldenSnapshot.KernelID)},
			[2]string{"GOLDEN_VMSTATE_BYTES", strconv.FormatInt(v.GoldenSnapshot.VMStateBytes, 10)},
			[2]string{"GOLDEN_MEM_BYTES", strconv.FormatInt(v.GoldenSnapshot.MemSizeBytes, 10)},
			[2]string{"GOLDEN_MEM_STORED_BYTES", strconv.FormatInt(v.GoldenSnapshot.MemStoredBytes, 10)},
			[2]string{"GOLDEN_DISK_DELTA_BYTES", strconv.FormatInt(v.GoldenSnapshot.DiskDeltaBytes, 10)},
		)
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
}

func parsePlatformFlag(raw string) (string, string, error) {
	if raw == "" {
		return "", "", nil
	}
	osName, arch, ok := strings.Cut(raw, "/")
	if !ok || osName == "" || arch == "" || strings.Contains(arch, "/") {
		return "", "", usageError("invalid --platform %q (expected <os>/<arch>)", raw)
	}
	return osName, arch, nil
}

func formatPlatform(osName, arch string) string {
	if osName == "" && arch == "" {
		return "-"
	}
	return fmt.Sprintf("%s/%s", dash(osName), dash(arch))
}

func readEnvfileAndContext(stdin io.Reader, filePath, contextDir string) (string, io.ReadCloser, error) {
	var (
		raw []byte
		err error
	)
	if filePath == "" {
		raw, err = io.ReadAll(stdin)
	} else {
		raw, err = os.ReadFile(filePath)
	}
	if err != nil {
		return "", nil, err
	}
	envfile := string(raw)
	spec, err := env.ParseEnvfile(envfile)
	if err != nil {
		return "", nil, usageError("%v", err)
	}
	sources := spec.CopySources()
	if len(sources) == 0 {
		return envfile, nil, nil
	}

	baseDir := contextDir
	if baseDir == "" {
		if filePath != "" {
			baseDir = filepath.Dir(filePath)
		} else {
			baseDir = "."
		}
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return "", nil, err
	}
	if resolved, err := filepath.EvalSymlinks(absBase); err == nil {
		absBase = resolved
	}
	for _, src := range sources {
		if _, err := os.Lstat(filepath.Join(absBase, filepath.FromSlash(src))); err != nil {
			return "", nil, err
		}
	}

	pr, pw := io.Pipe()
	go func() {
		tw := tar.NewWriter(pw)
		seen := make(map[string]struct{})
		var walkErr error
		for _, src := range sources {
			root := filepath.Join(absBase, filepath.FromSlash(src))
			walkErr = filepath.WalkDir(root, func(fullPath string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				rel, err := filepath.Rel(absBase, fullPath)
				if err != nil {
					return err
				}
				tarName := filepath.ToSlash(rel)
				if tarName == "." {
					return nil
				}
				if _, dup := seen[tarName]; dup {
					return nil
				}
				seen[tarName] = struct{}{}

				info, err := d.Info()
				if err != nil {
					return err
				}
				fm := info.Mode()
				hdr := &tar.Header{
					Format:  tar.FormatPAX,
					Name:    tarName,
					Mode:    int64(fm.Perm()),
					ModTime: info.ModTime().UTC(),
				}
				switch {
				case fm.IsDir():
					hdr.Typeflag = tar.TypeDir
					hdr.Name += "/"
					return tw.WriteHeader(hdr)
				case fm.IsRegular():
					f, err := os.Open(fullPath)
					if err != nil {
						return err
					}
					hdr.Typeflag = tar.TypeReg
					hdr.Size = info.Size()
					if err := tw.WriteHeader(hdr); err != nil {
						_ = f.Close()
						return err
					}
					_, copyErr := io.Copy(tw, f)
					closeErr := f.Close()
					if copyErr != nil {
						return copyErr
					}
					return closeErr
				case fm&fs.ModeSymlink != 0:
					target, err := os.Readlink(fullPath)
					if err != nil {
						return err
					}
					hdr.Typeflag = tar.TypeSymlink
					hdr.Linkname = target
					return tw.WriteHeader(hdr)
				default:
					return fmt.Errorf("unsupported file type for COPY source %q", tarName)
				}
			})
			if walkErr != nil {
				break
			}
		}
		if walkErr == nil {
			walkErr = tw.Close()
		}
		_ = pw.CloseWithError(walkErr)
	}()

	return envfile, pr, nil
}
