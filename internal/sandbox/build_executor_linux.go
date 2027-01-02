//go:build linux

package sandbox

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/blk"
	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
)

const buildOutputTailBytes = 2048

func (e *BuildExecutor) Execute(ctx context.Context, req env.RunRequest) (env.RunResult, error) {
	if req.BaseImage == nil {
		return env.RunResult{}, fmt.Errorf("%w: BaseImage must not be nil", ErrInvalidInput)
	}
	if req.Cmd == "" {
		return env.RunResult{}, fmt.Errorf("%w: Cmd must not be empty", ErrInvalidInput)
	}
	if req.Platform.OS != "linux" || req.Platform.Arch != runtime.GOARCH {
		return env.RunResult{}, fmt.Errorf("%w: build executor requires linux/%s, got %s/%s",
			env.ErrIncompatible, runtime.GOARCH, req.Platform.OS, req.Platform.Arch)
	}

	runCtx, cancel := context.WithTimeout(ctx, e.opts.Timeout)
	defer cancel()

	u := uuid.New()
	id := "bld-" + hex.EncodeToString(u[:8])
	runDir := filepath.Join(e.opts.WorkDir, id)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return env.RunResult{}, err
	}
	keepRunDir := false
	defer func() {
		if !keepRunDir {
			_ = os.RemoveAll(runDir)
		}
	}()

	diffPath := filepath.Join(runDir, "diff.ext4")
	f, err := os.OpenFile(diffPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return env.RunResult{}, fmt.Errorf("sandbox: create diff disk: %w", err)
	}
	if err := f.Truncate(e.opts.DiffDiskBytes); err != nil {
		f.Close()
		return env.RunResult{}, fmt.Errorf("sandbox: truncate diff disk: %w", err)
	}
	if err := f.Close(); err != nil {
		return env.RunResult{}, fmt.Errorf("sandbox: close diff disk: %w", err)
	}
	if out, err := exec.CommandContext(runCtx, "mkfs.ext4", "-q", "-F", diffPath).CombinedOutput(); err != nil {
		return env.RunResult{}, fmt.Errorf("sandbox: mkfs.ext4: %w: %s", err, strings.TrimSpace(string(out)))
	}

	if err := e.runBuildVM(runCtx, id, runDir, diffPath, req); err != nil {
		return env.RunResult{}, err
	}

	diffMnt := filepath.Join(runDir, "diff-mnt")
	if err := os.MkdirAll(diffMnt, 0o755); err != nil {
		return env.RunResult{}, err
	}
	if out, err := exec.CommandContext(runCtx, "mount", "-o", "loop,ro", diffPath, diffMnt).CombinedOutput(); err != nil {
		return env.RunResult{}, fmt.Errorf("sandbox: mount diff.ext4: %w: %s", err, strings.TrimSpace(string(out)))
	}
	mounted := true
	defer func() {
		if mounted {
			_ = exec.Command("umount", diffMnt).Run()
		}
	}()

	ociDiffDir := filepath.Join(runDir, "oci-diff")
	allowedRoot := path.Clean("/" + req.AllowedRoot)
	if err := extractOverlayUpper(filepath.Join(diffMnt, "upper"), ociDiffDir, allowedRoot); err != nil {
		return env.RunResult{}, err
	}

	if out, err := exec.Command("umount", diffMnt).CombinedOutput(); err != nil {
		return env.RunResult{}, fmt.Errorf("sandbox: umount diff.ext4: %w: %s", err, strings.TrimSpace(string(out)))
	}
	mounted = false
	if err := os.Remove(diffPath); err != nil {
		return env.RunResult{}, fmt.Errorf("sandbox: remove diff.ext4: %w", err)
	}

	keepRunDir = true
	return env.RunResult{
		DiffDir: ociDiffDir,
		Cleanup: func() error { return os.RemoveAll(runDir) },
	}, nil
}

func (e *BuildExecutor) runBuildVM(ctx context.Context, id, runDir, diffPath string, req env.RunRequest) error {
	roDisk, err := blk.OpenReadOnlyDisk(req.BaseImage)
	if err != nil {
		return err
	}
	defer roDisk.Close()

	nbdAtt, err := e.opts.NBDPool.Attach(ctx, roDisk)
	if err != nil {
		return err
	}
	defer nbdAtt.Detach()

	sbNet, err := e.opts.NetMgr.Setup(ctx, sbnet.Policy{AllowInternetAccess: true})
	if err != nil {
		return err
	}
	defer sbNet.Close()

	cg, err := createCgroup(id, e.opts.VCPU, e.opts.MemoryMB)
	if err != nil {
		return err
	}
	defer cg.remove()

	apiSock := filepath.Join(runDir, "api.sock")
	vsockPath := filepath.Join(runDir, "vsock.sock")
	cmd, err := startFirecracker(e.opts.FirecrackerBin, apiSock, cg, sbNet.NetNSFD())
	if err != nil {
		return err
	}
	exitCh := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exitCh)
	}()
	defer func() {
		select {
		case <-exitCh:
		default:
			_ = cmd.Process.Kill()
			<-exitCh
		}
	}()

	sockTicker := time.NewTicker(10 * time.Millisecond)
	defer sockTicker.Stop()
	for {
		if _, statErr := os.Stat(apiSock); statErr == nil {
			break
		}
		select {
		case <-exitCh:
			return errors.New("sandbox: firecracker exited before api socket ready")
		case <-ctx.Done():
			return ctx.Err()
		case <-sockTicker.C:
		}
	}

	if err := newFirecrackerClient(apiSock).configureAndStart(ctx, firecrackerConfig{
		KernelImagePath: e.opts.KernelImagePath,
		BootArgs:        "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=" + env.SystemAgentBinPath + " bowl.mode=build",
		RootfsPath:      nbdAtt.DevicePath,
		RootfsReadOnly:  true,
		ExtraDrives: []firecrackerDrive{
			{DriveID: "diff", PathOnHost: diffPath, IsReadOnly: false},
		},
		VsockUDSPath: vsockPath,
		VCPU:         e.opts.VCPU,
		MemoryMB:     e.opts.MemoryMB,
		NetIface: firecrackerNetIface{
			IfaceID:     "eth0",
			HostDevName: sbnet.TapName,
			GuestMAC:    sbnet.GuestMAC,
		},
	}); err != nil {
		return err
	}
	if err := cg.isolateVCPUs(cmd.Process.Pid, e.opts.VCPU); err != nil {
		return err
	}

	agentClient := agentproto.NewClient(vsockPath)
	defer agentClient.Close()

	initReq := agentproto.InitRequest{
		SandboxID: id,
		Env:       req.Env,
		Workdir:   "/",
		Network: &agentproto.GuestNetConfig{
			IP:         sbnet.GuestCIDR,
			Gateway:    sbnet.TapGatewayIP,
			DNSServers: []string{sbnet.TapGatewayIP},
		},
	}
	initTicker := time.NewTicker(20 * time.Millisecond)
	defer initTicker.Stop()
	for {
		initReq.UnixTimeNano = time.Now().UnixNano()
		if err := agentClient.Init(ctx, initReq); err == nil {
			break
		}
		select {
		case <-exitCh:
			return errors.New("sandbox: firecracker exited during build init")
		case <-ctx.Done():
			return ctx.Err()
		case <-initTicker.C:
		}
	}

	dl, _ := ctx.Deadline()
	execTimeoutSec := max(1, int(time.Until(dl)/time.Second))
	execResp, err := agentClient.Exec(ctx, agentproto.ExecRequest{
		Cmd:        req.Cmd,
		Cwd:        "/",
		TimeoutSec: execTimeoutSec,
	})
	if err != nil {
		return fmt.Errorf("sandbox: build exec: %w", err)
	}
	if execResp.ExitCode != 0 {
		stderrTail := execResp.Stderr
		if len(stderrTail) > buildOutputTailBytes {
			stderrTail = stderrTail[len(stderrTail)-buildOutputTailBytes:]
		}
		stdoutTail := execResp.Stdout
		if len(stdoutTail) > buildOutputTailBytes {
			stdoutTail = stdoutTail[len(stdoutTail)-buildOutputTailBytes:]
		}
		return fmt.Errorf("sandbox: build RUN failed (exit %d): stderr=%q stdout=%q",
			execResp.ExitCode, strings.TrimSpace(stderrTail), strings.TrimSpace(stdoutTail))
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	shutdownErr := agentClient.Shutdown(shutdownCtx)
	shutdownCancel()
	if shutdownErr != nil {
		return fmt.Errorf("sandbox: build shutdown: %w", shutdownErr)
	}

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-exitCh:
		return nil
	case <-timer.C:
		return errors.New("sandbox: firecracker did not exit after build shutdown")
	}
}

func extractOverlayUpper(upperDir, ociDiffDir, allowedRoot string) error {
	if err := os.MkdirAll(ociDiffDir, 0o755); err != nil {
		return err
	}

	type dirMeta struct {
		srcPath string
		dstPath string
		st      unix.Stat_t
	}
	var dirs []dirMeta
	hardlinks := make(map[[2]uint64]string)

	err := filepath.WalkDir(upperDir, func(srcPath string, _ fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if srcPath == upperDir {
			return nil
		}
		rel, err := filepath.Rel(upperDir, srcPath)
		if err != nil {
			return err
		}
		absPath := path.Join("/", filepath.ToSlash(rel))
		dstPath := filepath.Join(ociDiffDir, rel)

		var st unix.Stat_t
		if err := unix.Lstat(srcPath, &st); err != nil {
			return err
		}
		ftype := st.Mode & unix.S_IFMT
		isInside := allowedRoot == "/" || absPath == allowedRoot || strings.HasPrefix(absPath, allowedRoot+"/")

		if ftype == unix.S_IFDIR {
			var opqBuf [1]byte
			n, xerr := unix.Lgetxattr(srcPath, "trusted.overlay.opaque", opqBuf[:])
			isOpaque := xerr == nil && n == 1 && opqBuf[0] == 'y'
			if !isInside && (isOpaque || !strings.HasPrefix(allowedRoot, absPath+"/")) {
				return fmt.Errorf("%w: build RUN modified %q outside allowed root %q", env.ErrPolicyViolation, absPath, allowedRoot)
			}
			if err := os.MkdirAll(dstPath, 0o755); err != nil {
				return err
			}
			if isOpaque {
				if err := os.WriteFile(filepath.Join(dstPath, ".wh..wh..opq"), nil, 0o644); err != nil {
					return err
				}
			}
			dirs = append(dirs, dirMeta{srcPath: srcPath, dstPath: dstPath, st: st})
			return nil
		}

		if !isInside {
			return fmt.Errorf("%w: build RUN modified %q outside allowed root %q", env.ErrPolicyViolation, absPath, allowedRoot)
		}

		if ftype == unix.S_IFCHR && unix.Major(uint64(st.Rdev)) == 0 && unix.Minor(uint64(st.Rdev)) == 0 {
			whPath := filepath.Join(filepath.Dir(dstPath), ".wh."+filepath.Base(dstPath))
			return os.WriteFile(whPath, nil, 0o644)
		}

		switch ftype {
		case unix.S_IFREG:
			if st.Nlink > 1 {
				key := [2]uint64{uint64(st.Dev), st.Ino}
				if firstDst, ok := hardlinks[key]; ok {
					return os.Link(firstDst, dstPath)
				}
				hardlinks[key] = dstPath
			}
			in, err := os.Open(srcPath)
			if err != nil {
				return err
			}
			out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
			if err != nil {
				in.Close()
				return err
			}
			_, copyErr := io.Copy(out, in)
			in.Close()
			if closeErr := out.Close(); copyErr != nil || closeErr != nil {
				return errors.Join(copyErr, closeErr)
			}
		case unix.S_IFLNK:
			target, err := os.Readlink(srcPath)
			if err != nil {
				return err
			}
			if err := os.Symlink(target, dstPath); err != nil {
				return err
			}
		case unix.S_IFIFO:
			if err := unix.Mkfifo(dstPath, st.Mode&0o7777); err != nil {
				return err
			}
		case unix.S_IFCHR, unix.S_IFBLK:
			if err := unix.Mknod(dstPath, st.Mode, int(st.Rdev)); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: unsupported file type at %q", ErrInvalidInput, absPath)
		}

		return applyExtractedMeta(srcPath, dstPath, st, ftype == unix.S_IFLNK)
	})
	if err != nil {
		return err
	}

	for _, dir := range slices.Backward(dirs) {
		if err := applyExtractedMeta(dir.srcPath, dir.dstPath, dir.st, false); err != nil {
			return err
		}
	}
	return nil
}

func applyExtractedMeta(srcPath, dstPath string, st unix.Stat_t, isSymlink bool) error {
	if err := unix.Lchown(dstPath, int(st.Uid), int(st.Gid)); err != nil {
		return err
	}
	if !isSymlink {
		if err := unix.Chmod(dstPath, st.Mode&0o7777); err != nil {
			return err
		}
	}
	sz, err := unix.Llistxattr(srcPath, nil)
	if err != nil && !errors.Is(err, unix.ENOTSUP) && !errors.Is(err, unix.ENOSYS) {
		return err
	}
	if err == nil && sz > 0 {
		buf := make([]byte, sz)
		n, err := unix.Llistxattr(srcPath, buf)
		if err != nil {
			return err
		}
		for rawName := range bytes.SplitSeq(buf[:n], []byte{0}) {
			if len(rawName) == 0 {
				continue
			}
			name := string(rawName)
			if strings.HasPrefix(name, "trusted.overlay.") || strings.HasPrefix(name, "user.overlay.") {
				continue
			}
			vsz, err := unix.Lgetxattr(srcPath, name, nil)
			if err != nil {
				return err
			}
			val := make([]byte, vsz)
			if vsz > 0 {
				vn, err := unix.Lgetxattr(srcPath, name, val)
				if err != nil {
					return err
				}
				val = val[:vn]
			}
			if err := unix.Lsetxattr(dstPath, name, val, 0); err != nil {
				return err
			}
		}
	}
	return unix.UtimesNanoAt(unix.AT_FDCWD, dstPath, []unix.Timespec{st.Atim, st.Mtim}, unix.AT_SYMLINK_NOFOLLOW)
}
