//go:build linux

package egress

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

type osChildProcess struct {
	cmd *exec.Cmd
}

func (p *osChildProcess) PID() int {
	if p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

func (p *osChildProcess) Wait() error {
	if p.cmd == nil {
		return nil
	}
	return p.cmd.Wait()
}

func (p *osChildProcess) SignalStop() error {
	if p.cmd == nil || p.cmd.Process == nil {
		return nil
	}
	return p.cmd.Process.Signal(syscall.SIGTERM)
}

func (p *osChildProcess) Kill() error {
	if p.cmd == nil || p.cmd.Process == nil {
		return nil
	}
	return p.cmd.Process.Kill()
}

func BuildChildSysProcAttr(uid, gid uint32) *syscall.SysProcAttr {
	return &syscall.SysProcAttr{
		Credential: &syscall.Credential{
			Uid:         uid,
			Gid:         gid,
			NoSetGroups: true,
		},
		Pdeathsig: syscall.SIGKILL,
	}
}

func spawnPlatformChild(_ context.Context, cfg SupervisorConfig) (ChildProcess, net.Conn, error) {
	binPath := strings.TrimSpace(cfg.BinaryPath)
	if binPath == "" {
		binPath = "/proc/self/exe"
	}

	preboundFiles, err := cfg.PreBoundSockets.ExtraFiles()
	if err != nil {
		return nil, nil, fmt.Errorf("dup pre-bound sockets: %w", err)
	}
	closeExtra := func(files []*os.File) {
		for _, f := range files {
			if f != nil {
				_ = f.Close()
			}
		}
	}

	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		closeExtra(preboundFiles)
		return nil, nil, fmt.Errorf("socketpair for egress ipc: %w", err)
	}
	if _, fcntlErr := unix.FcntlInt(uintptr(fds[1]), unix.F_SETFD, 0); fcntlErr != nil {
		_ = unix.Close(fds[0])
		_ = unix.Close(fds[1])
		closeExtra(preboundFiles)
		return nil, nil, fmt.Errorf("clear cloexec on child ipc fd: %w", fcntlErr)
	}

	parentIPCFile := os.NewFile(uintptr(fds[0]), "egress-ipc-parent")
	childIPCFile := os.NewFile(uintptr(fds[1]), "egress-ipc-child")

	extraFiles := make([]*os.File, 0, len(preboundFiles)+1)
	extraFiles = append(extraFiles, preboundFiles...)
	extraFiles = append(extraFiles, childIPCFile)

	cmd := exec.Command(binPath, cfg.Args...)
	cmd.ExtraFiles = extraFiles
	cmd.SysProcAttr = BuildChildSysProcAttr(cfg.EgressUID, cfg.EgressGID)
	if len(cfg.Env) > 0 {
		cmd.Env = cfg.Env
	}
	if cfg.Stderr != nil {
		cmd.Stderr = cfg.Stderr
	}

	if startErr := cmd.Start(); startErr != nil {
		closeExtra(extraFiles)
		_ = parentIPCFile.Close()
		return nil, nil, fmt.Errorf("start egress child %s: %w", binPath, startErr)
	}
	closeExtra(extraFiles)

	parentConn, err := net.FileConn(parentIPCFile)
	_ = parentIPCFile.Close()
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, nil, fmt.Errorf("wrap parent ipc socket: %w", err)
	}

	return &osChildProcess{cmd: cmd}, parentConn, nil
}
