//go:build unix

package guestagent

import (
	"errors"
	"os"
	"os/signal"
	"syscall"
)

func defaultWait4NoHang() (reapedPID int, status ExitStatus, ok bool, waitErr error) {
	var ws syscall.WaitStatus
	for {
		pid, err := syscall.Wait4(-1, &ws, syscall.WNOHANG, nil)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if errors.Is(err, syscall.ECHILD) || pid == 0 {
			return 0, ExitStatus{}, false, nil
		}
		if err != nil {
			return 0, ExitStatus{}, false, err
		}
		st := ExitStatus{
			PID:    pid,
			Exited: true,
		}
		if ws.Exited() {
			st.ExitCode = ws.ExitStatus()
		} else if ws.Signaled() {
			sig := int(ws.Signal())
			st.Signal = sig
			st.ExitCode = 128 + sig
		}
		return pid, st, true, nil
	}
}

func notifySIGCHLD(ch chan<- os.Signal) {
	signal.Notify(ch, syscall.SIGCHLD)
}

func stopSIGCHLD(ch chan<- os.Signal) {
	signal.Stop(ch)
}

func killProcess(pid, sig int) error {
	if pid <= 0 {
		return ErrProcessNotFound
	}
	if sig == 0 {
		sig = int(syscall.SIGTERM)
	}
	err := syscall.Kill(pid, syscall.Signal(sig))
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}
