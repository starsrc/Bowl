//go:build !unix

package guestagent

import "os"

func defaultWait4NoHang() (int, ExitStatus, bool, error) {
	return 0, ExitStatus{}, false, ErrUnsupportedOS
}

func notifySIGCHLD(_ chan<- os.Signal) {}

func stopSIGCHLD(_ chan<- os.Signal) {}

func killProcess(_ int, _ int) error {
	return ErrUnsupportedOS
}
