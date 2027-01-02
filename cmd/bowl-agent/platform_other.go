//go:build !linux

package main

import (
	"errors"
	"log"
	"syscall"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func platformSetClock(int64) error {
	return errors.New("bowl-agent: clock_settime requires linux")
}

func platformSetHostname(string) error {
	return errors.New("bowl-agent: sethostname requires linux")
}

func platformConfigureNet(*agentproto.GuestNetConfig) error {
	return errors.New("bowl-agent: network configuration requires linux")
}

func applyCgroupFD(*syscall.SysProcAttr, int) {}

func main() {
	log.Fatal("bowl-agent: linux guest only")
}
