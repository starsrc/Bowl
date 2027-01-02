//go:build !linux && !darwin

package main

import (
	"errors"
	"os"
)

func openPTY(_, _ uint16) (*os.File, *os.File, error) {
	return nil, nil, errors.New("bowl-agent: pty requires linux or darwin")
}
