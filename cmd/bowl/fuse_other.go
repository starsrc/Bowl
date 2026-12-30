//go:build !linux

package main

import (
	"errors"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/client"
)

func (a *app) mountVolume(_ *cobra.Command, _ *client.Client, _ fuseMountOptions) error {
	return errors.New("volume mount is only supported on Linux")
}

func unmountVolume(_ string) error {
	return errors.New("volume umount is only supported on Linux")
}
