//go:build !linux

package net

import (
	"context"
	"errors"
)

var errLinuxRequired = errors.New("net: linux host required")

type Manager struct{}

type SandboxNet struct {
	Slot Slot
}

func Preflight() error {
	return errLinuxRequired
}

func NewManager(ManagerConfig) (*Manager, error) {
	return nil, errLinuxRequired
}

func (*Manager) CompilePolicy(p Policy) (CompiledPolicy, error) {
	return CompilePolicy(p, defaultGlobalDenyCIDRs)
}

func (*Manager) Setup(context.Context, Policy) (*SandboxNet, error) {
	return nil, errLinuxRequired
}

func (*Manager) Close() error {
	return nil
}

func (*SandboxNet) NetNSFD() int {
	return -1
}

func (*SandboxNet) UpdatePolicy(Policy) error {
	return errLinuxRequired
}

func (*SandboxNet) Close() error {
	return nil
}
