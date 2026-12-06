//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd

package cli

import (
	"context"
	"io"
)

type noopPTYTerminal struct{}

func defaultPTYTerminal() ptyTerminal {
	return noopPTYTerminal{}
}

func (noopPTYTerminal) IsTTY(io.Reader) bool {
	return false
}

func (noopPTYTerminal) MakeRaw(io.Reader) (func(), error) {
	return nil, nil
}

func (noopPTYTerminal) Size(io.Reader) (ptySize, bool) {
	return ptySize{}, false
}

func (noopPTYTerminal) WatchResize(context.Context, io.Reader) <-chan ptySize {
	return nil
}
