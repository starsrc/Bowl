//go:build linux || darwin || freebsd || openbsd || netbsd

package cli

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUnixPTYTerminal_DefaultAndNonFileReader(t *testing.T) {
	term := defaultPTYTerminal()
	require.IsType(t, osPTYTerminal{}, term)

	nonFile := strings.NewReader("input")

	fd, ok := fileDescriptor(nonFile)
	require.False(t, ok)
	require.Equal(t, -1, fd)

	require.False(t, term.IsTTY(nil))
	require.False(t, term.IsTTY(nonFile))

	restore, err := term.MakeRaw(nonFile)
	require.NoError(t, err)
	require.Nil(t, restore)

	sz, ok := term.Size(nonFile)
	require.False(t, ok)
	require.Equal(t, ptySize{}, sz)

	resizeCh := term.WatchResize(t.Context(), nonFile)
	require.Nil(t, resizeCh)
}

func TestUnixPTYTerminal_PipeReader(t *testing.T) {
	pr, pw, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = pr.Close()
		_ = pw.Close()
	})

	term := defaultPTYTerminal()

	fd, ok := fileDescriptor(pr)
	require.True(t, ok)
	require.Equal(t, int(pr.Fd()), fd)

	require.False(t, term.IsTTY(pr))

	restore, rawErr := term.MakeRaw(pr)
	require.Error(t, rawErr)
	require.Nil(t, restore)

	sz, ok := term.Size(pr)
	require.False(t, ok)
	require.Equal(t, ptySize{}, sz)

	resizeCh := term.WatchResize(t.Context(), pr)
	require.Nil(t, resizeCh)
}
