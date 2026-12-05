package disk

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC3Step18_NodeStore_DefaultMemTableSizeIs512KiBAndHonorsOverride(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	gotDefault := DefaultMemTableSizeBytes
	require.Equal(t, 512<<10, gotDefault)

	defaultNode, err := OpenNode(NodeOptions{
		DataDir: t.TempDir(),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, defaultNode.Close(ctx))
	})
	require.Equal(t, uint64(512<<10), defaultNode.memTableSize)

	overrideNode, err := OpenNode(NodeOptions{
		DataDir:           t.TempDir(),
		MemTableSizeBytes: 2 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, overrideNode.Close(ctx))
	})
	require.Equal(t, uint64(2<<20), overrideNode.memTableSize)
}
