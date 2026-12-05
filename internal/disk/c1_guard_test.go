package disk

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/fsmodel"
)

func TestC1Step2_ASTGuard_DiskDoesNotDuplicateEpochCtxKey(t *testing.T) {
	t.Parallel()

	entries, err := os.ReadDir(".")
	require.NoError(t, err)

	fset := token.NewFileSet()
	var violations []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, parseErr := parser.ParseFile(fset, filepath.Join(".", name), nil, 0)
		require.NoError(t, parseErr)

		ast.Inspect(file, func(n ast.Node) bool {
			spec, ok := n.(*ast.TypeSpec)
			if !ok {
				return true
			}
			if spec.Name != nil && spec.Name.Name == "epochCtxKey" {
				pos := fset.Position(spec.Pos())
				violations = append(violations, pos.String())
			}
			return true
		})
	}
	require.Empty(t, violations, "internal/disk must alias WriterEpoch helpers from internal/fsmodel instead of declaring epochCtxKey")
}

func TestC1Step2_CanonicalWriterEpochAndSentinels_SharedBetweenFSModelAndDisk(t *testing.T) {
	t.Parallel()

	ctxFromFSModel := fsmodel.WithWriterEpoch(context.Background(), 42)
	require.Equal(t, uint64(42), WriterEpochFromContext(ctxFromFSModel))
	require.Equal(t, uint64(42), writerEpochFromContext(ctxFromFSModel))

	ctxFromDisk := WithWriterEpoch(context.Background(), 99)
	require.Equal(t, uint64(99), fsmodel.WriterEpochFromContext(ctxFromDisk))

	require.ErrorIs(t, ErrStaleEpoch, fsmodel.ErrStaleEpoch)
	require.Same(t, fsmodel.ErrStaleEpoch, ErrStaleEpoch)
	require.ErrorIs(t, ErrPerm, fsmodel.ErrPerm)
	require.ErrorIs(t, ErrNotFound, fsmodel.ErrNotFound)
	require.ErrorIs(t, ErrExist, fsmodel.ErrExist)
	require.ErrorIs(t, ErrClosed, fsmodel.ErrClosed)
	require.ErrorIs(t, ErrDiskKindMismatch, fsmodel.ErrDiskKindMismatch)
}

func TestC1Step2_BranchBackend_GivenStaleFSModelWriterEpoch_RejectsWriteWithErrStaleEpoch(t *testing.T) {
	t.Parallel()

	node, err := OpenNode(NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	info, err := node.CreateDisk(ctx, "c1-branch-backend", 16<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	mntRes, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	staleEpoch := mntRes.Mount.WriterEpoch

	_, err = node.MountBranch(ctx, diskID, DefaultBranchName, false, true)
	require.NoError(t, err)

	backend := NewBranchBackend(node, diskID, DefaultBranchName)
	require.NotNil(t, backend)

	staleCtx := fsmodel.WithWriterEpoch(ctx, staleEpoch)
	_, err = backend.Create(staleCtx, RootIno, "stale.txt", ModeRegular|0o644, 0, 0)
	require.ErrorIs(t, err, fsmodel.ErrStaleEpoch)
	require.ErrorIs(t, err, ErrStaleEpoch)
}
