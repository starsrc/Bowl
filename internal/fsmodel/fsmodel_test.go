package fsmodel

import (
	"context"
	"os/exec"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestC1Step1_DepGuard_FSModelIsPureLeafPackage(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "github.com/starsrc/bowl/internal/fsmodel")
	cmd.Env = append(cmd.Environ(), "GOWORK=off", "GOOS=linux", "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "go list -deps failed: %s", string(out))

	var disallowed []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == "" || pkg == "github.com/starsrc/bowl/internal/fsmodel" || pkg == "github.com/google/uuid" {
			continue
		}
		disallowed = append(disallowed, pkg)
	}
	require.Empty(t, disallowed, "internal/fsmodel must depend only on stdlib and github.com/google/uuid")
}

func TestC1Step1_Codecs_RoundTripAndValidation(t *testing.T) {
	t.Parallel()

	wantInode := Inode{
		Ino:           42,
		ParentIno:     1,
		Mode:          ModeSymlink | 0o777,
		Nlink:         1,
		UID:           1000,
		GID:           1000,
		Rdev:          0,
		Size:          9,
		Atime:         111,
		Mtime:         222,
		Ctime:         333,
		Flags:         FlagImmutable,
		Generation:    7,
		WriteSeq:      9,
		SymlinkTarget: []byte("/bin/bash"),
	}
	rawInode, err := EncodeInode(wantInode)
	require.NoError(t, err)
	gotInode, err := DecodeInode(rawInode)
	require.NoError(t, err)
	require.Equal(t, wantInode, gotInode)
	_, err = DecodeInode([]byte{0})
	require.ErrorIs(t, err, ErrInvalidValue)

	wantEntry := Entry{Ino: 99, Mode: ModeRegular | 0o644}
	gotEntry, err := DecodeEntry(EncodeEntry(wantEntry))
	require.NoError(t, err)
	require.Equal(t, wantEntry, gotEntry)
	_, err = DecodeEntry([]byte{1, 2})
	require.ErrorIs(t, err, ErrInvalidValue)

	wantMount := MountMeta{
		ID:          "mount-1",
		BranchName:  DefaultBranchName,
		ReadOnly:    true,
		WriterEpoch: 11,
		MountedAt:   1000,
		ExpiresAt:   2000,
	}
	gotMount, err := DecodeMountMeta(EncodeMountMeta(wantMount))
	require.NoError(t, err)
	require.Equal(t, wantMount, gotMount)
	_, err = DecodeMountMeta([]byte{1, 2, 3})
	require.ErrorIs(t, err, ErrInvalidValue)

	wantBranch := BranchMeta{
		Name:           "feat-x",
		HeadCommitID:   uuid.MustParse("11111111-2222-3333-4444-555555555555"),
		WorkDeltaID:    uuid.MustParse("66666666-7777-8888-9999-aaaaaaaaaaaa"),
		WriterEpoch:    5,
		WorkOwnedBytes: 4096,
		CreatedAt:      10,
		UpdatedAt:      20,
	}
	gotBranch, err := DecodeBranchMeta(EncodeBranchMeta(wantBranch))
	require.NoError(t, err)
	require.Equal(t, wantBranch, gotBranch)
	_, err = DecodeBranchMeta([]byte{1})
	require.ErrorIs(t, err, ErrInvalidValue)
}

func TestC1Step2_WriterEpochContext_CanonicalRoundTrip(t *testing.T) {
	t.Parallel()

	var nilCtx context.Context
	require.Zero(t, WriterEpochFromContext(nilCtx))
	require.Zero(t, WriterEpochFromContext(context.Background()))

	ctx := WithWriterEpoch(context.Background(), 17)
	require.Equal(t, uint64(17), WriterEpochFromContext(ctx))

	ctx = WithWriterEpoch(ctx, 29)
	require.Equal(t, uint64(29), WriterEpochFromContext(ctx))
}

func TestC1Step1_DiskKind_StringAndValidation(t *testing.T) {
	t.Parallel()

	require.Equal(t, "workspace", KindWorkspace.String())
	require.Equal(t, "rootfs", KindRootFS.String())
	require.Equal(t, "unknown", DiskKind(99).String())
	require.True(t, IsValidDiskKind(KindWorkspace))
	require.True(t, IsValidDiskKind(KindRootFS))
	require.False(t, IsValidDiskKind(DiskKind(99)))
}
