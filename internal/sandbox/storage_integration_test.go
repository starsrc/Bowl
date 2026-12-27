package sandbox_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

func TestUncommittedDestroyFlushesToUpperAndVisibleToNextRWSandbox(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := t.Context()

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "shutdown-flush-upper-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sb1: %v", err)
	}

	if _, err := env.volumes.CreateBranch(ctx, sb1.VolumeID, "feat", sb1.Branch); err != nil {
		t.Fatalf("CreateBranch feat: %v", err)
	}
	if _, err := env.volumes.WriteFile(ctx, sb1.VolumeID, "feat", "/feat.txt", []byte("from-feat\n"), volume.WritePathOptions{
		Mode: 0o644,
	}); err != nil {
		t.Fatalf("WriteFile feat: %v", err)
	}
	if _, err := env.volumes.CommitBranch(ctx, sb1.VolumeID, "feat", volume.CommitOptions{
		Message: "feat commit",
	}); err != nil {
		t.Fatalf("CommitBranch feat: %v", err)
	}

	dev1 := env.blockDevice(t, sb1.ID)
	fileA := filepath.Join(t.TempDir(), "a.txt")
	if err := os.WriteFile(fileA, []byte("alpha-uncommitted\n"), 0o644); err != nil {
		t.Fatalf("WriteFile a.txt: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /a.txt", fileA),
	})

	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	vm1, ok := env.mockVMM.VM(string(sb1.ID))
	if !ok {
		t.Fatalf("missing FakeVM record for %s", sb1.ID)
	}
	if got := vm1.FreezeCount(); got != 1 {
		t.Errorf("FreezeCount() on RW destroy = %d, want 1", got)
	}
	if got := env.mgr.FlushStats().ShutdownFlushCount; got != 1 {
		t.Errorf("ShutdownFlushCount = %d, want 1", got)
	}

	commitsAfterDestroy, err := env.volumes.Log(ctx, sb1.VolumeID, sb1.Branch, volume.LogOptions{})
	if err != nil {
		t.Fatalf("Log after destroy: %v", err)
	}
	if len(commitsAfterDestroy) != 1 {
		t.Errorf("commit count after destroy = %d, want 1", len(commitsAfterDestroy))
	}

	br, err := env.volumes.GetBranch(ctx, sb1.VolumeID, sb1.Branch)
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if br.CommitID != sb1.BaseCommitID {
		t.Errorf("branch CommitID = %s, want %s", br.CommitID, sb1.BaseCommitID)
	}
	if !br.HasUncommittedUpper || br.UpperLayerID == "" {
		t.Fatalf("branch after destroy = %+v, want HasUncommittedUpper=true and non-empty UpperLayerID", br)
	}
	env.assertNoVolumeDeltaEntries(t, sb1.VolumeID)

	gotA, err := env.volumes.ReadFile(ctx, sb1.VolumeID, sb1.Branch, "/a.txt")
	if err != nil || string(gotA) != "alpha-uncommitted\n" {
		t.Errorf("ReadFile(branch, /a.txt) = (%q, %v), want %q", string(gotA), err, "alpha-uncommitted\n")
	}
	if _, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(sb1.BaseCommitID), "/a.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Errorf("ReadFile(baseCommit, /a.txt) = %v, want ErrNotFound", err)
	}

	if _, err := env.volumes.Merge(ctx, sb1.VolumeID, sb1.Branch, "feat", volume.MergeOptions{
		Message: "merge blocked by dirty upper",
	}); !errors.Is(err, volume.ErrUpperDirty) {
		t.Errorf("Merge with dirty upper = %v, want ErrUpperDirty", err)
	}

	sb2, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create sb2: %v", err)
	}
	dev2 := env.blockDevice(t, sb2.ID)
	parsed2, err := ext4blk.ReadFS(dev2)
	if err != nil {
		t.Fatalf("ReadFS sb2: %v", err)
	}
	gotA2, err := parsed2.ReadFile(parsed2.ByPath["/a.txt"])
	if err != nil || string(gotA2) != "alpha-uncommitted\n" {
		t.Errorf("sb2 /a.txt = (%q, %v), want %q", string(gotA2), err, "alpha-uncommitted\n")
	}
	if err := env.mgr.Destroy(ctx, sb2.ID); err != nil {
		t.Fatalf("Destroy sb2: %v", err)
	}
	env.assertNoVolumeDeltaEntries(t, sb1.VolumeID)

	if _, err := env.volumes.ResetBranch(ctx, sb1.VolumeID, sb1.Branch, string(sb1.BaseCommitID), volume.ResetBranchOptions{}); err != nil {
		t.Fatalf("ResetBranch: %v", err)
	}
	if _, err := env.volumes.Merge(ctx, sb1.VolumeID, sb1.Branch, "feat", volume.MergeOptions{
		Message: "merge after reset",
	}); err != nil {
		t.Fatalf("volumes.Merge after reset: %v", err)
	}
	gotFeat, err := env.volumes.ReadFile(ctx, sb1.VolumeID, sb1.Branch, "/feat.txt")
	if err != nil || string(gotFeat) != "from-feat\n" {
		t.Errorf("merged /feat.txt = (%q, %v), want %q", string(gotFeat), err, "from-feat\n")
	}
	if _, err := env.volumes.ReadFile(ctx, sb1.VolumeID, sb1.Branch, "/a.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Errorf("ReadFile(/a.txt) after reset = %v, want ErrNotFound", err)
	}
}

func TestCommitThenUncommittedDestroyKeepsPostCommitInUpper(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := t.Context()

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "commit-then-upper-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sb1: %v", err)
	}

	dev1 := env.blockDevice(t, sb1.ID)
	payloadDir := t.TempDir()
	fileBase := filepath.Join(payloadDir, "c1.txt")
	if err := os.WriteFile(fileBase, []byte("from-commit-c1\n"), 0o644); err != nil {
		t.Fatalf("WriteFile c1.txt: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /c1.txt", fileBase),
	})

	c1, err := env.mgr.CommitActiveMount(ctx, sb1.ID, volume.CommitOptions{
		Message: "commit C1",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("CommitActiveMount C1: %v", err)
	}

	fileC := filepath.Join(payloadDir, "c.txt")
	if err := os.WriteFile(fileC, []byte("uncommitted-c-after-c1\n"), 0o644); err != nil {
		t.Fatalf("WriteFile c.txt: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /c.txt", fileC),
	})

	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	br, err := env.volumes.GetBranch(ctx, sb1.VolumeID, sb1.Branch)
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if br.CommitID != c1.ID {
		t.Errorf("branch CommitID = %s, want %s", br.CommitID, c1.ID)
	}
	if !br.HasUncommittedUpper {
		t.Errorf("branch HasUncommittedUpper = false, want true")
	}
	env.assertNoVolumeDeltaEntries(t, sb1.VolumeID)

	if _, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c1.ID), "/c.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Errorf("ReadFile(C1, /c.txt) = %v, want ErrNotFound", err)
	}
	if got, err := env.volumes.ReadFile(ctx, sb1.VolumeID, sb1.Branch, "/c.txt"); err != nil || string(got) != "uncommitted-c-after-c1\n" {
		t.Errorf("ReadFile(branch, /c.txt) = (%q, %v), want %q", string(got), err, "uncommitted-c-after-c1\n")
	}

	sb2, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create sb2: %v", err)
	}
	if sb2.BaseCommitID != c1.ID {
		t.Errorf("sb2.BaseCommitID = %s, want %s", sb2.BaseCommitID, c1.ID)
	}

	dev2 := env.blockDevice(t, sb2.ID)
	parsed2, err := ext4blk.ReadFS(dev2)
	if err != nil {
		t.Fatalf("ReadFS sb2: %v", err)
	}
	if got, err := parsed2.ReadFile(parsed2.ByPath["/c1.txt"]); err != nil || string(got) != "from-commit-c1\n" {
		t.Errorf("sb2 /c1.txt = (%q, %v), want %q", string(got), err, "from-commit-c1\n")
	}
	if got, err := parsed2.ReadFile(parsed2.ByPath["/c.txt"]); err != nil || string(got) != "uncommitted-c-after-c1\n" {
		t.Errorf("sb2 /c.txt = (%q, %v), want %q", string(got), err, "uncommitted-c-after-c1\n")
	}

	fileC2 := filepath.Join(payloadDir, "c2.txt")
	if err := os.WriteFile(fileC2, []byte("from-commit-c2\n"), 0o644); err != nil {
		t.Fatalf("WriteFile c2.txt: %v", err)
	}
	mutateSandboxFS(t, dev2, []string{
		fmt.Sprintf("write %s /c2.txt", fileC2),
	})

	c2, err := env.mgr.CommitActiveMount(ctx, sb2.ID, volume.CommitOptions{
		Message: "commit C2",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("CommitActiveMount C2: %v", err)
	}
	if len(c2.ParentIDs) != 1 || c2.ParentIDs[0] != c1.ID {
		t.Errorf("C2 ParentIDs = %v, want [%s]", c2.ParentIDs, c1.ID)
	}

	if got, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c2.ID), "/c1.txt"); err != nil || string(got) != "from-commit-c1\n" {
		t.Errorf("C2 /c1.txt = (%q, %v), want %q", string(got), err, "from-commit-c1\n")
	}
	if got, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c2.ID), "/c.txt"); err != nil || string(got) != "uncommitted-c-after-c1\n" {
		t.Errorf("C2 /c.txt = (%q, %v), want %q", string(got), err, "uncommitted-c-after-c1\n")
	}
	if got, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c2.ID), "/c2.txt"); err != nil || string(got) != "from-commit-c2\n" {
		t.Errorf("C2 /c2.txt = (%q, %v), want %q", string(got), err, "from-commit-c2\n")
	}

	if err := env.mgr.Destroy(ctx, sb2.ID); err != nil {
		t.Fatalf("Destroy sb2: %v", err)
	}
	env.assertNoVolumeDeltaEntries(t, sb1.VolumeID)
}

func TestROSandboxReadsCommittedHeadAndCannotMutate(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := t.Context()

	vol, _, err := env.volumes.CreateVolume(ctx, volume.CreateOptions{
		Name: "ro-head-vol",
		Kind: volume.KindRootfs,
		Rootfs: &volume.RootfsSource{
			ImageRef:    "bowl/base:v8",
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	if _, err := env.volumes.WriteFile(ctx, vol.ID, vol.DefaultBranch, "/head.txt", []byte("committed-head\n"), volume.WritePathOptions{
		Mode: 0o644,
	}); err != nil {
		t.Fatalf("WriteFile head.txt: %v", err)
	}
	headCommit, err := env.volumes.CommitBranch(ctx, vol.ID, vol.DefaultBranch, volume.CommitOptions{
		Message: "commit head.txt",
	})
	if err != nil {
		t.Fatalf("CommitBranch: %v", err)
	}

	volDeltaDir := filepath.Join(env.blockDataDir, "branch-deltas", string(vol.ID))

	sbRO, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: vol.ID,
			Branch:   vol.DefaultBranch,
			ReadOnly: true,
		},
	})
	if err != nil {
		t.Fatalf("Create sbRO: %v", err)
	}
	if sbRO.BaseCommitID != headCommit.ID {
		t.Errorf("sbRO.BaseCommitID = %s, want %s", sbRO.BaseCommitID, headCommit.ID)
	}

	if _, err := os.Stat(volDeltaDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("os.Stat(%s) for RO sandbox = %v, want ErrNotExist", volDeltaDir, err)
	}

	devRO := env.blockDevice(t, sbRO.ID)
	parsedRO, err := ext4blk.ReadFS(devRO)
	if err != nil {
		t.Fatalf("ReadFS sbRO: %v", err)
	}
	gotHead, err := parsedRO.ReadFile(parsedRO.ByPath["/head.txt"])
	if err != nil || string(gotHead) != "committed-head\n" {
		t.Errorf("RO sandbox /head.txt = (%q, %v), want %q", string(gotHead), err, "committed-head\n")
	}

	if _, err := env.mgr.CommitActiveMount(ctx, sbRO.ID, volume.CommitOptions{Message: "ro cannot commit"}); !errors.Is(err, sandbox.ErrReadOnly) {
		t.Errorf("CommitActiveMount(RO) = %v, want ErrReadOnly", err)
	}

	if err := env.mgr.Destroy(ctx, sbRO.ID); err != nil {
		t.Fatalf("Destroy sbRO: %v", err)
	}
	vmRO, ok := env.mockVMM.VM(string(sbRO.ID))
	if !ok {
		t.Fatalf("missing FakeVM record for %s", sbRO.ID)
	}
	if got := vmRO.FreezeCount(); got != 0 {
		t.Errorf("RO teardown FreezeCount() = %d, want 0", got)
	}
	if _, err := os.Stat(volDeltaDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("os.Stat(%s) after RO destroy = %v, want ErrNotExist", volDeltaDir, err)
	}

	br, err := env.volumes.GetBranch(ctx, vol.ID, vol.DefaultBranch)
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if br.CommitID != headCommit.ID {
		t.Errorf("branch CommitID after RO destroy = %s, want %s", br.CommitID, headCommit.ID)
	}
}

func TestWriteFileToUpperVisibleToNextRWSandbox(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := t.Context()

	vol, _, err := env.volumes.CreateVolume(ctx, volume.CreateOptions{
		Name: "writefile-upper-rw-vol",
		Kind: volume.KindRootfs,
		Rootfs: &volume.RootfsSource{
			ImageRef:    "bowl/base:v8",
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	if _, err := env.volumes.WriteFile(ctx, vol.ID, vol.DefaultBranch, "/base.txt", []byte("committed-base\n"), volume.WritePathOptions{
		Mode: 0o644,
	}); err != nil {
		t.Fatalf("WriteFile base.txt: %v", err)
	}
	c1, err := env.volumes.CommitBranch(ctx, vol.ID, vol.DefaultBranch, volume.CommitOptions{
		Message: "commit base",
	})
	if err != nil {
		t.Fatalf("CommitBranch base: %v", err)
	}

	br, err := env.volumes.WriteFile(ctx, vol.ID, vol.DefaultBranch, "/written.txt", []byte("upper-only\n"), volume.WritePathOptions{
		Mode: 0o644,
	})
	if err != nil {
		t.Fatalf("WriteFile written.txt: %v", err)
	}
	if br.CommitID != c1.ID || !br.HasUncommittedUpper {
		t.Fatalf("branch after WriteFile = %+v, want CommitID=%s and HasUncommittedUpper=true", br, c1.ID)
	}

	commits, err := env.volumes.Log(ctx, vol.ID, vol.DefaultBranch, volume.LogOptions{})
	if err != nil {
		t.Fatalf("Log: %v", err)
	}
	if len(commits) != 2 {
		t.Errorf("commit count after WriteFile = %d, want 2 (no auto-commit)", len(commits))
	}

	sbAfterWrite, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: vol.ID,
			Branch:   vol.DefaultBranch,
		},
	})
	if err != nil {
		t.Fatalf("Create RW sandbox after WriteFile: %v", err)
	}
	if sbAfterWrite.BaseCommitID != c1.ID {
		t.Errorf("sbAfterWrite.BaseCommitID = %s, want %s", sbAfterWrite.BaseCommitID, c1.ID)
	}
	devAfterWrite := env.blockDevice(t, sbAfterWrite.ID)
	parsedAfterWrite, err := ext4blk.ReadFS(devAfterWrite)
	if err != nil {
		t.Fatalf("ReadFS sbAfterWrite: %v", err)
	}
	if got, err := parsedAfterWrite.ReadFile(parsedAfterWrite.ByPath["/base.txt"]); err != nil || string(got) != "committed-base\n" {
		t.Errorf("sbAfterWrite /base.txt = (%q, %v), want %q", string(got), err, "committed-base\n")
	}
	if got, err := parsedAfterWrite.ReadFile(parsedAfterWrite.ByPath["/written.txt"]); err != nil || string(got) != "upper-only\n" {
		t.Errorf("sbAfterWrite /written.txt = (%q, %v), want %q", string(got), err, "upper-only\n")
	}
	if err := env.mgr.Destroy(ctx, sbAfterWrite.ID); err != nil {
		t.Fatalf("Destroy sbAfterWrite: %v", err)
	}
	env.assertNoVolumeDeltaEntries(t, vol.ID)
}
