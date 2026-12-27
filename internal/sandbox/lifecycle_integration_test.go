package sandbox_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

func TestValidationAndRollbackBehavior(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := t.Context()

	dataVol, _, err := env.volumes.CreateVolume(ctx, volume.CreateOptions{
		Name: "data-only",
		Kind: volume.KindData,
	})
	if err != nil {
		t.Fatalf("CreateVolume data: %v", err)
	}

	invalidCases := []struct {
		name    string
		opts    sandbox.CreateOptions
		wantErr error
	}{
		{
			name:    "neither_existing_nor_new",
			opts:    sandbox.CreateOptions{},
			wantErr: sandbox.ErrInvalidInput,
		},
		{
			name: "both_existing_and_new",
			opts: sandbox.CreateOptions{
				Existing:  &sandbox.ExistingVolumeSpec{VolumeID: "v1", Branch: "main"},
				NewVolume: &sandbox.NewRootfsVolumeSpec{ImageRef: "alpine:latest"},
			},
			wantErr: sandbox.ErrInvalidInput,
		},
		{
			name: "empty_image_ref",
			opts: sandbox.CreateOptions{
				NewVolume: &sandbox.NewRootfsVolumeSpec{ImageRef: ""},
			},
			wantErr: sandbox.ErrInvalidInput,
		},
		{
			name: "missing_branch",
			opts: sandbox.CreateOptions{
				Existing: &sandbox.ExistingVolumeSpec{VolumeID: dataVol.ID, Branch: ""},
			},
			wantErr: sandbox.ErrInvalidInput,
		},
		{
			name: "missing_volume_id",
			opts: sandbox.CreateOptions{
				Existing: &sandbox.ExistingVolumeSpec{VolumeID: "", Branch: "main"},
			},
			wantErr: sandbox.ErrInvalidInput,
		},
		{
			name: "data_volume_kind_mismatch",
			opts: sandbox.CreateOptions{
				Existing: &sandbox.ExistingVolumeSpec{VolumeID: dataVol.ID, Branch: dataVol.DefaultBranch},
			},
			wantErr: sandbox.ErrVolumeKindMismatch,
		},
	}
	for _, tc := range invalidCases {
		t.Run("validation/"+tc.name, func(t *testing.T) {
			if _, err := env.mgr.Create(ctx, tc.opts); !errors.Is(err, tc.wantErr) {
				t.Errorf("Create err = %v, want %v", err, tc.wantErr)
			}
		})
	}

	volsBefore, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}

	env.vmmDriver.failNext.Store(true)
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "alpine:3.20",
			VolumeName: "should-rollback-vmm-fail",
		},
	}); err == nil {
		t.Fatalf("Create(NewVolume) on VMM failure = nil, want error")
	}
	volsAfterVMMFail, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after VMM fail: %v", err)
	}
	if len(volsAfterVMMFail) != len(volsBefore) {
		t.Errorf("volumes count after VMM failure = %d, want %d", len(volsAfterVMMFail), len(volsBefore))
	}

	env.cache.SetFailAll(errors.New("cache disk offline"))
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "alpine:3.20",
			VolumeName: "should-rollback-cache-fail",
		},
	}); err == nil {
		t.Fatalf("Create(NewVolume) on cache failure = nil, want error")
	}
	env.cache.SetFailAll(nil)

	volsAfterCacheFail, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after cache fail: %v", err)
	}
	if len(volsAfterCacheFail) != len(volsBefore) {
		t.Errorf("volumes count after cache failure = %d, want %d", len(volsAfterCacheFail), len(volsBefore))
	}

	existingVol, _, err := env.volumes.CreateVolume(ctx, volume.CreateOptions{
		Name: "preserve-me",
		Kind: volume.KindRootfs,
		Rootfs: &volume.RootfsSource{
			ImageRef:    "alpine:3.20",
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume existing rootfs: %v", err)
	}

	env.vmmDriver.failNext.Store(true)
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: existingVol.ID,
			Branch:   existingVol.DefaultBranch,
		},
	}); err == nil {
		t.Fatalf("Create(Existing) on VMM failure = nil, want error")
	}
	if _, err := env.volumes.GetVolume(ctx, existingVol.ID); err != nil {
		t.Errorf("existing volume deleted on sandbox failure: %v", err)
	}
	mounts, err := env.volumes.ListMounts(ctx, existingVol.ID)
	if err != nil {
		t.Fatalf("ListMounts: %v", err)
	}
	if len(mounts) != 0 {
		t.Errorf("mounts after failed Create(Existing) = %d, want 0", len(mounts))
	}
}

func TestHotCommitConsecutiveAndImmediateMount(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := t.Context()

	sb, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "hot-commit-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create(NewVolume): %v", err)
	}

	execResp, err := env.mgr.Exec(ctx, sb.ID, sandbox.ExecRequest{
		Command: "uname",
		Args:    []string{"-a"},
	})
	if err != nil || execResp.ExitCode != 0 || string(execResp.Stdout) != "uname:-a" {
		t.Fatalf("Exec = (%+v, %v), want exit=0 stdout=%q", execResp, err, "uname:-a")
	}

	dev := env.blockDevice(t, sb.ID)

	payloadDir := t.TempDir()
	f1 := filepath.Join(payloadDir, "step1.txt")
	if err := os.WriteFile(f1, []byte("from-hot-commit-c2\n"), 0o644); err != nil {
		t.Fatalf("WriteFile f1: %v", err)
	}
	mutateSandboxFS(t, dev, []string{
		"mkdir /workspace",
		fmt.Sprintf("write %s /workspace/step1.txt", f1),
	})

	c2, err := env.mgr.Commit(ctx, sb.ID, sandbox.CommitOptions{
		Message: "hot commit C2",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Commit C2: %v", err)
	}

	execResp2, err := env.mgr.Exec(ctx, sb.ID, sandbox.ExecRequest{Command: "echo", Args: []string{"still-alive"}})
	if err != nil || execResp2.ExitCode != 0 {
		t.Errorf("Exec after hot commit = (%+v, %v), want exit=0", execResp2, err)
	}

	f2 := filepath.Join(payloadDir, "step2.txt")
	if err := os.WriteFile(f2, []byte("from-hot-commit-c3\n"), 0o644); err != nil {
		t.Fatalf("WriteFile f2: %v", err)
	}
	mutateSandboxFS(t, dev, []string{
		fmt.Sprintf("write %s /workspace/step2.txt", f2),
	})

	c3, err := env.mgr.Commit(ctx, sb.ID, sandbox.CommitOptions{
		Message: "hot commit C3",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Commit C3: %v", err)
	}
	if len(c3.ParentIDs) != 1 || c3.ParentIDs[0] != c2.ID {
		t.Errorf("C3 ParentIDs = %v, want [%s]", c3.ParentIDs, c2.ID)
	}

	if err := env.mgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy original sandbox: %v", err)
	}

	headCommit, err := env.volumes.ResolveRef(ctx, sb.VolumeID, sb.Branch)
	if err != nil {
		t.Fatalf("ResolveRef after commit: %v", err)
	}
	if headCommit.ID != c3.ID || headCommit.LayerID != c3.LayerID {
		t.Errorf("ResolveRef = (%s, %s), want (%s, %s)", headCommit.ID, headCommit.LayerID, c3.ID, c3.LayerID)
	}

	sb2, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb.VolumeID,
			Branch:   sb.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create(Existing) after commit: %v", err)
	}
	if sb2.BaseCommitID != c3.ID {
		t.Errorf("sb2.BaseCommitID = %s, want %s", sb2.BaseCommitID, c3.ID)
	}

	dev2 := env.blockDevice(t, sb2.ID)
	parsed, err := ext4blk.ReadFS(dev2)
	if err != nil {
		t.Fatalf("ReadFS sb2: %v", err)
	}
	got1, err := parsed.ReadFile(parsed.ByPath["/workspace/step1.txt"])
	if err != nil || string(got1) != "from-hot-commit-c2\n" {
		t.Errorf("/workspace/step1.txt = (%q, %v), want %q", string(got1), err, "from-hot-commit-c2\n")
	}
	got2, err := parsed.ReadFile(parsed.ByPath["/workspace/step2.txt"])
	if err != nil || string(got2) != "from-hot-commit-c3\n" {
		t.Errorf("/workspace/step2.txt = (%q, %v), want %q", string(got2), err, "from-hot-commit-c3\n")
	}

	if err := env.mgr.Destroy(ctx, sb2.ID); err != nil {
		t.Fatalf("Destroy sb2: %v", err)
	}
}

func TestForkDiffMergeAndFailFast(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := t.Context()

	parent, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "fork-merge-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create parent: %v", err)
	}

	parentDev := env.blockDevice(t, parent.ID)
	pFile := filepath.Join(t.TempDir(), "parent.txt")
	if err := os.WriteFile(pFile, []byte("parent-state\n"), 0o644); err != nil {
		t.Fatalf("WriteFile parent: %v", err)
	}
	mutateSandboxFS(t, parentDev, []string{
		fmt.Sprintf("write %s /parent.txt", pFile),
	})

	env.cache.SetFailAll(errors.New("cache boom during fork"))
	if _, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "failed-fork",
		CommitBeforeFork: true,
		CommitOptions:    sandbox.CommitOptions{Message: "commit before failed fork"},
	}); err == nil {
		t.Fatalf("Fork(CommitBeforeFork=true) on cache failure = nil, want error")
	}
	if _, err := env.volumes.GetBranch(ctx, parent.VolumeID, "failed-fork"); !errors.Is(err, volume.ErrNotFound) {
		t.Errorf("GetBranch(failed-fork) = %v, want ErrNotFound", err)
	}
	env.cache.SetFailAll(nil)

	childNoCommit, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "feat-no-commit",
		CommitBeforeFork: false,
	})
	if err != nil {
		t.Fatalf("Fork(CommitBeforeFork=false): %v", err)
	}
	childNoCommitDev := env.blockDevice(t, childNoCommit.ID)
	cFile := filepath.Join(t.TempDir(), "child.txt")
	if err := os.WriteFile(cFile, []byte("child-feature-work\n"), 0o644); err != nil {
		t.Fatalf("WriteFile child: %v", err)
	}
	mutateSandboxFS(t, childNoCommitDev, []string{
		fmt.Sprintf("write %s /child.txt", cFile),
	})
	if _, err := env.mgr.Commit(ctx, childNoCommit.ID, sandbox.CommitOptions{Message: "child feature"}); err != nil {
		t.Fatalf("Commit child: %v", err)
	}

	p2File := filepath.Join(t.TempDir(), "parent2.txt")
	if err := os.WriteFile(p2File, []byte("parent-v2\n"), 0o644); err != nil {
		t.Fatalf("WriteFile parent2: %v", err)
	}
	mutateSandboxFS(t, parentDev, []string{
		fmt.Sprintf("write %s /parent2.txt", p2File),
	})

	childWithCommit, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "feat-with-commit",
		CommitBeforeFork: true,
		CommitOptions:    sandbox.CommitOptions{Message: "commit before fork"},
	})
	if err != nil {
		t.Fatalf("Fork(CommitBeforeFork=true): %v", err)
	}
	gotP2, err := env.volumes.ReadFile(ctx, parent.VolumeID, "feat-with-commit", "/parent2.txt")
	if err != nil || string(gotP2) != "parent-v2\n" {
		t.Errorf("ReadFile(feat-with-commit, /parent2.txt) = (%q, %v), want %q", string(gotP2), err, "parent-v2\n")
	}

	env.vmmDriver.failNext.Store(true)
	if _, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "rollback-branch",
		CommitBeforeFork: false,
	}); err == nil {
		t.Fatalf("Fork on VMM failure = nil, want error")
	}
	if _, err := env.volumes.GetBranch(ctx, parent.VolumeID, "rollback-branch"); !errors.Is(err, volume.ErrNotFound) {
		t.Errorf("GetBranch(rollback-branch) = %v, want ErrNotFound", err)
	}

	diffs, err := env.volumes.Diff(ctx, parent.VolumeID, "main", "feat-no-commit", "/")
	if err != nil {
		t.Fatalf("volume.Diff: %v", err)
	}
	foundChildDiff := false
	for _, d := range diffs {
		if d.Path == "/child.txt" && d.Kind == layer.DiffAdded {
			foundChildDiff = true
		}
	}
	if !foundChildDiff {
		t.Errorf("Diff = %+v, want /child.txt added", diffs)
	}

	if _, err := env.volumes.Merge(ctx, parent.VolumeID, "main", "feat-no-commit", volume.MergeOptions{
		Message: "merge feat-no-commit into main",
	}); err != nil {
		t.Fatalf("volume.Merge: %v", err)
	}
	mergedChild, err := env.volumes.ReadFile(ctx, parent.VolumeID, "main", "/child.txt")
	if err != nil || string(mergedChild) != "child-feature-work\n" {
		t.Errorf("merged /child.txt = (%q, %v), want %q", string(mergedChild), err, "child-feature-work\n")
	}
	mergedParent2, err := env.volumes.ReadFile(ctx, parent.VolumeID, "main", "/parent2.txt")
	if err != nil || string(mergedParent2) != "parent-v2\n" {
		t.Errorf("merged /parent2.txt = (%q, %v), want %q", string(mergedParent2), err, "parent-v2\n")
	}

	if err := env.mgr.Destroy(ctx, childWithCommit.ID); err != nil {
		t.Errorf("Destroy childWithCommit: %v", err)
	}
	if err := env.mgr.Destroy(ctx, childNoCommit.ID); err != nil {
		t.Errorf("Destroy childNoCommit: %v", err)
	}
	if err := env.mgr.Destroy(ctx, parent.ID); err != nil {
		t.Errorf("Destroy parent: %v", err)
	}
}

func TestLeaseExclusivityAndMountProtection(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := t.Context()

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "lease-exclusivity-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sb1: %v", err)
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
		},
	}); !errors.Is(err, volume.ErrMountActive) {
		t.Errorf("Create(concurrent RW) = %v, want ErrMountActive", err)
	}
	if err := env.volumes.DeleteVolume(ctx, sb1.VolumeID); !errors.Is(err, volume.ErrMountActive) {
		t.Errorf("DeleteVolume(mounted) = %v, want ErrMountActive", err)
	}
	if _, err := env.volumes.ResetBranch(ctx, sb1.VolumeID, sb1.Branch, string(sb1.BaseCommitID), volume.ResetBranchOptions{}); !errors.Is(err, volume.ErrMountActive) {
		t.Errorf("ResetBranch(mounted) = %v, want ErrMountActive", err)
	}

	sbRO, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
			ReadOnly: true,
		},
	})
	if err != nil {
		t.Fatalf("Create(RO alongside RW): %v", err)
	}
	if _, err := env.mgr.Commit(ctx, sbRO.ID, sandbox.CommitOptions{Message: "ro commit"}); !errors.Is(err, sandbox.ErrReadOnly) {
		t.Errorf("Commit(RO) = %v, want ErrReadOnly", err)
	}

	list, err := env.mgr.List(ctx, sandbox.ListOptions{})
	if err != nil || len(list) != 2 {
		t.Errorf("List() = (len=%d, %v), want (2, nil)", len(list), err)
	}

	if err := env.mgr.Destroy(ctx, sbRO.ID); err != nil {
		t.Fatalf("Destroy sbRO: %v", err)
	}
	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	if _, err := env.volumes.GetVolume(ctx, sb1.VolumeID); err != nil {
		t.Errorf("GetVolume after Destroy = %v, want nil", err)
	}

	if _, err := env.volumes.CreateBranch(ctx, sb1.VolumeID, "temp-branch", sb1.Branch); err != nil {
		t.Fatalf("CreateBranch temp-branch: %v", err)
	}
	sbBranch, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   "temp-branch",
		},
	})
	if err != nil {
		t.Fatalf("Create sbBranch: %v", err)
	}
	if err := env.volumes.DeleteBranch(ctx, sb1.VolumeID, "temp-branch"); !errors.Is(err, volume.ErrMountActive) {
		t.Errorf("DeleteBranch(mounted) = %v, want ErrMountActive", err)
	}
	if err := env.mgr.Destroy(ctx, sbBranch.ID); err != nil {
		t.Fatalf("Destroy sbBranch: %v", err)
	}
	if err := env.volumes.DeleteBranch(ctx, sb1.VolumeID, "temp-branch"); err != nil {
		t.Errorf("DeleteBranch(after Destroy) = %v, want nil", err)
	}
	if _, err := env.volumes.ResetBranch(ctx, sb1.VolumeID, sb1.Branch, string(sb1.BaseCommitID), volume.ResetBranchOptions{}); err != nil {
		t.Errorf("ResetBranch(after Destroy) = %v, want nil", err)
	}
	if err := env.volumes.DeleteVolume(ctx, sb1.VolumeID); err != nil {
		t.Errorf("DeleteVolume(after Destroy) = %v, want nil", err)
	}
}
