package volume

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

func runMergeStep(t *testing.T, name string, fn func(t *testing.T)) {
	t.Helper()
	if !t.Run(name, fn) {
		t.FailNow()
	}
}

func TestMergeFullScenariosAndConflicts(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	vol, _ := env.createVolume(t, CreateOptions{Name: "merge-full"})

	env.mustWriteFile(t, vol.ID, "main", "/shared.txt", []byte("base"), WritePathOptions{})
	env.mustWriteFile(t, vol.ID, "main", "/keep-del.txt", []byte("old"), WritePathOptions{})
	env.mustWriteFile(t, vol.ID, "main", "/same-edit.txt", []byte("v0"), WritePathOptions{})
	baseHead := env.mustWriteFile(t, vol.ID, "main", "/dir/base.txt", []byte("b"), WritePathOptions{})

	var ffCommit Commit

	runMergeStep(t, "invalid_strategy_and_self_merge", func(t *testing.T) {
		if _, err := env.store.Merge(ctx, vol.ID, "main", "main", MergeOptions{Strategy: "bogus"}); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("Merge(bogus strategy) error = %v, want ErrInvalidInput", err)
		}
		res, err := env.store.Merge(ctx, vol.ID, "main", "main", MergeOptions{})
		if err != nil {
			t.Fatalf("Merge(main, main) error = %v", err)
		}
		if !res.AlreadyUpToDate || res.Commit.ID != baseHead.ID {
			t.Errorf("Merge(main, main) = %+v, want AlreadyUpToDate at %s", res, baseHead.ID)
		}
	})

	runMergeStep(t, "fast_forward", func(t *testing.T) {
		if _, err := env.store.CreateBranch(ctx, vol.ID, "ff-branch", "main"); err != nil {
			t.Fatalf("CreateBranch(ff-branch) error = %v", err)
		}
		ffCommit = env.mustWriteFile(t, vol.ID, "ff-branch", "/ff.txt", []byte("fast"), WritePathOptions{})
		res, err := env.store.Merge(ctx, vol.ID, "main", "ff-branch", MergeOptions{})
		if err != nil {
			t.Fatalf("Merge(FF) error = %v", err)
		}
		if !res.FastForward || res.AlreadyUpToDate || res.Commit.ID != ffCommit.ID {
			t.Errorf("Merge(FF) = %+v, want FastForward to %s", res, ffCommit.ID)
		}
	})

	runMergeStep(t, "no_fast_forward_and_already_merged", func(t *testing.T) {
		if _, err := env.store.CreateBranch(ctx, vol.ID, "noff-branch", "main"); err != nil {
			t.Fatalf("CreateBranch(noff-branch) error = %v", err)
		}
		noffTip := env.mustWriteFile(t, vol.ID, "noff-branch", "/noff.txt", []byte("noff"), WritePathOptions{})
		res, err := env.store.Merge(ctx, vol.ID, "main", "noff-branch", MergeOptions{NoFastForward: true, Message: "no-ff"})
		if err != nil {
			t.Fatalf("Merge(NoFastForward) error = %v", err)
		}
		if res.FastForward || res.AlreadyUpToDate {
			t.Errorf("Merge(NoFastForward) flags = (ff=%v, upToDate=%v), want (false, false)", res.FastForward, res.AlreadyUpToDate)
		}
		if !slices.Equal(res.Commit.ParentIDs, []CommitID{ffCommit.ID, noffTip.ID}) || res.Commit.MergedSubpath != "" {
			t.Errorf("NoFastForward commit = (parents=%v, subpath=%q), want ([%s %s], \"\")", res.Commit.ParentIDs, res.Commit.MergedSubpath, ffCommit.ID, noffTip.ID)
		}
		env.assertFileContent(t, vol.ID, "main", "/noff.txt", "noff")

		again, err := env.store.Merge(ctx, vol.ID, "main", "noff-branch", MergeOptions{})
		if err != nil {
			t.Fatalf("Merge(already merged ancestor) error = %v", err)
		}
		if !again.AlreadyUpToDate {
			t.Errorf("Merge(already merged ancestor).AlreadyUpToDate = false, want true")
		}
	})

	runMergeStep(t, "clean_three_way_merge", func(t *testing.T) {
		if _, err := env.store.CreateBranch(ctx, vol.ID, "clean-feat", "main"); err != nil {
			t.Fatalf("CreateBranch(clean-feat) error = %v", err)
		}
		env.mustWriteFile(t, vol.ID, "main", "/ours.txt", []byte("ours-only"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "main", "/same-edit.txt", []byte("v1"), WritePathOptions{})
		env.mustDeletePath(t, vol.ID, "main", "/ff.txt")

		featVol, featHead, err := env.store.loadBranchHeadExpecting(ctx, vol.ID, "clean-feat", "")
		if err != nil {
			t.Fatalf("loadBranchHeadExpecting(clean-feat) error = %v", err)
		}
		uFeat := env.openTempUpper(t, featVol, featHead)
		sameAttr, err := uFeat.lookup(ctx, fstree.RootIno, "same-edit.txt")
		if err != nil {
			t.Fatalf("lookup(same-edit.txt) error = %v", err)
		}
		if _, err := uFeat.writeFile(ctx, sameAttr.Ino, bytes.NewReader([]byte("v1"))); err != nil {
			t.Fatalf("writeFile(/same-edit.txt) error = %v", err)
		}
		if err := uFeat.Unlink(ctx, fstree.RootIno, "ff.txt"); err != nil {
			t.Fatalf("Unlink(ff.txt) error = %v", err)
		}
		if err := uFeat.Unlink(ctx, fstree.RootIno, "keep-del.txt"); err != nil {
			t.Fatalf("Unlink(keep-del.txt) error = %v", err)
		}
		thDir, err := uFeat.Mkdir(ctx, fstree.RootIno, "theirs", fstree.CreateMeta{Mode: 0o750})
		if err != nil {
			t.Fatalf("Mkdir(theirs) error = %v", err)
		}
		if err := uFeat.SetXattr(ctx, thDir.Ino, "user.dir", []byte("yes")); err != nil {
			t.Fatalf("SetXattr(theirs) error = %v", err)
		}
		sc, err := uFeat.CreateFile(ctx, thDir.Ino, "script.sh", fstree.CreateMeta{Mode: 0o755})
		if err != nil {
			t.Fatalf("CreateFile(script.sh) error = %v", err)
		}
		if _, err := uFeat.writeFile(ctx, sc.Ino, bytes.NewReader([]byte("#!/bin/sh\n"))); err != nil {
			t.Fatalf("writeFile(script.sh) error = %v", err)
		}
		if err := uFeat.SetXattr(ctx, sc.Ino, "user.exec", []byte("1")); err != nil {
			t.Fatalf("SetXattr(script.sh) error = %v", err)
		}
		if _, err := uFeat.Symlink(ctx, thDir.Ino, "link", "/ours.txt", fstree.CreateMeta{Mode: 0o777}); err != nil {
			t.Fatalf("Symlink(link) error = %v", err)
		}
		if _, err := env.store.commitTempLayer(ctx, commitTreeParams{
			volumeID:       vol.ID,
			branch:         "clean-feat",
			upper:          uFeat,
			expectedParent: featHead.ID,
			message:        "clean feat",
		}); err != nil {
			t.Fatalf("commitTempLayer(clean-feat) error = %v", err)
		}

		cleanRes, err := env.store.Merge(ctx, vol.ID, "main", "clean-feat", MergeOptions{Message: "clean 3-way"})
		if err != nil {
			t.Fatalf("Merge(clean-feat) error = %v", err)
		}
		if len(cleanRes.Commit.ParentIDs) != 2 || cleanRes.Commit.MergedSubpath != "" {
			t.Errorf("clean merge commit = (parents=%v, subpath=%q), want 2 parents and empty subpath", cleanRes.Commit.ParentIDs, cleanRes.Commit.MergedSubpath)
		}
		env.assertFileContent(t, vol.ID, "main", "/ours.txt", "ours-only")
		env.assertFileContent(t, vol.ID, "main", "/same-edit.txt", "v1")
		env.assertFileContent(t, vol.ID, "main", "/theirs/script.sh", "#!/bin/sh\n")
		env.assertNotExist(t, vol.ID, "main", "/ff.txt")
		env.assertNotExist(t, vol.ID, "main", "/keep-del.txt")

		scAttr, err := env.store.StatPath(ctx, vol.ID, "main", "/theirs/script.sh")
		if err != nil {
			t.Fatalf("StatPath(/theirs/script.sh) error = %v", err)
		}
		if scAttr.Mode != 0o755 {
			t.Errorf("StatPath(/theirs/script.sh).Mode = %o, want 755", scAttr.Mode)
		}
		if xv, err := env.trees.GetXattr(ctx, cleanRes.Commit.TreeID, scAttr.Ino, "user.exec"); err != nil || string(xv) != "1" {
			t.Errorf("GetXattr(script.sh, user.exec) = (%q, %v), want (\"1\", nil)", string(xv), err)
		}
		thDirAttr, err := env.store.StatPath(ctx, vol.ID, "main", "/theirs")
		if err != nil {
			t.Fatalf("StatPath(/theirs) error = %v", err)
		}
		if thDirAttr.Mode != 0o750 {
			t.Errorf("StatPath(/theirs).Mode = %o, want 750", thDirAttr.Mode)
		}
		if xv, err := env.trees.GetXattr(ctx, cleanRes.Commit.TreeID, thDirAttr.Ino, "user.dir"); err != nil || string(xv) != "yes" {
			t.Errorf("GetXattr(/theirs, user.dir) = (%q, %v), want (\"yes\", nil)", string(xv), err)
		}
		linkAttr, err := env.store.StatPath(ctx, vol.ID, "main", "/theirs/link")
		if err != nil {
			t.Fatalf("StatPath(/theirs/link) error = %v", err)
		}
		if linkAttr.Kind != fstree.KindSymlink {
			t.Errorf("StatPath(/theirs/link).Kind = %v, want symlink", linkAttr.Kind)
		}
		if target, err := env.trees.ReadLink(ctx, cleanRes.Commit.TreeID, linkAttr.Ino); err != nil || target != "/ours.txt" {
			t.Errorf("ReadLink(/theirs/link) = (%q, %v), want (\"/ours.txt\", nil)", target, err)
		}
	})

	runMergeStep(t, "conflicts_fail_ours_theirs", func(t *testing.T) {
		for _, branch := range []string{"conflict-ours", "conflict-theirs"} {
			if _, err := env.store.CreateBranch(ctx, vol.ID, branch, "main"); err != nil {
				t.Fatalf("CreateBranch(%s) error = %v", branch, err)
			}
		}

		env.mustWriteFile(t, vol.ID, "conflict-ours", "/shared.txt", []byte("ours-mod"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "conflict-ours", "/both-added.txt", []byte("ours-add"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "conflict-ours", "/dir/base.txt", []byte("ours-keep"), WritePathOptions{})
		env.mustDeletePath(t, vol.ID, "conflict-ours", "/ours.txt")
		env.mustWriteFile(t, vol.ID, "conflict-ours", "/type-node", []byte("ours-file"), WritePathOptions{})

		env.mustWriteFile(t, vol.ID, "conflict-theirs", "/shared.txt", []byte("theirs-mod"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "conflict-theirs", "/both-added.txt", []byte("theirs-add"), WritePathOptions{})
		env.mustDeletePath(t, vol.ID, "conflict-theirs", "/dir/base.txt")
		env.mustWriteFile(t, vol.ID, "conflict-theirs", "/ours.txt", []byte("theirs-mod"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "conflict-theirs", "/type-node/child.txt", []byte("theirs-child"), WritePathOptions{})

		layersBefore := env.countLayers(t)
		_, err := env.store.Merge(ctx, vol.ID, "conflict-ours", "conflict-theirs", MergeOptions{Strategy: ConflictFail})
		if !errors.Is(err, ErrConflict) {
			t.Fatalf("Merge(ConflictFail) error = %v, want ErrConflict", err)
		}
		var ce *ConflictError
		if !errors.As(err, &ce) {
			t.Fatalf("Merge(ConflictFail) error type = %T, want *ConflictError", err)
		}
		wantConflicts := []Conflict{
			{Path: "/both-added.txt", Reason: ConflictBothAdded},
			{Path: "/dir/base.txt", Reason: ConflictModifyDelete},
			{Path: "/ours.txt", Reason: ConflictModifyDelete},
			{Path: "/shared.txt", Reason: ConflictBothModified},
			{Path: "/type-node", Reason: ConflictTypeMismatch},
		}
		if !slices.Equal(ce.Conflicts, wantConflicts) {
			t.Errorf("ConflictError.Conflicts = %+v, want %+v", ce.Conflicts, wantConflicts)
		}
		if got := env.countLayers(t); got != layersBefore {
			t.Errorf("countLayers() after ConflictFail = %d, want %d", got, layersBefore)
		}

		if _, err := env.store.CreateBranch(ctx, vol.ID, "try-ours", "conflict-ours"); err != nil {
			t.Fatalf("CreateBranch(try-ours) error = %v", err)
		}
		if _, err := env.store.Merge(ctx, vol.ID, "try-ours", "conflict-theirs", MergeOptions{Strategy: ConflictOurs}); err != nil {
			t.Fatalf("Merge(ConflictOurs) error = %v", err)
		}
		env.assertFileContent(t, vol.ID, "try-ours", "/shared.txt", "ours-mod")
		env.assertFileContent(t, vol.ID, "try-ours", "/both-added.txt", "ours-add")
		env.assertFileContent(t, vol.ID, "try-ours", "/dir/base.txt", "ours-keep")
		env.assertNotExist(t, vol.ID, "try-ours", "/ours.txt")
		env.assertFileContent(t, vol.ID, "try-ours", "/type-node", "ours-file")

		if _, err := env.store.CreateBranch(ctx, vol.ID, "try-theirs", "conflict-ours"); err != nil {
			t.Fatalf("CreateBranch(try-theirs) error = %v", err)
		}
		if _, err := env.store.Merge(ctx, vol.ID, "try-theirs", "conflict-theirs", MergeOptions{Strategy: ConflictTheirs}); err != nil {
			t.Fatalf("Merge(ConflictTheirs) error = %v", err)
		}
		env.assertFileContent(t, vol.ID, "try-theirs", "/shared.txt", "theirs-mod")
		env.assertFileContent(t, vol.ID, "try-theirs", "/both-added.txt", "theirs-add")
		env.assertNotExist(t, vol.ID, "try-theirs", "/dir/base.txt")
		env.assertFileContent(t, vol.ID, "try-theirs", "/ours.txt", "theirs-mod")
		env.assertFileContent(t, vol.ID, "try-theirs", "/type-node/child.txt", "theirs-child")
	})

	runMergeStep(t, "reverse_ancestor_type_mismatch", func(t *testing.T) {
		if _, err := env.store.CreateBranch(ctx, vol.ID, "anc-base", "main"); err != nil {
			t.Fatalf("CreateBranch(anc-base) error = %v", err)
		}
		env.mustWriteFile(t, vol.ID, "anc-base", "/anc/init.txt", []byte("i"), WritePathOptions{})
		for _, branch := range []string{"anc-ours", "anc-theirs"} {
			if _, err := env.store.CreateBranch(ctx, vol.ID, branch, "anc-base"); err != nil {
				t.Fatalf("CreateBranch(%s) error = %v", branch, err)
			}
		}
		env.mustWriteFile(t, vol.ID, "anc-ours", "/anc/new.txt", []byte("n"), WritePathOptions{})
		env.mustDeletePath(t, vol.ID, "anc-theirs", "/anc")
		env.mustWriteFile(t, vol.ID, "anc-theirs", "/anc", []byte("file-now"), WritePathOptions{})

		_, err := env.store.Merge(ctx, vol.ID, "anc-ours", "anc-theirs", MergeOptions{Strategy: ConflictFail})
		var ancCE *ConflictError
		if !errors.As(err, &ancCE) {
			t.Fatalf("Merge(reverse ancestor, ConflictFail) error = %v, want *ConflictError", err)
		}
		want := []Conflict{{Path: "/anc", Reason: ConflictTypeMismatch}}
		if !slices.Equal(ancCE.Conflicts, want) {
			t.Errorf("reverse ancestor conflicts = %+v, want %+v", ancCE.Conflicts, want)
		}
		if _, err := env.store.Merge(ctx, vol.ID, "anc-ours", "anc-theirs", MergeOptions{Strategy: ConflictTheirs}); err != nil {
			t.Fatalf("Merge(reverse ancestor, ConflictTheirs) error = %v", err)
		}
		env.assertFileContent(t, vol.ID, "anc-ours", "/anc", "file-now")
	})
}

func TestMergeSubpathAndPathAwareLCA(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	t.Run("plan_exact_subpath_then_full_merge", func(t *testing.T) {
		vol, c0 := env.createVolume(t, CreateOptions{Name: "subpath-plan"})

		for _, bad := range []string{"", "/", "///", "."} {
			if _, err := env.store.MergeSubpath(ctx, vol.ID, "main", "main", bad, MergeOptions{}); !errors.Is(err, ErrInvalidInput) {
				t.Errorf("MergeSubpath(%q) error = %v, want ErrInvalidInput", bad, err)
			}
		}

		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature) error = %v", err)
		}
		env.mustWriteFile(t, vol.ID, "feature", "/sub/a.txt", []byte("v1"), WritePathOptions{})
		f1 := env.mustWriteFile(t, vol.ID, "feature", "/other/b.txt", []byte("hello"), WritePathOptions{})

		m1Res, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{Message: "merge /sub"})
		if err != nil {
			t.Fatalf("MergeSubpath(/sub) error = %v", err)
		}
		m1 := m1Res.Commit
		if m1Res.AlreadyUpToDate || m1Res.FastForward {
			t.Errorf("MergeSubpath(/sub) flags = (upToDate=%v, ff=%v), want (false, false)", m1Res.AlreadyUpToDate, m1Res.FastForward)
		}
		if !slices.Equal(m1.ParentIDs, []CommitID{c0.ID, f1.ID}) {
			t.Errorf("M1.ParentIDs = %v, want [%s %s]", m1.ParentIDs, c0.ID, f1.ID)
		}
		if m1.MergedSubpath != "/sub" {
			t.Errorf("M1.MergedSubpath = %q, want \"/sub\"", m1.MergedSubpath)
		}
		env.assertFileContent(t, vol.ID, "main", "/sub/a.txt", "v1")
		env.assertNotExist(t, vol.ID, "main", "/other/b.txt")

		again, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{})
		if err != nil {
			t.Fatalf("repeat MergeSubpath(/sub) error = %v", err)
		}
		if !again.AlreadyUpToDate || again.Commit.ID != m1.ID {
			t.Errorf("repeat MergeSubpath(/sub) = %+v, want AlreadyUpToDate at %s", again, m1.ID)
		}

		f2 := env.mustWriteFile(t, vol.ID, "feature", "/sub/a.txt", []byte("v2"), WritePathOptions{})

		m2Res, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{Message: "full merge"})
		if err != nil {
			t.Fatalf("Merge(main, feature) error = %v", err)
		}
		m2 := m2Res.Commit
		if m2Res.AlreadyUpToDate || m2Res.FastForward {
			t.Errorf("Merge(main, feature) flags = (upToDate=%v, ff=%v), want (false, false)", m2Res.AlreadyUpToDate, m2Res.FastForward)
		}
		if !slices.Equal(m2.ParentIDs, []CommitID{m1.ID, f2.ID}) {
			t.Errorf("M2.ParentIDs = %v, want [%s %s]", m2.ParentIDs, m1.ID, f2.ID)
		}
		if m2.MergedSubpath != "" {
			t.Errorf("M2.MergedSubpath = %q, want \"\"", m2.MergedSubpath)
		}
		env.assertFileContent(t, vol.ID, "main", "/sub/a.txt", "v2")
		env.assertFileContent(t, vol.ID, "main", "/other/b.txt", "hello")
	})

	t.Run("deletion_after_subpath_merge", func(t *testing.T) {
		vol, _ := env.createVolume(t, CreateOptions{Name: "subpath-del"})
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature) error = %v", err)
		}
		env.mustWriteFile(t, vol.ID, "feature", "/sub/x.txt", []byte("temp"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "feature", "/other/keep.txt", []byte("ok"), WritePathOptions{})
		if _, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{}); err != nil {
			t.Fatalf("MergeSubpath(/sub) error = %v", err)
		}
		env.assertFileContent(t, vol.ID, "main", "/sub/x.txt", "temp")

		env.mustDeletePath(t, vol.ID, "feature", "/sub/x.txt")
		if _, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{}); err != nil {
			t.Fatalf("Merge(main, feature) after subpath delete error = %v", err)
		}
		env.assertNotExist(t, vol.ID, "main", "/sub/x.txt")
		env.assertFileContent(t, vol.ID, "main", "/other/keep.txt", "ok")
	})

	t.Run("sequential_subpath_merges", func(t *testing.T) {
		vol, _ := env.createVolume(t, CreateOptions{Name: "subpath-seq"})
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature) error = %v", err)
		}
		env.mustWriteFile(t, vol.ID, "feature", "/sub/a.txt", []byte("a1"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "feature", "/other/b.txt", []byte("b1"), WritePathOptions{})

		m1, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{})
		if err != nil {
			t.Fatalf("MergeSubpath(/sub) error = %v", err)
		}
		if m1.Commit.MergedSubpath != "/sub" {
			t.Errorf("MergeSubpath(/sub).Commit.MergedSubpath = %q, want \"/sub\"", m1.Commit.MergedSubpath)
		}
		env.assertFileContent(t, vol.ID, "main", "/sub/a.txt", "a1")
		env.assertNotExist(t, vol.ID, "main", "/other/b.txt")

		m2, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/other", MergeOptions{})
		if err != nil {
			t.Fatalf("MergeSubpath(/other) error = %v", err)
		}
		if m2.Commit.MergedSubpath != "/other" {
			t.Errorf("MergeSubpath(/other).Commit.MergedSubpath = %q, want \"/other\"", m2.Commit.MergedSubpath)
		}
		env.assertFileContent(t, vol.ID, "main", "/sub/a.txt", "a1")
		env.assertFileContent(t, vol.ID, "main", "/other/b.txt", "b1")

		env.mustWriteFile(t, vol.ID, "feature", "/sub/a.txt", []byte("a2"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "feature", "/other/b.txt", []byte("b2"), WritePathOptions{})
		if _, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{}); err != nil {
			t.Fatalf("Merge(main, feature) after sequential MergeSubpath error = %v", err)
		}
		env.assertFileContent(t, vol.ID, "main", "/sub/a.txt", "a2")
		env.assertFileContent(t, vol.ID, "main", "/other/b.txt", "b2")
	})

	t.Run("out_of_scope_nondir_in_theirs", func(t *testing.T) {
		vol, _ := env.createVolume(t, CreateOptions{Name: "subpath-oos"})
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature) error = %v", err)
		}
		env.mustWriteFile(t, vol.ID, "main", "/a/b/c.txt", []byte("ours"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "feature", "/a", []byte("theirs-file"), WritePathOptions{})

		res, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/a/b", MergeOptions{Strategy: ConflictFail})
		if err != nil {
			t.Fatalf("MergeSubpath(/a/b, ConflictFail) error = %v, want AlreadyUpToDate", err)
		}
		if !res.AlreadyUpToDate {
			t.Errorf("MergeSubpath(/a/b).AlreadyUpToDate = false, want true")
		}
		env.assertFileContent(t, vol.ID, "main", "/a/b/c.txt", "ours")
	})

	t.Run("subpath_conflict_ours_records_merge", func(t *testing.T) {
		vol, _ := env.createVolume(t, CreateOptions{Name: "subpath-ours"})
		env.mustWriteFile(t, vol.ID, "main", "/sub/a.txt", []byte("base"), WritePathOptions{})
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature) error = %v", err)
		}
		env.mustWriteFile(t, vol.ID, "main", "/sub/a.txt", []byte("ours"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "feature", "/sub/a.txt", []byte("theirs"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "feature", "/other/b.txt", []byte("other"), WritePathOptions{})

		m1Res, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{Strategy: ConflictOurs})
		if err != nil {
			t.Fatalf("MergeSubpath(/sub, ConflictOurs) error = %v", err)
		}
		if m1Res.AlreadyUpToDate || len(m1Res.Commit.ParentIDs) != 2 || m1Res.Commit.MergedSubpath != "/sub" {
			t.Errorf("MergeSubpath(/sub, ConflictOurs) = %+v, want 2-parent commit with MergedSubpath=/sub", m1Res)
		}
		env.assertFileContent(t, vol.ID, "main", "/sub/a.txt", "ours")

		if _, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{Strategy: ConflictFail}); err != nil {
			t.Fatalf("Merge(main, feature) after ConflictOurs subpath merge error = %v", err)
		}
		env.assertFileContent(t, vol.ID, "main", "/sub/a.txt", "ours")
		env.assertFileContent(t, vol.ID, "main", "/other/b.txt", "other")
	})
}

func TestMergeFastForwardCAS(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	vol, c0 := env.createVolume(t, CreateOptions{Name: "merge-ff-cas"})
	c1 := env.mustWriteFile(t, vol.ID, "main", "/a.txt", []byte("a"), WritePathOptions{})

	if _, err := env.store.CreateBranch(ctx, vol.ID, "ff-target", string(c0.ID)); err != nil {
		t.Fatalf("CreateBranch(ff-target) error = %v", err)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "ff-src", string(c1.ID)); err != nil {
		t.Fatalf("CreateBranch(ff-src) error = %v", err)
	}
	env.mustWriteFile(t, vol.ID, "ff-src", "/other.txt", []byte("x"), WritePathOptions{})

	lockTx, err := env.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin(lockTx) error = %v", err)
	}
	t.Cleanup(func() { _ = lockTx.Rollback(context.Background()) })
	if _, err := lockTx.Exec(ctx, `SELECT id FROM volume.volumes WHERE id = $1 FOR UPDATE`, string(vol.ID)); err != nil {
		t.Fatalf("lock volume FOR UPDATE error = %v", err)
	}

	mergeErrCh := make(chan error, 1)
	go func() {
		_, err := env.store.Merge(ctx, vol.ID, "ff-target", "ff-src", MergeOptions{})
		mergeErrCh <- err
	}()

	waitForLockWaiter(t, env.pool)
	if _, err := lockTx.Exec(ctx, `UPDATE volume.branches SET commit_id = $1 WHERE volume_id = $2 AND name = 'ff-target'`, string(c1.ID), string(vol.ID)); err != nil {
		t.Fatalf("move ff-target under lock error = %v", err)
	}
	if err := lockTx.Commit(ctx); err != nil {
		t.Fatalf("Commit(lockTx) error = %v", err)
	}
	if err := <-mergeErrCh; !errors.Is(err, ErrConflict) {
		t.Errorf("Merge(ff-target, ff-src) under concurrent head move error = %v, want ErrConflict", err)
	}
	br, err := env.store.GetBranch(ctx, vol.ID, "ff-target")
	if err != nil {
		t.Fatalf("GetBranch(ff-target) error = %v", err)
	}
	if br.CommitID != c1.ID {
		t.Errorf("GetBranch(ff-target).CommitID = %s, want %s", br.CommitID, c1.ID)
	}
}

type failingAncestorResolveTreeStore struct {
	*fstree.Store
	targetLayer fstree.TreeID
	targetPath  string
	err         error
	calls       atomic.Int32
}

func (f *failingAncestorResolveTreeStore) ResolvePath(ctx context.Context, id fstree.TreeID, path string, followLastSymlink bool) (fstree.Attr, error) {
	if id == f.targetLayer && path == f.targetPath {
		f.calls.Add(1)
		return fstree.Attr{}, f.err
	}
	return f.Store.ResolvePath(ctx, id, path, followLastSymlink)
}

func TestMergeTheirsPropagatesAncestorResolveErrors(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	vol, _ := env.createVolume(t, CreateOptions{Name: "merge-theirs-anc-err"})

	for _, branch := range []string{"ours", "theirs"} {
		if _, err := env.store.CreateBranch(ctx, vol.ID, branch, "main"); err != nil {
			t.Fatalf("CreateBranch(%s) error = %v", branch, err)
		}
	}
	env.mustWriteFile(t, vol.ID, "ours", "/type-node", []byte("ours-file"), WritePathOptions{})
	theirsHead := env.mustWriteFile(t, vol.ID, "theirs", "/type-node/child.txt", []byte("theirs-child"), WritePathOptions{})

	injectedErr := errors.New("injected ancestor resolve failure")
	wrapped := &failingAncestorResolveTreeStore{
		Store:       env.trees,
		targetLayer: theirsHead.TreeID,
		targetPath:  "/type-node",
		err:         injectedErr,
	}
	env.store.trees = wrapped
	t.Cleanup(func() { env.store.trees = env.trees })

	layersBefore := env.countLayers(t)
	_, err := env.store.Merge(ctx, vol.ID, "ours", "theirs", MergeOptions{Strategy: ConflictTheirs})
	if !errors.Is(err, injectedErr) {
		t.Errorf("Merge(ConflictTheirs) with ancestor ResolvePath error = %v, want %v", err, injectedErr)
	}
	if got := wrapped.calls.Load(); got != 1 {
		t.Errorf("injected ResolvePath call count = %d, want 1", got)
	}
	if got := env.countLayers(t); got != layersBefore {
		t.Errorf("countLayers() after failed Merge = %d, want %d", got, layersBefore)
	}
}

type stubReadAtLayerStore struct {
	*fstree.Store
	data  []byte
	calls int
}

func (s *stubReadAtLayerStore) ReadAt(_ context.Context, _ fstree.TreeID, _ fstree.Ino, dst []byte, off int64) (int, error) {
	s.calls++
	if off >= int64(len(s.data)) {
		return 0, io.EOF
	}
	n := copy(dst, s.data[off:])
	return n, nil
}

func TestLayerFileReaderZeroLengthBuffer(t *testing.T) {
	stub := &stubReadAtLayerStore{data: []byte("hello")}
	r := &treeFileReader{
		ctx:   t.Context(),
		trees: stub,
		size:  int64(len(stub.data)),
	}

	for _, tt := range []struct {
		name string
		buf  []byte
	}{
		{name: "nil buffer", buf: nil},
		{name: "empty slice", buf: []byte{}},
	} {
		n, err := r.Read(tt.buf)
		if n != 0 || err != nil {
			t.Errorf("Read(%s) before EOF = (%d, %v), want (0, nil)", tt.name, n, err)
		}
	}
	if stub.calls != 0 {
		t.Errorf("ReadAt call count after zero-len reads = %d, want 0", stub.calls)
	}

	got := make([]byte, len(stub.data))
	n, err := r.Read(got)
	if n != len(stub.data) || err != nil {
		t.Fatalf("Read(full) = (%d, %v), want (%d, nil)", n, err, len(stub.data))
	}
	if string(got) != "hello" {
		t.Errorf("Read(full) data = %q, want \"hello\"", got)
	}
	if stub.calls != 1 {
		t.Errorf("ReadAt call count after full read = %d, want 1", stub.calls)
	}

	for _, tt := range []struct {
		name string
		buf  []byte
	}{
		{name: "nil buffer at EOF", buf: nil},
		{name: "empty slice at EOF", buf: []byte{}},
	} {
		n, err := r.Read(tt.buf)
		if n != 0 || !errors.Is(err, io.EOF) {
			t.Errorf("Read(%s) = (%d, %v), want (0, io.EOF)", tt.name, n, err)
		}
	}
	if stub.calls != 1 {
		t.Errorf("ReadAt call count after EOF reads = %d, want 1", stub.calls)
	}
}

type batchCountingTreeStore struct {
	*fstree.Store
	treeBatchCalls atomic.Int32
	fileBatchCalls atomic.Int32
}

func (b *batchCountingTreeStore) ApplyTreeOpsBatch(ctx context.Context, id fstree.TreeID, ops []fstree.TreeOp, opts fstree.TreeBatchOptions) (fstree.TreeBatchResult, error) {
	b.treeBatchCalls.Add(1)
	return b.Store.ApplyTreeOpsBatch(ctx, id, ops, opts)
}

func (b *batchCountingTreeStore) WriteFilesBatch(ctx context.Context, id fstree.TreeID, writes []fstree.FileDataWrite) error {
	b.fileBatchCalls.Add(1)
	return b.Store.WriteFilesBatch(ctx, id, writes)
}

func TestMergeUsesBatchedFstreeWrites(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, _ := env.createVolume(t, CreateOptions{Name: "merge-batch"})
	env.mustWriteFile(t, vol.ID, "main", "/keep.txt", []byte("keep"), WritePathOptions{})
	env.mustWriteFile(t, vol.ID, "main", "/drop/a.txt", []byte("a"), WritePathOptions{})
	env.mustWriteFile(t, vol.ID, "main", "/drop/b.txt", []byte("b"), WritePathOptions{})

	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat) error = %v", err)
	}
	env.mustWriteFile(t, vol.ID, "main", "/main-only.txt", []byte("m"), WritePathOptions{})

	env.mustDeletePath(t, vol.ID, "feat", "/drop/a.txt")
	env.mustDeletePath(t, vol.ID, "feat", "/drop/b.txt")
	env.mustDeletePath(t, vol.ID, "feat", "/drop")
	for _, p := range []string{
		"/pkg/a/f1.txt",
		"/pkg/a/f2.txt",
		"/pkg/b/f3.txt",
		"/pkg/b/f4.txt",
		"/pkg/empty.txt",
	} {
		data := []byte("content:" + p)
		if p == "/pkg/empty.txt" {
			data = nil
		}
		if _, err := env.store.WriteFile(ctx, vol.ID, "feat", p, data, WritePathOptions{}); err != nil {
			t.Fatalf("WriteFile(%s) error = %v", p, err)
		}
	}
	if _, err := env.store.CommitBranch(ctx, vol.ID, "feat", CommitOptions{Message: "feat bulk"}); err != nil {
		t.Fatalf("CommitBranch(feat) error = %v", err)
	}

	counter := &batchCountingTreeStore{Store: env.trees}
	env.store.trees = counter
	t.Cleanup(func() { env.store.trees = env.trees })

	if _, err := env.store.Merge(ctx, vol.ID, "main", "feat", MergeOptions{Message: "batched merge"}); err != nil {
		t.Fatalf("Merge() error = %v", err)
	}

	if got := counter.fileBatchCalls.Load(); got != 1 {
		t.Errorf("WriteFilesBatch calls during Merge = %d, want 1", got)
	}
	if got := counter.treeBatchCalls.Load(); got == 0 || got > 6 {
		t.Errorf("ApplyTreeOpsBatch calls during Merge = %d, want between 1 and 6", got)
	}

	env.assertNotExist(t, vol.ID, "main", "/drop")
	env.assertFileContent(t, vol.ID, "main", "/main-only.txt", "m")
	env.assertFileContent(t, vol.ID, "main", "/pkg/a/f1.txt", "content:/pkg/a/f1.txt")
	env.assertFileContent(t, vol.ID, "main", "/pkg/a/f2.txt", "content:/pkg/a/f2.txt")
	env.assertFileContent(t, vol.ID, "main", "/pkg/b/f3.txt", "content:/pkg/b/f3.txt")
	env.assertFileContent(t, vol.ID, "main", "/pkg/b/f4.txt", "content:/pkg/b/f4.txt")
	env.assertFileContent(t, vol.ID, "main", "/pkg/empty.txt", "")
}

func TestMergeHardlinkedRegularFiles(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, baseCommit := env.createVolume(t, CreateOptions{Name: "merge-hardlink"})

	upper := env.openTempUpper(t, vol, baseCommit)
	aAttr, err := upper.CreateFile(ctx, fstree.RootIno, "a.txt", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(a.txt) error = %v", err)
	}
	if _, err := upper.writeFile(ctx, aAttr.Ino, bytes.NewReader([]byte("base-content"))); err != nil {
		t.Fatalf("writeFile(a.txt) error = %v", err)
	}
	if _, err := upper.Link(ctx, fstree.RootIno, "b.txt", aAttr.Ino); err != nil {
		t.Fatalf("Link(b.txt) error = %v", err)
	}
	if _, err := upper.Link(ctx, fstree.RootIno, "c.txt", aAttr.Ino); err != nil {
		t.Fatalf("Link(c.txt) error = %v", err)
	}
	if _, err := env.store.commitTempLayer(ctx, commitTreeParams{
		volumeID:       vol.ID,
		branch:         "main",
		upper:          upper,
		expectedParent: baseCommit.ID,
		message:        "hardlinked base",
	}); err != nil {
		t.Fatalf("commitTempLayer(main) error = %v", err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat) error = %v", err)
	}
	env.mustWriteFile(t, vol.ID, "main", "/main-note.txt", []byte("keep"), WritePathOptions{})

	featVol, featHead, err := env.store.loadBranchHeadExpecting(ctx, vol.ID, "feat", "")
	if err != nil {
		t.Fatalf("loadBranchHeadExpecting(feat) error = %v", err)
	}
	featUpper := env.openTempUpper(t, featVol, featHead)
	for name, body := range map[string]string{
		"a.txt": "new-a",
		"b.txt": "new-b",
	} {
		if err := featUpper.Unlink(ctx, fstree.RootIno, name); err != nil {
			t.Fatalf("Unlink(%s) error = %v", name, err)
		}
		fAttr, err := featUpper.CreateFile(ctx, fstree.RootIno, name, fstree.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(%s) error = %v", name, err)
		}
		if _, err := featUpper.writeFile(ctx, fAttr.Ino, bytes.NewReader([]byte(body))); err != nil {
			t.Fatalf("writeFile(%s) error = %v", name, err)
		}
	}
	if _, err := env.store.commitTempLayer(ctx, commitTreeParams{
		volumeID:       vol.ID,
		branch:         "feat",
		upper:          featUpper,
		expectedParent: featHead.ID,
		message:        "replace a and b",
	}); err != nil {
		t.Fatalf("commitTempLayer(feat) error = %v", err)
	}

	if _, err := env.store.Merge(ctx, vol.ID, "main", "feat", MergeOptions{Message: "merge hardlinks"}); err != nil {
		t.Fatalf("Merge() error = %v", err)
	}

	env.assertFileContent(t, vol.ID, "main", "/a.txt", "new-a")
	env.assertFileContent(t, vol.ID, "main", "/b.txt", "new-b")
	env.assertFileContent(t, vol.ID, "main", "/c.txt", "base-content")
	env.assertFileContent(t, vol.ID, "main", "/main-note.txt", "keep")
}
