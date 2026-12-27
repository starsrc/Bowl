package volume

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
)

func TestPathDirectAPIs(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	vol, c0 := env.createVolume(t, CreateOptions{Name: "path-ops"})

	t.Run("invalid_inputs", func(t *testing.T) {
		if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/", []byte("x"), WritePathOptions{}); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("WriteFile(/) error = %v, want ErrInvalidInput", err)
		}
		if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/a.txt", []byte("x"), WritePathOptions{Mode: 0o10000}); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("WriteFile(mode>07777) error = %v, want ErrInvalidInput", err)
		}
		if _, err := env.store.DeletePath(ctx, vol.ID, "main", "/"); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("DeletePath(/) error = %v, want ErrInvalidInput", err)
		}
	})

	br1, err := env.store.WriteFile(ctx, vol.ID, "main", "/a/b/empty.txt", nil, WritePathOptions{})
	if err != nil {
		t.Fatalf("WriteFile(empty) error = %v", err)
	}
	if br1.CommitID != c0.ID || !br1.HasUncommittedUpper || br1.UpperLayerID == "" {
		t.Errorf("br1 = %+v, want CommitID=%s with dirty Upper", br1, c0.ID)
	}
	if br1.UpperBytes != 0 || br1.UpperFiles != 3 {
		t.Errorf("br1 upper usage = (bytes=%d, files=%d), want (0, 3)", br1.UpperBytes, br1.UpperFiles)
	}
	br, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main) error = %v", err)
	}
	if br.CommitID != c0.ID || br.UpperLayerID != br1.UpperLayerID {
		t.Errorf("GetBranch(main) = %+v, want CommitID=%s UpperLayerID=%s", br, c0.ID, br1.UpperLayerID)
	}
	attr, err := env.store.StatPath(ctx, vol.ID, "main", "/a/b/empty.txt")
	if err != nil {
		t.Fatalf("StatPath(empty.txt) error = %v", err)
	}
	if attr.Mode != 0o644 || attr.Size != 0 {
		t.Errorf("StatPath(empty.txt) = (mode=%o, size=%d), want (644, 0)", attr.Mode, attr.Size)
	}
	env.assertNotExist(t, vol.ID, string(c0.ID), "/a/b/empty.txt")
	env.assertFileContent(t, vol.ID, "main", "/a/b/empty.txt", "")

	br2, err := env.store.WriteFile(ctx, vol.ID, "main", "/a/b/empty.txt", []byte("hello world"), WritePathOptions{Mode: 0o600})
	if err != nil {
		t.Fatalf("WriteFile(overwrite) error = %v", err)
	}
	if br2.CommitID != c0.ID || br2.UpperBytes != 11 || br2.UpperFiles != 3 {
		t.Errorf("br2 = %+v, want CommitID=%s bytes=11 files=3", br2, c0.ID)
	}
	env.assertLayerMissing(t, br1.UpperLayerID)

	attr, err = env.store.StatPath(ctx, vol.ID, "main", "/a/b/empty.txt")
	if err != nil {
		t.Fatalf("StatPath(overwritten) error = %v", err)
	}
	if attr.Mode != 0o600 || attr.Size != 11 {
		t.Errorf("StatPath(overwritten) = (mode=%o, size=%d), want (600, 11)", attr.Mode, attr.Size)
	}
	env.assertFileContent(t, vol.ID, "main", "/a/b/empty.txt", "hello world")

	entries, err := env.store.ReadDir(ctx, vol.ID, "main", "/a/b")
	if err != nil {
		t.Fatalf("ReadDir(/a/b) error = %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "empty.txt" {
		t.Errorf("ReadDir(/a/b) = %+v, want single entry empty.txt", entries)
	}
	if _, err := env.store.ReadDir(ctx, vol.ID, "main", "/a/b/empty.txt"); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("ReadDir(file) error = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.ReadFile(ctx, vol.ID, "main", "/a/b"); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("ReadFile(dir) error = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.ReadFile(ctx, vol.ID, "main", "/nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("ReadFile(missing) error = %v, want ErrNotFound", err)
	}

	c1, err := env.store.CommitBranch(ctx, vol.ID, "main", CommitOptions{Message: "commit upper", Author: "alice"})
	if err != nil {
		t.Fatalf("CommitBranch(main) error = %v", err)
	}
	if !slices.Equal(c1.ParentIDs, []CommitID{c0.ID}) || c1.Message != "commit upper" || c1.Author != "alice" {
		t.Errorf("c1 = %+v, want parent=[%s] msg=commit upper author=alice", c1, c0.ID)
	}
	if c1.Usage != (Usage{Bytes: 11, Files: 3}) {
		t.Errorf("c1.Usage = %+v, want {Bytes:11 Files:3}", c1.Usage)
	}
	if brAfterCommit, err := env.store.GetBranch(ctx, vol.ID, "main"); err != nil || brAfterCommit.HasUncommittedUpper || brAfterCommit.CommitID != c1.ID {
		t.Errorf("GetBranch(main) after CommitBranch = (%+v, %v), want clean CommitID=%s", brAfterCommit, err, c1.ID)
	}

	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/a/other.txt", []byte("1234"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(/a/other.txt) error = %v", err)
	}
	brDelFile, err := env.store.DeletePath(ctx, vol.ID, "main", "/a/other.txt")
	if err != nil {
		t.Fatalf("DeletePath(/a/other.txt) error = %v", err)
	}
	if brDelFile.UpperBytes != 11 || brDelFile.UpperFiles != 3 {
		t.Errorf("brDelFile upper usage = (bytes=%d, files=%d), want (11, 3)", brDelFile.UpperBytes, brDelFile.UpperFiles)
	}
	env.assertNotExist(t, vol.ID, "main", "/a/other.txt")

	brDelDir, err := env.store.DeletePath(ctx, vol.ID, "main", "/a")
	if err != nil {
		t.Fatalf("DeletePath(/a) error = %v", err)
	}
	if brDelDir.UpperBytes != 0 || brDelDir.UpperFiles != 0 {
		t.Errorf("brDelDir upper usage = (bytes=%d, files=%d), want (0, 0)", brDelDir.UpperBytes, brDelDir.UpperFiles)
	}
	env.assertNotExist(t, vol.ID, "main", "/a")
	env.assertFileContent(t, vol.ID, string(c1.ID), "/a/b/empty.txt", "hello world")
	if _, err := env.store.DeletePath(ctx, vol.ID, "main", "/a"); !errors.Is(err, ErrNotFound) {
		t.Errorf("DeletePath(missing) error = %v, want ErrNotFound", err)
	}
}

func TestWriteFileConcurrentCASAndQuotaSafety(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	vol, c0 := env.createVolume(t, CreateOptions{
		Name:  "concurrent-write-cas",
		Quota: Quota{MaxBytes: 1024, MaxFiles: 100},
	})

	const workers = 8
	start := make(chan struct{})
	type writeResult struct {
		idx    int
		branch Branch
		err    error
	}
	results := make(chan writeResult, workers)
	var wg sync.WaitGroup
	for i := range workers {
		idx := i
		wg.Go(func() {
			<-start
			payload := bytes.Repeat([]byte{byte('a' + idx)}, idx+1)
			br, err := env.store.WriteFile(ctx, vol.ID, "main", fmt.Sprintf("/w-%d.txt", idx), payload, WritePathOptions{})
			results <- writeResult{idx: idx, branch: br, err: err}
		})
	}
	close(start)
	wg.Wait()
	close(results)

	var succeeded []writeResult
	var conflicts int
	for r := range results {
		switch {
		case r.err == nil:
			succeeded = append(succeeded, r)
		case errors.Is(r.err, ErrConflict):
			conflicts++
		default:
			t.Fatalf("worker %d WriteFile() unexpected error = %v", r.idx, r.err)
		}
	}
	if len(succeeded) == 0 {
		t.Fatalf("succeeded concurrent WriteFile count = 0, want >= 1")
	}
	if len(succeeded)+conflicts != workers {
		t.Errorf("outcomes = (succeeded=%d, conflicts=%d), want sum %d", len(succeeded), conflicts, workers)
	}

	commits, err := env.store.Log(ctx, vol.ID, "main", LogOptions{})
	if err != nil {
		t.Fatalf("Log(main) error = %v", err)
	}
	if len(commits) != 1 || commits[0].ID != c0.ID {
		t.Fatalf("Log(main) = %+v, want only initial commit %s", commits, c0.ID)
	}
	if gotLayers := env.countLayers(t); gotLayers != 2 {
		t.Errorf("countLayers() = %d, want 2 (c0 + current upper)", gotLayers)
	}

	br, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main) error = %v", err)
	}
	entries, err := env.store.ReadDir(ctx, vol.ID, "main", "/")
	if err != nil {
		t.Fatalf("ReadDir(/) error = %v", err)
	}
	var actualBytes int64
	for _, de := range entries {
		attr, err := env.store.StatPath(ctx, vol.ID, "main", "/"+de.Name)
		if err != nil {
			t.Fatalf("StatPath(/%s) error = %v", de.Name, err)
		}
		actualBytes += attr.Size
	}
	if br.UpperBytes != actualBytes || br.UpperFiles != int64(len(entries)) {
		t.Errorf("branch upper usage = (bytes=%d, files=%d), want (%d, %d)", br.UpperBytes, br.UpperFiles, actualBytes, len(entries))
	}
}
