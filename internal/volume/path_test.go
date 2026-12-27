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
		if _, err := env.store.DeletePath(ctx, vol.ID, "main", "/", DeletePathOptions{}); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("DeletePath(/) error = %v, want ErrInvalidInput", err)
		}
	})

	c1, err := env.store.WriteFile(ctx, vol.ID, "main", "/a/b/empty.txt", nil, WritePathOptions{Message: "add empty", Author: "alice"})
	if err != nil {
		t.Fatalf("WriteFile(empty) error = %v", err)
	}
	if !slices.Equal(c1.ParentIDs, []CommitID{c0.ID}) {
		t.Errorf("c1.ParentIDs = %v, want [%s]", c1.ParentIDs, c0.ID)
	}
	if c1.Message != "add empty" || c1.Author != "alice" {
		t.Errorf("c1 metadata = (message=%q, author=%q), want (\"add empty\", \"alice\")", c1.Message, c1.Author)
	}
	if c1.Usage != (Usage{Bytes: 0, Files: 3}) {
		t.Errorf("c1.Usage = %+v, want {Bytes:0 Files:3}", c1.Usage)
	}
	br, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main) error = %v", err)
	}
	if br.CommitID != c1.ID {
		t.Errorf("GetBranch(main).CommitID = %s, want %s", br.CommitID, c1.ID)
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

	c2, err := env.store.WriteFile(ctx, vol.ID, "main", "/a/b/empty.txt", []byte("hello world"), WritePathOptions{Mode: 0o600, Message: "overwrite"})
	if err != nil {
		t.Fatalf("WriteFile(overwrite) error = %v", err)
	}
	if !slices.Equal(c2.ParentIDs, []CommitID{c1.ID}) {
		t.Errorf("c2.ParentIDs = %v, want [%s]", c2.ParentIDs, c1.ID)
	}
	if c2.Usage != (Usage{Bytes: 11, Files: 3}) {
		t.Errorf("c2.Usage = %+v, want {Bytes:11 Files:3}", c2.Usage)
	}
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

	env.mustWriteFile(t, vol.ID, "main", "/a/other.txt", []byte("1234"), WritePathOptions{})
	cDelFile, err := env.store.DeletePath(ctx, vol.ID, "main", "/a/other.txt", DeletePathOptions{Message: "del file", Author: "bob"})
	if err != nil {
		t.Fatalf("DeletePath(/a/other.txt) error = %v", err)
	}
	if cDelFile.Message != "del file" || cDelFile.Author != "bob" {
		t.Errorf("cDelFile metadata = (message=%q, author=%q), want (\"del file\", \"bob\")", cDelFile.Message, cDelFile.Author)
	}
	if cDelFile.Usage != (Usage{Bytes: 11, Files: 3}) {
		t.Errorf("cDelFile.Usage = %+v, want {Bytes:11 Files:3}", cDelFile.Usage)
	}
	env.assertNotExist(t, vol.ID, "main", "/a/other.txt")

	cDelDir, err := env.store.DeletePath(ctx, vol.ID, "main", "/a", DeletePathOptions{Message: "del dir"})
	if err != nil {
		t.Fatalf("DeletePath(/a) error = %v", err)
	}
	if cDelDir.Usage != (Usage{Bytes: 0, Files: 0}) {
		t.Errorf("cDelDir.Usage = %+v, want {Bytes:0 Files:0}", cDelDir.Usage)
	}
	env.assertNotExist(t, vol.ID, "main", "/a")
	env.assertFileContent(t, vol.ID, string(cDelFile.ID), "/a/b/empty.txt", "hello world")
	if _, err := env.store.DeletePath(ctx, vol.ID, "main", "/a", DeletePathOptions{}); !errors.Is(err, ErrNotFound) {
		t.Errorf("DeletePath(missing) error = %v, want ErrNotFound", err)
	}
}

func TestWriteFileConcurrentCASAndQuotaSafety(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	vol, _ := env.createVolume(t, CreateOptions{
		Name:  "concurrent-write-cas",
		Quota: Quota{MaxBytes: 1024, MaxFiles: 100},
	})

	const workers = 8
	start := make(chan struct{})
	type writeResult struct {
		idx    int
		commit Commit
		err    error
	}
	results := make(chan writeResult, workers)
	var wg sync.WaitGroup
	for i := range workers {
		idx := i
		wg.Go(func() {
			<-start
			payload := bytes.Repeat([]byte{byte('a' + idx)}, idx+1)
			c, err := env.store.WriteFile(ctx, vol.ID, "main", fmt.Sprintf("/w-%d.txt", idx), payload, WritePathOptions{
				Message: fmt.Sprintf("worker-%d", idx),
			})
			results <- writeResult{idx: idx, commit: c, err: err}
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
	wantCommits := 1 + len(succeeded)
	if len(commits) != wantCommits {
		t.Fatalf("len(Log(main)) = %d, want %d", len(commits), wantCommits)
	}
	if gotLayers := env.countLayers(t); gotLayers != int64(wantCommits) {
		t.Errorf("countLayers() = %d, want %d", gotLayers, wantCommits)
	}

	head := commits[0]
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
	wantUsage := Usage{Bytes: actualBytes, Files: int64(len(entries))}
	if head.Usage != wantUsage {
		t.Errorf("HEAD.Usage = %+v, want %+v", head.Usage, wantUsage)
	}
}
