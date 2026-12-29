package volume

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"testing"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

type countingReader struct {
	r       io.Reader
	counter *int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	*c.counter += int64(n)
	return n, err
}

func runUpperStep(t *testing.T, name string, fn func(t *testing.T)) {
	t.Helper()
	if !t.Run(name, fn) {
		t.FailNow()
	}
}

func assertUpperUsage(t *testing.T, u *tempUpper, label string, want Usage) {
	t.Helper()
	b, f := u.CurrentUsage()
	if got := (Usage{Bytes: b, Files: f}); got != want {
		t.Errorf("CurrentUsage() after %s = %+v, want %+v", label, got, want)
	}
}

func assertUpperBytes(t *testing.T, u *tempUpper, label string, want int64) {
	t.Helper()
	if got, _ := u.CurrentUsage(); got != want {
		t.Errorf("CurrentUsage() bytes after %s = %d, want %d", label, got, want)
	}
}

type upperCreateOp struct {
	name string
	kind fstree.Kind
	call func(ctx context.Context, u *tempUpper, name string) (fstree.Attr, error)
}

var upperCreateOps = []upperCreateOp{
	{
		name: "CreateFile",
		kind: fstree.KindRegular,
		call: func(ctx context.Context, u *tempUpper, name string) (fstree.Attr, error) {
			return u.CreateFile(ctx, fstree.RootIno, name, fstree.CreateMeta{Mode: 0o644})
		},
	},
	{
		name: "Mkdir",
		kind: fstree.KindDir,
		call: func(ctx context.Context, u *tempUpper, name string) (fstree.Attr, error) {
			return u.Mkdir(ctx, fstree.RootIno, name, fstree.CreateMeta{Mode: 0o755})
		},
	},
	{
		name: "Symlink",
		kind: fstree.KindSymlink,
		call: func(ctx context.Context, u *tempUpper, name string) (fstree.Attr, error) {
			return u.Symlink(ctx, fstree.RootIno, name, "/target", fstree.CreateMeta{Mode: 0o777})
		},
	},
	{
		name: "Mknod",
		kind: fstree.KindFIFO,
		call: func(ctx context.Context, u *tempUpper, name string) (fstree.Attr, error) {
			return u.Mknod(ctx, fstree.RootIno, name, fstree.KindFIFO, fstree.CreateMeta{Mode: 0o644})
		},
	},
}

func TestUpperRealTimeQuotaAndLifecycle(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	vol, c0 := env.createVolume(t, CreateOptions{Name: "quota-vol", Quota: Quota{MaxBytes: 10, MaxFiles: 4}})
	upper := env.openTempUpper(t, vol, c0)

	var f1, f2 fstree.Attr
	var committed Commit

	runUpperStep(t, "quota_limits_and_nil_context", func(t *testing.T) {
		if maxB, maxF := upper.QuotaLimits(); maxB != 10 || maxF != 4 {
			t.Errorf("QuotaLimits() = (%d, %d), want (10, 4)", maxB, maxF)
		}
		var nilCtx context.Context
		for _, op := range upperCreateOps {
			if _, err := op.call(nilCtx, upper, "nil-"+op.name); !errors.Is(err, ErrNilContext) {
				t.Errorf("%s(nil ctx) error = %v, want ErrNilContext", op.name, err)
			}
		}
		assertUpperUsage(t, upper, "nil-ctx creates", Usage{})
	})

	runUpperStep(t, "duplicate_names_do_not_count", func(t *testing.T) {
		var err error
		f1, err = upper.CreateFile(ctx, fstree.RootIno, "f1", fstree.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(f1) error = %v", err)
		}
		for _, op := range upperCreateOps {
			if _, err := op.call(ctx, upper, "f1"); !errors.Is(err, fstree.ErrAlreadyExists) {
				t.Errorf("%s(duplicate f1) error = %v, want fstree.ErrAlreadyExists", op.name, err)
			}
		}
		assertUpperUsage(t, upper, "failed duplicate creates", Usage{Files: 1})
	})

	runUpperStep(t, "file_quota", func(t *testing.T) {
		if _, err := upper.Mkdir(ctx, fstree.RootIno, "d1", fstree.CreateMeta{Mode: 0o755}); err != nil {
			t.Fatalf("Mkdir(d1) error = %v", err)
		}
		if _, err := upper.Symlink(ctx, fstree.RootIno, "s1", "/f1", fstree.CreateMeta{Mode: 0o777}); err != nil {
			t.Fatalf("Symlink(s1) error = %v", err)
		}
		if _, err := upper.Mknod(ctx, fstree.RootIno, "fifo1", fstree.KindFIFO, fstree.CreateMeta{Mode: 0o644}); err != nil {
			t.Fatalf("Mknod(fifo1) error = %v", err)
		}
		assertUpperUsage(t, upper, "4 creates", Usage{Files: 4})
		for _, op := range upperCreateOps {
			if _, err := op.call(ctx, upper, "extra-"+op.name); !errors.Is(err, ErrQuotaExceeded) {
				t.Errorf("%s over MaxFiles error = %v, want ErrQuotaExceeded", op.name, err)
			}
		}
		if _, err := upper.Link(ctx, fstree.RootIno, "f1-hard", f1.Ino); err != nil {
			t.Fatalf("Link(f1-hard) error = %v", err)
		}
		if _, files := upper.CurrentUsage(); files != 4 {
			t.Errorf("CurrentUsage() files after Link = %d, want 4", files)
		}
	})

	runUpperStep(t, "byte_quota_batch_and_truncate", func(t *testing.T) {
		if err := upper.WriteFilesBatch(ctx, []fstree.FileDataWrite{
			{Ino: f1.Ino, Offset: 0, Size: 5, Reader: bytes.NewReader([]byte("12345"))},
		}); err != nil {
			t.Fatalf("WriteFilesBatch(5 bytes) error = %v", err)
		}
		assertUpperUsage(t, upper, "WriteFilesBatch(5)", Usage{Bytes: 5, Files: 4})
		if err := upper.WriteFilesBatch(ctx, []fstree.FileDataWrite{
			{Ino: f1.Ino, Offset: 1, Size: 3, Reader: bytes.NewReader([]byte("abc"))},
		}); err != nil {
			t.Fatalf("WriteFilesBatch(in-place) error = %v", err)
		}
		if err := upper.WriteFilesBatch(ctx, []fstree.FileDataWrite{
			{Ino: f1.Ino, Offset: 5, Size: 6, Reader: bytes.NewReader([]byte("678901"))},
		}); !errors.Is(err, ErrQuotaExceeded) {
			t.Errorf("WriteFilesBatch(11 total bytes) error = %v, want ErrQuotaExceeded", err)
		}
		if err := upper.WriteFilesBatch(ctx, []fstree.FileDataWrite{{Ino: f1.Ino, Offset: 11, Truncate: true}}); !errors.Is(err, ErrQuotaExceeded) {
			t.Errorf("WriteFilesBatch(truncate 11) error = %v, want ErrQuotaExceeded", err)
		}
		if err := upper.WriteFilesBatch(ctx, []fstree.FileDataWrite{{Ino: f1.Ino, Offset: 10, Truncate: true}}); err != nil {
			t.Fatalf("WriteFilesBatch(truncate 10) error = %v", err)
		}
		assertUpperBytes(t, upper, "truncate 10", 10)
		if err := upper.WriteFilesBatch(ctx, []fstree.FileDataWrite{{Ino: f1.Ino, Offset: 3, Truncate: true}}); err != nil {
			t.Fatalf("WriteFilesBatch(truncate 3) error = %v", err)
		}
		assertUpperBytes(t, upper, "truncate 3", 3)
	})

	runUpperStep(t, "streaming_write_fails_fast", func(t *testing.T) {
		var readBytes int64
		overStream := &countingReader{r: bytes.NewReader(bytes.Repeat([]byte("z"), 1024)), counter: &readBytes}
		if _, err := upper.writeFile(ctx, f1.Ino, overStream); !errors.Is(err, ErrQuotaExceeded) {
			t.Errorf("writeFile(1024 bytes, MaxBytes=10) error = %v, want ErrQuotaExceeded", err)
		}
		if readBytes > 64 {
			t.Errorf("writeFile() read %d bytes before failing quota, want <= 64", readBytes)
		}
		assertUpperBytes(t, upper, "failed writeFile", 3)
		written, err := upper.writeFile(ctx, f1.Ino, bytes.NewReader([]byte("0123456789")))
		if err != nil {
			t.Fatalf("writeFile(exact 10) error = %v", err)
		}
		if written != 10 {
			t.Errorf("writeFile(exact 10) = %d, want 10", written)
		}
		assertUpperBytes(t, upper, "writeFile(10)", 10)
	})

	runUpperStep(t, "unlink_rmdir_rename_accounting", func(t *testing.T) {
		if err := upper.Unlink(ctx, fstree.RootIno, "f1-hard"); err != nil {
			t.Fatalf("Unlink(f1-hard) error = %v", err)
		}
		assertUpperUsage(t, upper, "unlinking first hardlink", Usage{Bytes: 10, Files: 4})
		if err := upper.Rmdir(ctx, fstree.RootIno, "d1"); err != nil {
			t.Fatalf("Rmdir(d1) error = %v", err)
		}
		assertUpperUsage(t, upper, "Rmdir(d1)", Usage{Bytes: 10, Files: 3})

		var err error
		f2, err = upper.CreateFile(ctx, fstree.RootIno, "f2", fstree.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(f2) error = %v", err)
		}
		assertUpperUsage(t, upper, "CreateFile(f2)", Usage{Bytes: 10, Files: 4})
		if err := upper.Rename(ctx, fstree.RootIno, "f2", fstree.RootIno, "f1"); err != nil {
			t.Fatalf("Rename(f2 -> f1) error = %v", err)
		}
		assertUpperUsage(t, upper, "Rename overwrite", Usage{Bytes: 0, Files: 3})

		if _, err := upper.writeFile(ctx, f2.Ino, bytes.NewReader([]byte("123456"))); err != nil {
			t.Fatalf("writeFile(f2) error = %v", err)
		}
		if _, err := upper.Link(ctx, fstree.RootIno, "f1-link", f2.Ino); err != nil {
			t.Fatalf("Link(f1-link) error = %v", err)
		}
		if err := upper.Rename(ctx, fstree.RootIno, "f1", fstree.RootIno, "f1-link"); err != nil {
			t.Fatalf("Rename(same inode) error = %v", err)
		}
		assertUpperUsage(t, upper, "same-inode Rename", Usage{Bytes: 6, Files: 3})

		for _, name := range []string{"s1", "fifo1"} {
			if err := upper.Unlink(ctx, fstree.RootIno, name); err != nil {
				t.Fatalf("Unlink(%s) error = %v", name, err)
			}
		}
		assertUpperUsage(t, upper, "unlinking s1/fifo1", Usage{Bytes: 6, Files: 1})
		for _, name := range []string{"dirA", "dirB"} {
			if _, err := upper.Mkdir(ctx, fstree.RootIno, name, fstree.CreateMeta{Mode: 0o755}); err != nil {
				t.Fatalf("Mkdir(%s) error = %v", name, err)
			}
		}
		if err := upper.Rename(ctx, fstree.RootIno, "dirA", fstree.RootIno, "dirB"); err != nil {
			t.Fatalf("Rename(dirA -> dirB) error = %v", err)
		}
		assertUpperUsage(t, upper, "Rename(dirA -> dirB)", Usage{Bytes: 6, Files: 2})

		if err := upper.Unlink(ctx, fstree.RootIno, "f1-link"); err != nil {
			t.Fatalf("Unlink(f1-link) error = %v", err)
		}
		assertUpperUsage(t, upper, "Unlink(f1-link)", Usage{Bytes: 6, Files: 2})
		if err := upper.Unlink(ctx, fstree.RootIno, "f1"); err != nil {
			t.Fatalf("Unlink(f1) error = %v", err)
		}
		assertUpperUsage(t, upper, "Unlink(last link f1)", Usage{Bytes: 0, Files: 1})
	})

	runUpperStep(t, "close_reclaims_layer_and_rejects_ops", func(t *testing.T) {
		uncommittedTreeID := upper.treeID
		env.assertLayerExists(t, uncommittedTreeID)
		if err := upper.close(ctx); err != nil {
			t.Fatalf("close() error = %v", err)
		}
		if err := upper.close(ctx); err != nil {
			t.Errorf("second close() error = %v, want nil", err)
		}
		env.assertLayerMissing(t, uncommittedTreeID)
		if _, err := upper.lookup(ctx, fstree.RootIno, "f1"); !errors.Is(err, ErrUpperClosed) {
			t.Errorf("lookup() after close error = %v, want ErrUpperClosed", err)
		}
		for _, op := range upperCreateOps {
			if _, err := op.call(ctx, upper, "x"); !errors.Is(err, ErrUpperClosed) {
				t.Errorf("%s after close error = %v, want ErrUpperClosed", op.name, err)
			}
		}
	})

	runUpperStep(t, "commit_records_usage", func(t *testing.T) {
		u2 := env.openTempUpper(t, vol, c0)
		fOk, err := u2.CreateFile(ctx, fstree.RootIno, "ok.txt", fstree.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(ok.txt) error = %v", err)
		}
		if _, err := u2.writeFile(ctx, fOk.Ino, bytes.NewReader([]byte("123456"))); err != nil {
			t.Fatalf("writeFile(ok.txt) error = %v", err)
		}
		assertUpperUsage(t, u2, "writeFile(ok.txt)", Usage{Bytes: 6, Files: 1})
		committed, err = env.store.commitTempLayer(ctx, commitTreeParams{
			volumeID:       vol.ID,
			branch:         "main",
			upper:          u2,
			expectedParent: c0.ID,
			message:        "commit ok",
		})
		if err != nil {
			t.Fatalf("commitTempLayer(main) error = %v", err)
		}
		if err := u2.close(ctx); err != nil {
			t.Errorf("close() after commit error = %v", err)
		}
		if committed.Usage != (Usage{Bytes: 6, Files: 1}) {
			t.Errorf("commitTempLayer().Usage = %+v, want {Bytes:6 Files:1}", committed.Usage)
		}
		env.assertLayerExists(t, committed.TreeID)
		br, err := env.store.GetBranch(ctx, vol.ID, "main")
		if err != nil {
			t.Fatalf("GetBranch(main) error = %v", err)
		}
		if br.CommitID != committed.ID {
			t.Errorf("GetBranch(main).CommitID = %s, want %s", br.CommitID, committed.ID)
		}
	})

	runUpperStep(t, "failed_write_file_does_not_leak_layer", func(t *testing.T) {
		layersBefore := env.countLayers(t)
		if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/too-big.txt", []byte("12345"), WritePathOptions{}); !errors.Is(err, ErrQuotaExceeded) {
			t.Errorf("WriteFile(exceeding quota) error = %v, want ErrQuotaExceeded", err)
		}
		if got := env.countLayers(t); got != layersBefore {
			t.Errorf("countLayers() after failed WriteFile = %d, want %d", got, layersBefore)
		}
		br, err := env.store.GetBranch(ctx, vol.ID, "main")
		if err != nil {
			t.Fatalf("GetBranch(main) error = %v", err)
		}
		if br.CommitID != committed.ID {
			t.Errorf("GetBranch(main).CommitID after failed WriteFile = %s, want %s", br.CommitID, committed.ID)
		}
	})

	runUpperStep(t, "failed_merge_does_not_leak_layer", func(t *testing.T) {
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
			t.Fatalf("CreateBranch(feat) error = %v", err)
		}
		env.mustWriteFile(t, vol.ID, "feat", "/f.txt", []byte("1234"), WritePathOptions{})
		env.mustWriteFile(t, vol.ID, "main", "/m.txt", []byte("1234"), WritePathOptions{})
		layersBefore := env.countLayers(t)
		if _, err := env.store.Merge(ctx, vol.ID, "main", "feat", MergeOptions{}); !errors.Is(err, ErrQuotaExceeded) {
			t.Errorf("Merge(exceeding quota) error = %v, want ErrQuotaExceeded", err)
		}
		if got := env.countLayers(t); got != layersBefore {
			t.Errorf("countLayers() after failed Merge = %d, want %d", got, layersBefore)
		}
	})
}

type stubCreateEntryTreeStore struct {
	*fstree.Store
	calls int
	err   error
	next  fstree.Ino
}

func (s *stubCreateEntryTreeStore) nextAttr(kind fstree.Kind) (fstree.Attr, error) {
	s.calls++
	if s.err != nil {
		return fstree.Attr{}, s.err
	}
	s.next++
	return fstree.Attr{Ino: s.next, Kind: kind, Nlink: 1}, nil
}

func (s *stubCreateEntryTreeStore) CreateFile(context.Context, fstree.TreeID, fstree.Ino, string, fstree.CreateMeta) (fstree.Attr, error) {
	return s.nextAttr(fstree.KindRegular)
}

func (s *stubCreateEntryTreeStore) Mkdir(context.Context, fstree.TreeID, fstree.Ino, string, fstree.CreateMeta) (fstree.Attr, error) {
	return s.nextAttr(fstree.KindDir)
}

func (s *stubCreateEntryTreeStore) Symlink(context.Context, fstree.TreeID, fstree.Ino, string, string, fstree.CreateMeta) (fstree.Attr, error) {
	return s.nextAttr(fstree.KindSymlink)
}

func (s *stubCreateEntryTreeStore) Mknod(_ context.Context, _ fstree.TreeID, _ fstree.Ino, _ string, kind fstree.Kind, _ fstree.CreateMeta) (fstree.Attr, error) {
	return s.nextAttr(kind)
}

func TestUpperCreateEntryGuards(t *testing.T) {
	ctx := t.Context()
	stub := &stubCreateEntryTreeStore{next: 100}
	u := newTempUpper(stub, "", "", Quota{MaxFiles: 4}, Usage{})

	runUpperStep(t, "nil_context_checked_before_lock", func(t *testing.T) {
		var nilCtx context.Context
		u.mu.Lock()
		defer u.mu.Unlock()
		for _, op := range upperCreateOps {
			if _, err := op.call(nilCtx, u, "n"); !errors.Is(err, ErrNilContext) {
				t.Errorf("%s(nil ctx) error = %v, want ErrNilContext", op.name, err)
			}
		}
		if stub.calls != 0 {
			t.Errorf("layer store calls after nil ctx = %d, want 0", stub.calls)
		}
	})

	runUpperStep(t, "layer_error_does_not_count", func(t *testing.T) {
		layerErr := errors.New("layer create failed")
		stub.err = layerErr
		defer func() { stub.err = nil }()
		for _, op := range upperCreateOps {
			if _, err := op.call(ctx, u, "e"); !errors.Is(err, layerErr) {
				t.Errorf("%s(failing layer) error = %v, want %v", op.name, err, layerErr)
			}
			if _, files := u.CurrentUsage(); files != 0 {
				t.Errorf("CurrentUsage() files after failed %s = %d, want 0", op.name, files)
			}
		}
	})

	runUpperStep(t, "success_counts_files", func(t *testing.T) {
		for i, op := range upperCreateOps {
			attr, err := op.call(ctx, u, "ok")
			if err != nil {
				t.Fatalf("%s(success) error = %v", op.name, err)
			}
			if attr.Kind != op.kind {
				t.Errorf("%s(success).Kind = %v, want %v", op.name, attr.Kind, op.kind)
			}
			if _, files := u.CurrentUsage(); files != int64(i+1) {
				t.Errorf("CurrentUsage() files after %s = %d, want %d", op.name, files, i+1)
			}
		}
	})

	callsBeforeQuota := stub.calls

	runUpperStep(t, "over_quota_skips_layer_store", func(t *testing.T) {
		for _, op := range upperCreateOps {
			if _, err := op.call(ctx, u, "q"); !errors.Is(err, ErrQuotaExceeded) {
				t.Errorf("%s(over quota) error = %v, want ErrQuotaExceeded", op.name, err)
			}
		}
		if stub.calls != callsBeforeQuota {
			t.Errorf("layer store calls when over quota = %d, want %d", stub.calls, callsBeforeQuota)
		}
	})

	runUpperStep(t, "closed_checked_before_quota", func(t *testing.T) {
		u.mu.Lock()
		u.closed = true
		u.mu.Unlock()
		for _, op := range upperCreateOps {
			if _, err := op.call(ctx, u, "c"); !errors.Is(err, ErrUpperClosed) {
				t.Errorf("%s(closed at quota) error = %v, want ErrUpperClosed", op.name, err)
			}
		}
		if stub.calls != callsBeforeQuota {
			t.Errorf("layer store calls when closed = %d, want %d", stub.calls, callsBeforeQuota)
		}
	})
}

func TestUpperWriteFilesBatchNetQuota(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	vol, c0 := env.createVolume(t, CreateOptions{Name: "batch-quota", Quota: Quota{MaxBytes: 10, MaxFiles: 10}})
	upper := env.openTempUpper(t, vol, c0)

	f1, err := upper.CreateFile(ctx, fstree.RootIno, "f1", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f1) error = %v", err)
	}
	f2, err := upper.CreateFile(ctx, fstree.RootIno, "f2", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f2) error = %v", err)
	}
	if _, err := upper.writeFile(ctx, f1.Ino, bytes.NewReader([]byte("12345678"))); err != nil {
		t.Fatalf("writeFile(f1) error = %v", err)
	}
	assertUpperBytes(t, upper, "initial write", 8)

	if err := upper.WriteFilesBatch(ctx, []fstree.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 2, Reader: bytes.NewReader([]byte("ab")), Replace: true},
		{Ino: f2.Ino, Offset: 0, Size: 8, Reader: bytes.NewReader([]byte("01234567")), Replace: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(net delta +2 within quota 10) error = %v", err)
	}
	assertUpperBytes(t, upper, "net-delta batch", 10)

	if err := upper.WriteFilesBatch(ctx, []fstree.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 3, Reader: bytes.NewReader([]byte("xyz")), Replace: true},
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Errorf("WriteFilesBatch(over quota) error = %v, want ErrQuotaExceeded", err)
	}
	assertUpperBytes(t, upper, "rejected batch", 10)

	if err := upper.WriteFilesBatch(ctx, []fstree.FileDataWrite{
		{Ino: f2.Ino, Offset: 0, Size: 0, Replace: true},
		{Ino: f1.Ino, Offset: 2, Size: 3, Reader: bytes.NewReader([]byte("cde")), Replace: false},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(truncate f2 + append f1) error = %v", err)
	}
	assertUpperBytes(t, upper, "truncate+append batch", 5)

	c, err := env.store.commitTempLayer(ctx, commitTreeParams{volumeID: vol.ID, branch: "main", upper: upper, expectedParent: c0.ID, message: "batch"})
	if err != nil {
		t.Fatalf("commitTempLayer() error = %v", err)
	}
	if c.Usage.Bytes != 5 {
		t.Errorf("commitTempLayer().Usage.Bytes = %d, want 5", c.Usage.Bytes)
	}
	env.assertFileContent(t, vol.ID, "main", "/f1", "abcde")
	env.assertFileContent(t, vol.ID, "main", "/f2", "")
}

func TestUpperWriteFilesBatchPunchHoleAndTruncateQuota(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	vol, c0 := env.createVolume(t, CreateOptions{Name: "batch-punch-trunc-quota", Quota: Quota{MaxBytes: 10, MaxFiles: 10}})
	upper := env.openTempUpper(t, vol, c0)

	f1, err := upper.CreateFile(ctx, fstree.RootIno, "f1", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f1) error = %v", err)
	}
	f2, err := upper.CreateFile(ctx, fstree.RootIno, "f2", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f2) error = %v", err)
	}
	if err := upper.WriteFilesBatch(ctx, []fstree.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 8, Reader: bytes.NewReader([]byte("abcdefgh")), Replace: true},
		{Ino: f2.Ino, Offset: 0, Size: 2, Reader: bytes.NewReader([]byte("xy")), Replace: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(initial) error = %v", err)
	}
	assertUpperBytes(t, upper, "initial batch", 10)

	steps := []struct {
		name    string
		writes  []fstree.FileDataWrite
		wantErr error
		want    int64
	}{
		{name: "punch hole at quota", writes: []fstree.FileDataWrite{{Ino: f1.Ino, Offset: 2, Size: 4, PunchHole: true}}, want: 10},
		{name: "truncate sparse grow over quota", writes: []fstree.FileDataWrite{{Ino: f1.Ino, Offset: 9, Truncate: true}}, wantErr: ErrQuotaExceeded, want: 10},
		{name: "shrink+grow net 0", writes: []fstree.FileDataWrite{{Ino: f1.Ino, Offset: 4, Truncate: true}, {Ino: f2.Ino, Offset: 6, Truncate: true}}, want: 10},
		{name: "truncate shrink f2", writes: []fstree.FileDataWrite{{Ino: f2.Ino, Offset: 1, Truncate: true}}, want: 5},
		{name: "truncate grow f1 within freed quota", writes: []fstree.FileDataWrite{{Ino: f1.Ino, Offset: 9, Truncate: true}}, want: 10},
	}
	for _, st := range steps {
		if err := upper.WriteFilesBatch(ctx, st.writes); !errors.Is(err, st.wantErr) {
			t.Fatalf("WriteFilesBatch(%s) error = %v, want %v", st.name, err, st.wantErr)
		}
		assertUpperBytes(t, upper, st.name, st.want)
	}

	c, err := env.store.commitTempLayer(ctx, commitTreeParams{volumeID: vol.ID, branch: "main", upper: upper, expectedParent: c0.ID, message: "punch-trunc-quota"})
	if err != nil {
		t.Fatalf("commitTempLayer() error = %v", err)
	}
	if c.Usage.Bytes != 10 {
		t.Errorf("commitTempLayer().Usage.Bytes = %d, want 10", c.Usage.Bytes)
	}
	assertBytesEqual(t, "/f1", []byte(env.mustReadFile(t, vol.ID, "main", "/f1")), []byte{'a', 'b', 0, 0, 0, 0, 0, 0, 0})
	env.assertFileContent(t, vol.ID, "main", "/f2", "x")
}

func TestQuotaLimitReader(t *testing.T) {
	tests := []struct {
		name      string
		data      string
		remaining int64
		bufSize   int
		wantN     int
		wantErr   error
	}{
		{name: "within limit", data: "abc", remaining: 5, bufSize: 8, wantN: 3},
		{name: "exact limit", data: "abc", remaining: 3, bufSize: 8, wantN: 3},
		{name: "over limit", data: "abcdef", remaining: 2, bufSize: 8, wantErr: ErrQuotaExceeded},
		{name: "zero remaining with data", data: "a", remaining: 0, bufSize: 8, wantErr: ErrQuotaExceeded},
		{name: "zero remaining at EOF", data: "", remaining: 0, bufSize: 8, wantErr: io.EOF},
		{name: "unlimited remaining", data: "abc", remaining: math.MaxInt64, bufSize: 8, wantN: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := &quotaLimitReader{r: bytes.NewReader([]byte(tt.data)), remaining: tt.remaining}
			n, err := q.Read(make([]byte, tt.bufSize))
			if n != tt.wantN || !errors.Is(err, tt.wantErr) {
				t.Errorf("Read() = (%d, %v), want (%d, %v)", n, err, tt.wantN, tt.wantErr)
			}
		})
	}

	t.Run("fails fast after exceeded", func(t *testing.T) {
		var readBytes int64
		q := &quotaLimitReader{r: &countingReader{r: bytes.NewReader(bytes.Repeat([]byte("z"), 64)), counter: &readBytes}, remaining: 2}
		buf := make([]byte, 16)
		if _, err := q.Read(buf); !errors.Is(err, ErrQuotaExceeded) {
			t.Fatalf("first Read() error = %v, want ErrQuotaExceeded", err)
		}
		if readBytes != 3 {
			t.Errorf("underlying bytes read by first Read() = %d, want 3", readBytes)
		}
		for range 2 {
			if n, err := q.Read(buf); n != 0 || !errors.Is(err, ErrQuotaExceeded) {
				t.Errorf("Read() after exceeded = (%d, %v), want (0, ErrQuotaExceeded)", n, err)
			}
		}
		if readBytes != 3 {
			t.Errorf("underlying bytes read after exceeded = %d, want 3", readBytes)
		}
	})
}

func TestCheckByteDeltaLocked(t *testing.T) {
	tests := []struct {
		name     string
		maxBytes int64
		used     int64
		delta    int64
		wantErr  error
	}{
		{name: "unlimited", maxBytes: 0, used: math.MaxInt64, delta: math.MaxInt64},
		{name: "zero delta at limit", maxBytes: 10, used: 10, delta: 0},
		{name: "negative delta over limit", maxBytes: 10, used: 20, delta: -5},
		{name: "fits exactly", maxBytes: 10, used: 4, delta: 6},
		{name: "one over", maxBytes: 10, used: 4, delta: 7, wantErr: ErrQuotaExceeded},
		{name: "max quota fits", maxBytes: math.MaxInt64, used: math.MaxInt64 - 1, delta: 1},
		{name: "max quota sum overflows", maxBytes: math.MaxInt64, used: math.MaxInt64 - 1, delta: 2, wantErr: ErrQuotaExceeded},
		{name: "huge delta", maxBytes: math.MaxInt64, used: 1, delta: math.MaxInt64, wantErr: ErrQuotaExceeded},
		{name: "usage near max beyond small quota", maxBytes: 10, used: math.MaxInt64, delta: 1, wantErr: ErrQuotaExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u := newTempUpper(nil, "", "", Quota{MaxBytes: tt.maxBytes}, Usage{Bytes: tt.used})
			if err := u.checkByteDeltaLocked(tt.delta); !errors.Is(err, tt.wantErr) {
				t.Errorf("checkByteDeltaLocked(%d) with max=%d used=%d error = %v, want %v", tt.delta, tt.maxBytes, tt.used, err, tt.wantErr)
			}
		})
	}
}
