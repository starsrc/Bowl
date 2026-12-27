package objectstore_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/objectstore"
)

type stubDeleteStore struct {
	deleteFn func(ctx context.Context, key objectstore.ObjectKey) error
	deleted  []objectstore.ObjectKey
	ctxs     []context.Context
}

func (s *stubDeleteStore) Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error) {
	return nil, errors.New("not implemented")
}

func (s *stubDeleteStore) ReadAt(ctx context.Context, key objectstore.ObjectKey, dst []byte, off int64) (int, error) {
	return 0, errors.New("not implemented")
}

func (s *stubDeleteStore) ReadBatch(ctx context.Context, reqs []objectstore.ReadRequest) ([]objectstore.ReadResult, error) {
	return nil, errors.New("not implemented")
}

func (s *stubDeleteStore) Delete(ctx context.Context, key objectstore.ObjectKey) error {
	s.deleted = append(s.deleted, key)
	s.ctxs = append(s.ctxs, ctx)
	if s.deleteFn != nil {
		return s.deleteFn(ctx, key)
	}
	return nil
}

func TestCleanupPutObjectsGuardsAndVariadicDeduplication(t *testing.T) {
	objectstore.CleanupPutObjects(nil, []objectstore.Extent{{Key: "k1"}})

	st := &stubDeleteStore{}
	objectstore.CleanupPutObjects(st)
	objectstore.CleanupPutObjects(st, nil, []objectstore.Extent{}, []objectstore.Extent{{Key: ""}})
	if len(st.deleted) != 0 {
		t.Fatalf("expected 0 deletes for empty inputs, got %v", st.deleted)
	}

	errTransient := errors.New("disk busy")
	st = &stubDeleteStore{
		deleteFn: func(ctx context.Context, key objectstore.ObjectKey) error {
			if key == "k2" {
				return errTransient
			}
			return nil
		},
	}

	before := time.Now()
	objectstore.CleanupPutObjects(
		st,
		[]objectstore.Extent{{Key: ""}, {Key: "k1"}, {Key: "k2"}, {Key: "k1"}},
		nil,
		[]objectstore.Extent{{Key: "k2"}, {Key: "k3"}, {Key: ""}},
	)
	after := time.Now()

	want := []objectstore.ObjectKey{"k1", "k2", "k3"}
	if !slices.Equal(st.deleted, want) {
		t.Fatalf("deleted = %v, want %v", st.deleted, want)
	}
	for i, ctx := range st.ctxs {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatalf("delete[%d] context missing deadline", i)
		}
		if deadline.Before(before.Add(objectstore.DefaultCleanupTimeout-time.Second)) ||
			deadline.After(after.Add(objectstore.DefaultCleanupTimeout+time.Second)) {
			t.Fatalf("delete[%d] deadline = %v, outside expected %v timeout window", i, deadline, objectstore.DefaultCleanupTimeout)
		}
	}
}

func TestSweepPendingDeletesNilAndCanceledGuards(t *testing.T) {
	listCalled := 0
	deleteKeyCalled := 0
	deleteBatchCalled := 0
	opts := objectstore.PendingSweepOptions{
		ListPending: func(ctx context.Context, limit int) ([]string, error) {
			listCalled++
			return []string{"k1"}, nil
		},
		DeletePendingKey: func(ctx context.Context, key string) error {
			deleteKeyCalled++
			return nil
		},
		DeletePending: func(ctx context.Context, keys []string) error {
			deleteBatchCalled++
			return nil
		},
	}

	objectstore.SweepPendingDeletes(context.Background(), nil, []string{"k1"}, opts)

	st := &stubDeleteStore{}
	objectstore.SweepPendingDeletes(nil, st, []string{"k1"}, opts)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	objectstore.SweepPendingDeletes(canceled, st, []string{"k1"}, opts)

	if len(st.deleted) != 0 || listCalled != 0 || deleteKeyCalled != 0 || deleteBatchCalled != 0 {
		t.Fatalf(
			"expected no calls on nil/canceled guards, got deleted=%v list=%d delKey=%d delBatch=%d",
			st.deleted,
			listCalled,
			deleteKeyCalled,
			deleteBatchCalled,
		)
	}
}

func TestSweepPendingDeletesPerKeyMode(t *testing.T) {
	errBoom := errors.New("io error")
	st := &stubDeleteStore{
		deleteFn: func(ctx context.Context, key objectstore.ObjectKey) error {
			switch key {
			case "k-notfound":
				return fmt.Errorf("missing: %w", objectstore.ErrNotFound)
			case "k-fail":
				return errBoom
			default:
				return nil
			}
		},
	}

	var removedKeys []string
	listCalls := 0
	var seenLimits []int
	objectstore.SweepPendingDeletes(
		context.Background(),
		st,
		[]string{"", "k1", "k1", "k-notfound", "k-fail"},
		objectstore.PendingSweepOptions{
			BatchSize: 2,
			ListPending: func(ctx context.Context, limit int) ([]string, error) {
				listCalls++
				seenLimits = append(seenLimits, limit)
				switch listCalls {
				case 1:
					return []string{"k-fail", "k2"}, nil
				case 2:
					return []string{"k3"}, nil
				default:
					t.Fatalf("unexpected ListPending call %d", listCalls)
					return nil, nil
				}
			},
			DeletePendingKey: func(ctx context.Context, key string) error {
				removedKeys = append(removedKeys, key)
				return nil
			},
		},
	)

	wantDeleted := []objectstore.ObjectKey{"k1", "k-notfound", "k-fail", "k2", "k3"}
	if !slices.Equal(st.deleted, wantDeleted) {
		t.Fatalf("store deleted = %v, want %v", st.deleted, wantDeleted)
	}
	wantRemoved := []string{"k1", "k-notfound", "k2", "k3"}
	if !slices.Equal(removedKeys, wantRemoved) {
		t.Fatalf("DeletePendingKey calls = %v, want %v", removedKeys, wantRemoved)
	}
	if !slices.Equal(seenLimits, []int{2, 2}) {
		t.Fatalf("ListPending limits = %v, want [2 2]", seenLimits)
	}
}

func TestSweepPendingDeletesBatchedModeAndDefaultBatchSize(t *testing.T) {
	errBoom := errors.New("storage down")
	st := &stubDeleteStore{
		deleteFn: func(ctx context.Context, key objectstore.ObjectKey) error {
			switch key {
			case "k-notfound":
				return objectstore.ErrNotFound
			case "k-fail":
				return errBoom
			default:
				return nil
			}
		},
	}

	var batches [][]string
	var seenLimits []int
	objectstore.SweepPendingDeletes(
		context.Background(),
		st,
		[]string{"k1", "", "k1", "k-fail", "k-notfound"},
		objectstore.PendingSweepOptions{
			ListPending: func(ctx context.Context, limit int) ([]string, error) {
				seenLimits = append(seenLimits, limit)
				return []string{"k-fail", "k2", "k3"}, nil
			},
			DeletePending: func(ctx context.Context, keys []string) error {
				batches = append(batches, slices.Clone(keys))
				return nil
			},
		},
	)

	wantDeleted := []objectstore.ObjectKey{"k1", "k-fail", "k-notfound", "k2", "k3"}
	if !slices.Equal(st.deleted, wantDeleted) {
		t.Fatalf("store deleted = %v, want %v", st.deleted, wantDeleted)
	}
	if len(batches) != 2 {
		t.Fatalf("DeletePending batch count = %d (%v), want 2", len(batches), batches)
	}
	if !slices.Equal(batches[0], []string{"k1", "k-notfound"}) {
		t.Fatalf("batches[0] = %v, want [k1 k-notfound]", batches[0])
	}
	if !slices.Equal(batches[1], []string{"k2", "k3"}) {
		t.Fatalf("batches[1] = %v, want [k2 k3]", batches[1])
	}
	if !slices.Equal(seenLimits, []int{objectstore.DefaultPendingSweepBatchSize}) {
		t.Fatalf("ListPending limits = %v, want [%d]", seenLimits, objectstore.DefaultPendingSweepBatchSize)
	}
}

func TestSweepPendingDeletesStopsOnPersistentErrorsAndListErrors(t *testing.T) {
	t.Run("persistent_errors_stop_drain_loop", func(t *testing.T) {
		st := &stubDeleteStore{
			deleteFn: func(ctx context.Context, key objectstore.ObjectKey) error {
				return errors.New("permanent failure")
			},
		}
		listCalls := 0
		deleteCalls := 0
		objectstore.SweepPendingDeletes(
			context.Background(),
			st,
			nil,
			objectstore.PendingSweepOptions{
				BatchSize: 2,
				ListPending: func(ctx context.Context, limit int) ([]string, error) {
					listCalls++
					if listCalls > 3 {
						t.Fatalf("infinite retry loop detected")
					}
					return []string{"k1", "k2"}, nil
				},
				DeletePending: func(ctx context.Context, keys []string) error {
					deleteCalls++
					return nil
				},
			},
		)
		if listCalls != 2 {
			t.Fatalf("listCalls = %d, want 2", listCalls)
		}
		if deleteCalls != 0 {
			t.Fatalf("deleteCalls = %d, want 0", deleteCalls)
		}
		if !slices.Equal(st.deleted, []objectstore.ObjectKey{"k1", "k2"}) {
			t.Fatalf("store deleted = %v, want [k1 k2]", st.deleted)
		}
	})

	t.Run("list_error_exits_cleanly", func(t *testing.T) {
		st := &stubDeleteStore{}
		var removed []string
		objectstore.SweepPendingDeletes(
			context.Background(),
			st,
			[]string{"k1"},
			objectstore.PendingSweepOptions{
				ListPending: func(ctx context.Context, limit int) ([]string, error) {
					return nil, errors.New("db unavailable")
				},
				DeletePendingKey: func(ctx context.Context, key string) error {
					removed = append(removed, key)
					return nil
				},
			},
		)
		if !slices.Equal(st.deleted, []objectstore.ObjectKey{"k1"}) {
			t.Fatalf("store deleted = %v, want [k1]", st.deleted)
		}
		if !slices.Equal(removed, []string{"k1"}) {
			t.Fatalf("removed = %v, want [k1]", removed)
		}
	})

	t.Run("without_list_pending_only_sweeps_explicit_keys", func(t *testing.T) {
		st := &stubDeleteStore{}
		var removed []string
		objectstore.SweepPendingDeletes(
			context.Background(),
			st,
			[]string{"k1", "k2"},
			objectstore.PendingSweepOptions{
				DeletePendingKey: func(ctx context.Context, key string) error {
					removed = append(removed, key)
					return nil
				},
			},
		)
		if !slices.Equal(removed, []string{"k1", "k2"}) {
			t.Fatalf("removed = %v, want [k1 k2]", removed)
		}
	})
}

func TestSweepPendingDeletesMidSweepCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st := &stubDeleteStore{
		deleteFn: func(ctx context.Context, key objectstore.ObjectKey) error {
			if key == "k1" {
				cancel()
			}
			return nil
		},
	}

	var batches [][]string
	listCalls := 0
	objectstore.SweepPendingDeletes(
		ctx,
		st,
		[]string{"k1", "k2"},
		objectstore.PendingSweepOptions{
			ListPending: func(ctx context.Context, limit int) ([]string, error) {
				listCalls++
				return []string{"k3"}, nil
			},
			DeletePending: func(ctx context.Context, keys []string) error {
				batches = append(batches, slices.Clone(keys))
				return nil
			},
		},
	)

	if !slices.Equal(st.deleted, []objectstore.ObjectKey{"k1"}) {
		t.Fatalf("store deleted = %v, want [k1]", st.deleted)
	}
	if len(batches) != 1 || !slices.Equal(batches[0], []string{"k1"}) {
		t.Fatalf("DeletePending batches = %v, want [[k1]]", batches)
	}
	if listCalls != 0 {
		t.Fatalf("listCalls = %d, want 0 after cancellation", listCalls)
	}
}
