package fstree

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func TestLockRowsOrdered(t *testing.T) {
	t.Run("interleaving_and_batching", func(t *testing.T) {
		pendingInc := map[int64]int64{
			-3: 2,
			0:  5,
			1:  2,
			3:  1,
			4:  0,
			5:  4,
			6:  2,
			10: 1,
			12: 3,
		}
		targets := []int64{2, 5, 8}

		var ops []string
		locked, err := lockRowsOrdered(
			pendingInc,
			targets,
			func(ids, deltas []int64) error {
				ops = append(ops, fmt.Sprintf("inc:%v=%v", ids, deltas))
				return nil
			},
			func(id int64) (string, error) {
				ops = append(ops, fmt.Sprintf("lock:%d", id))
				return fmt.Sprintf("row-%d", id), nil
			},
		)
		if err != nil {
			t.Fatalf("lockRowsOrdered() error = %v", err)
		}

		wantOps := []string{
			"inc:[1]=[2]",
			"lock:2",
			"inc:[3]=[1]",
			"inc:[5]=[4]",
			"lock:5",
			"inc:[6]=[2]",
			"lock:8",
			"inc:[10 12]=[1 3]",
		}
		if !reflect.DeepEqual(ops, wantOps) {
			t.Fatalf("ops = %v, want %v", ops, wantOps)
		}

		wantLocked := map[int64]string{
			2: "row-2",
			5: "row-5",
			8: "row-8",
		}
		if !reflect.DeepEqual(locked, wantLocked) {
			t.Fatalf("locked = %v, want %v", locked, wantLocked)
		}
	})

	t.Run("increments_only_single_batch", func(t *testing.T) {
		var ops []string
		locked, err := lockRowsOrdered(
			map[int64]int64{9: 1, 2: 3, 5: 2},
			nil,
			func(ids, deltas []int64) error {
				ops = append(ops, fmt.Sprintf("inc:%v=%v", ids, deltas))
				return nil
			},
			func(id int64) (int64, error) {
				t.Fatalf("unexpected lockRow(%d)", id)
				return 0, nil
			},
		)
		if err != nil {
			t.Fatalf("lockRowsOrdered() error = %v", err)
		}
		if len(locked) != 0 {
			t.Fatalf("locked = %v, want empty", locked)
		}
		wantOps := []string{"inc:[2 5 9]=[3 2 1]"}
		if !reflect.DeepEqual(ops, wantOps) {
			t.Fatalf("ops = %v, want %v", ops, wantOps)
		}
	})

	t.Run("error_propagation", func(t *testing.T) {
		errBatch := errors.New("batch inc failed")
		if _, err := lockRowsOrdered(
			map[int64]int64{1: 1},
			[]int64{2},
			func(ids, deltas []int64) error { return errBatch },
			func(id int64) (int64, error) { return id, nil },
		); !errors.Is(err, errBatch) {
			t.Fatalf("batch error = %v, want %v", err, errBatch)
		}

		errMatch := errors.New("match inc failed")
		if _, err := lockRowsOrdered(
			map[int64]int64{2: 1},
			[]int64{2},
			func(ids, deltas []int64) error { return errMatch },
			func(id int64) (int64, error) { return id, nil },
		); !errors.Is(err, errMatch) {
			t.Fatalf("match error = %v, want %v", err, errMatch)
		}

		errLock := errors.New("lock failed")
		if _, err := lockRowsOrdered(
			nil,
			[]int64{2},
			func(ids, deltas []int64) error { return nil },
			func(id int64) (int64, error) { return 0, errLock },
		); !errors.Is(err, errLock) {
			t.Fatalf("lock error = %v, want %v", err, errLock)
		}
	})
}
