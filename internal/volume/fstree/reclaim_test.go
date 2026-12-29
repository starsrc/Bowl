package fstree

import (
	"reflect"
	"testing"
)

func TestSortedPositiveMapEntries(t *testing.T) {
	t.Run("int64_filters_zero_negative_and_nonpositive_deltas", func(t *testing.T) {
		ids, deltas := sortedInt64MapEntries(map[int64]int64{
			-10: 5,
			0:   3,
			7:   0,
			8:   -2,
			5:   4,
			2:   1,
			9:   6,
		})
		wantIDs := []int64{2, 5, 9}
		wantDeltas := []int64{1, 4, 6}
		if !reflect.DeepEqual(ids, wantIDs) || !reflect.DeepEqual(deltas, wantDeltas) {
			t.Fatalf("got (%v, %v), want (%v, %v)", ids, deltas, wantIDs, wantDeltas)
		}
	})

	t.Run("string_filters_empty_and_nonpositive_deltas", func(t *testing.T) {
		keys, deltas := sortedStringMapEntries(map[string]int64{
			"":  5,
			"c": 3,
			"a": 1,
			"b": 0,
			"d": -1,
		})
		wantKeys := []string{"a", "c"}
		wantDeltas := []int64{1, 3}
		if !reflect.DeepEqual(keys, wantKeys) || !reflect.DeepEqual(deltas, wantDeltas) {
			t.Fatalf("got (%v, %v), want (%v, %v)", keys, deltas, wantKeys, wantDeltas)
		}
	})

	t.Run("empty_and_all_filtered_return_nil", func(t *testing.T) {
		if ids, deltas := sortedInt64MapEntries(nil); ids != nil || deltas != nil {
			t.Fatalf("nil map = (%v, %v), want (nil, nil)", ids, deltas)
		}
		if ids, deltas := sortedInt64MapEntries(map[int64]int64{-1: 2, 0: 1, 3: 0}); ids != nil || deltas != nil {
			t.Fatalf("filtered int64 map = (%v, %v), want (nil, nil)", ids, deltas)
		}
		if keys, deltas := sortedStringMapEntries(map[string]int64{"": 2, "x": 0}); keys != nil || deltas != nil {
			t.Fatalf("filtered string map = (%v, %v), want (nil, nil)", keys, deltas)
		}
	})
}
