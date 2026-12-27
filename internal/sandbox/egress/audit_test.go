package egress_test

import (
	"strconv"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/egress"
)

func TestMemoryAuditSinkRingBufferBound(t *testing.T) {
	t.Parallel()

	sink := egress.NewMemoryAuditSinkWithLimit(5)
	for i := 1; i <= 12; i++ {
		if err := sink.Record(t.Context(), egress.AuditEvent{
			SandboxID: "sb-ring",
			Host:      "h" + strconv.Itoa(i),
			Decision:  egress.ActionAllow,
			SecretIDs: []egress.SecretID{"sec-1"},
		}); err != nil {
			t.Fatalf("Record(%d): %v", i, err)
		}
	}

	listed := sink.List(egress.AuditFilter{SandboxID: "sb-ring", Limit: 10})
	if len(listed) != 5 {
		t.Fatalf("ring buffer len = %d, want 5", len(listed))
	}
	for idx, wantID := range []int64{12, 11, 10, 9, 8} {
		if listed[idx].ID != wantID {
			t.Errorf("List()[%d].ID = %d, want %d", idx, listed[idx].ID, wantID)
		}
	}

	listed[0].SecretIDs[0] = "mutated"
	relisted := sink.List(egress.AuditFilter{SandboxID: "sb-ring", Offset: 1, Limit: 2})
	if len(relisted) != 2 || relisted[0].ID != 11 || relisted[1].ID != 10 {
		t.Errorf("paginated List = %+v, want IDs [11, 10]", relisted)
	}
	first := sink.List(egress.AuditFilter{SandboxID: "sb-ring", Limit: 1})
	if len(first) != 1 || len(first[0].SecretIDs) != 1 || first[0].SecretIDs[0] != "sec-1" {
		t.Errorf("List returned aliased SecretIDs: %+v", first)
	}
}
