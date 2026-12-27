package layer

import (
	"testing"

	"github.com/google/uuid"
)

func TestGenerateLayerID(t *testing.T) {
	const count = 256
	seen := make(map[LayerID]struct{}, count)

	for i := range count {
		id, err := generateLayerID()
		if err != nil {
			t.Fatalf("generateLayerID() iteration %d error = %v", i, err)
		}
		if err := ValidateLayerID(id); err != nil {
			t.Fatalf("generated id %q failed ValidateLayerID: %v", id, err)
		}

		parsed, err := uuid.Parse(string(id))
		if err != nil {
			t.Fatalf("generated id %q is not a valid UUID: %v", id, err)
		}
		if parsed.Version() != 7 {
			t.Fatalf("generated id %q UUID version = %d, want 7", id, parsed.Version())
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate generated id %q", id)
		}
		seen[id] = struct{}{}
	}
}
