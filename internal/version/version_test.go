package version

import (
	"strings"
	"testing"
)

func TestGetAndString(t *testing.T) {
	origV, origC, origD := Version, Commit, Date
	defer func() {
		Version, Commit, Date = origV, origC, origD
	}()

	Version = "v0.1.0"
	Commit = "abc1234"
	Date = "2026-12-23T00:00:00Z"

	info := Get()
	if info.Version != "v0.1.0" || info.Commit != "abc1234" || info.Date != "2026-12-23T00:00:00Z" {
		t.Fatalf("unexpected info: %+v", info)
	}
	if info.GoVersion == "" || !strings.Contains(info.Platform, "/") {
		t.Fatalf("expected runtime fields populated: %+v", info)
	}

	got := String("bowl")
	want := "bowl v0.1.0 (abc1234, 2026-12-23T00:00:00Z)"
	if got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}

	Commit = ""
	Date = ""
	Version = "v0.1.0"
	if got := String("bowld"); got != "bowld v0.1.0" {
		t.Fatalf("String() without commit/date = %q, want %q", got, "bowld v0.1.0")
	}
}
