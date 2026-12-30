package version_test

import (
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/version"
)

func TestGetAndString(t *testing.T) {
	origV, origC, origD := version.Version, version.Commit, version.Date
	t.Cleanup(func() {
		version.Version, version.Commit, version.Date = origV, origC, origD
	})

	version.Version = "v0.1.0"
	version.Commit = "abc1234"
	version.Date = "2026-12-23T00:00:00Z"

	info := version.Get()
	if info.Version != "v0.1.0" || info.Commit != "abc1234" || info.Date != "2026-12-23T00:00:00Z" ||
		info.GoVersion == "" || !strings.Contains(info.Platform, "/") {
		t.Fatalf("unexpected info: %+v", info)
	}
	if got := version.String("bowl"); got != "bowl v0.1.0 (abc1234, 2026-12-23T00:00:00Z)" {
		t.Fatalf("String() = %q", got)
	}

	version.Commit, version.Date = "", ""
	if got := version.String("bowld"); got != "bowld v0.1.0" {
		t.Fatalf("String() without commit/date = %q", got)
	}
}
