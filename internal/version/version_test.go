package version

import (
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/require"
)

func restoreVersionState(t *testing.T) {
	t.Helper()
	origVersion := Version
	origCommit := Commit
	origBuildDate := BuildDate
	origReadBuildInfo := readBuildInfo
	t.Cleanup(func() {
		Version = origVersion
		Commit = origCommit
		BuildDate = origBuildDate
		readBuildInfo = origReadBuildInfo
	})
}

func TestDefaults(t *testing.T) {
	require.Equal(t, "0.1.0", Version)
	require.Empty(t, Commit)
	require.Empty(t, BuildDate)
}

func TestFormat_GivenDefaultVersionAndNoBuildInfo_ReturnsVersionOnly(t *testing.T) {
	restoreVersionState(t)
	Version = "0.1.0"
	Commit = ""
	BuildDate = ""
	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return nil, false
	}

	require.Equal(t, "0.1.0", String())
	require.Equal(t, "bowld version 0.1.0", Format("bowld"))
	require.Equal(t, "0.1.0", Format(""))
}

func TestFormat_GivenInjectedMetadata_FormatsCleanly(t *testing.T) {
	cases := []struct {
		name      string
		version   string
		commit    string
		buildDate string
		binary    string
		want      string
	}{
		{
			name:      "all_fields",
			version:   "1.2.3",
			commit:    "abc1234",
			buildDate: "2026-12-09T00:00:00Z",
			binary:    "bowld",
			want:      "bowld version 1.2.3 (commit abc1234, built 2026-12-09T00:00:00Z)",
		},
		{
			name:    "commit_only",
			version: "1.2.3",
			commit:  "abc1234",
			binary:  "bowl-guest",
			want:    "bowl-guest version 1.2.3 (commit abc1234)",
		},
		{
			name:      "build_date_only",
			version:   "1.2.3",
			buildDate: "2026-12-09T00:00:00Z",
			binary:    "bowld",
			want:      "bowld version 1.2.3 (built 2026-12-09T00:00:00Z)",
		},
		{
			name:    "empty_version_falls_back_to_unknown",
			version: "   ",
			binary:  "bowld",
			want:    "bowld version unknown",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			restoreVersionState(t)
			Version = tc.version
			Commit = tc.commit
			BuildDate = tc.buildDate
			readBuildInfo = func() (*debug.BuildInfo, bool) {
				return &debug.BuildInfo{}, true
			}

			require.Equal(t, tc.want, Format(tc.binary))
		})
	}
}

func TestFormat_GivenBuildInfoFallback_UsesVCSFieldsOnlyWhenUnset(t *testing.T) {
	restoreVersionState(t)
	Version = "0.2.0"
	Commit = ""
	BuildDate = ""
	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{
			Settings: []debug.BuildSetting{
				{Key: "vcs.revision", Value: "deadbeef"},
				{Key: "vcs.time", Value: "2026-12-08T12:34:56Z"},
			},
		}, true
	}

	require.Equal(t, "bowld version 0.2.0 (commit deadbeef, built 2026-12-08T12:34:56Z)", Format("bowld"))

	Commit = "cafebabe"
	require.Equal(t, "bowld version 0.2.0 (commit cafebabe, built 2026-12-08T12:34:56Z)", Format("bowld"))

	BuildDate = "2026-12-09T01:02:03Z"
	require.Equal(t, "bowld version 0.2.0 (commit cafebabe, built 2026-12-09T01:02:03Z)", Format("bowld"))
}
