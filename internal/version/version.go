package version

import (
	"runtime/debug"
	"strings"
)

var (
	Version   = "0.1.0"
	Commit    = ""
	BuildDate = ""
)

var readBuildInfo = debug.ReadBuildInfo

func resolveMetadata() (ver, commit, buildDate string) {
	ver = strings.TrimSpace(Version)
	if ver == "" {
		ver = "unknown"
	}
	commit = strings.TrimSpace(Commit)
	buildDate = strings.TrimSpace(BuildDate)

	if commit == "" || buildDate == "" {
		if info, ok := readBuildInfo(); ok && info != nil {
			for _, setting := range info.Settings {
				switch setting.Key {
				case "vcs.revision":
					if commit == "" {
						commit = strings.TrimSpace(setting.Value)
					}
				case "vcs.time":
					if buildDate == "" {
						buildDate = strings.TrimSpace(setting.Value)
					}
				}
			}
		}
	}

	return ver, commit, buildDate
}

func String() string {
	ver, commit, buildDate := resolveMetadata()

	var details []string
	if commit != "" {
		details = append(details, "commit "+commit)
	}
	if buildDate != "" {
		details = append(details, "built "+buildDate)
	}
	if len(details) == 0 {
		return ver
	}
	return ver + " (" + strings.Join(details, ", ") + ")"
}

func Format(binary string) string {
	name := strings.TrimSpace(binary)
	if name == "" {
		return String()
	}
	return name + " version " + String()
}
