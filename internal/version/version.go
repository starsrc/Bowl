package version

import (
	"fmt"
	"runtime"
	"runtime/debug"
)

var (
	Version = "dev"
	Commit  = ""
	Date    = ""
)

type Info struct {
	Version   string `json:"version"`
	Commit    string `json:"commit,omitempty"`
	Date      string `json:"date,omitempty"`
	GoVersion string `json:"go_version"`
	Platform  string `json:"platform"`
}

func Get() Info {
	v := Version
	if v == "" {
		v = "dev"
	}
	c := Commit
	d := Date
	if info, ok := debug.ReadBuildInfo(); ok {
		if v == "dev" && info.Main.Version != "" && info.Main.Version != "(devel)" {
			v = info.Main.Version
		}
		if c == "" || d == "" {
			for _, s := range info.Settings {
				switch s.Key {
				case "vcs.revision":
					if c == "" {
						if len(s.Value) > 12 {
							c = s.Value[:12]
						} else {
							c = s.Value
						}
					}
				case "vcs.time":
					if d == "" {
						d = s.Value
					}
				}
			}
		}
	}
	return Info{
		Version:   v,
		Commit:    c,
		Date:      d,
		GoVersion: runtime.Version(),
		Platform:  runtime.GOOS + "/" + runtime.GOARCH,
	}
}

func String(binary string) string {
	info := Get()
	out := fmt.Sprintf("%s %s", binary, info.Version)
	if info.Commit != "" {
		out += fmt.Sprintf(" (%s", info.Commit)
		if info.Date != "" {
			out += ", " + info.Date
		}
		out += ")"
	} else if info.Date != "" {
		out += fmt.Sprintf(" (%s)", info.Date)
	}
	return out
}
