package version

import (
	"fmt"
	"runtime"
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
	return Info{
		Version:   Version,
		Commit:    Commit,
		Date:      Date,
		GoVersion: runtime.Version(),
		Platform:  runtime.GOOS + "/" + runtime.GOARCH,
	}
}

func String(binary string) string {
	out := fmt.Sprintf("%s %s", binary, Version)
	if Commit != "" && Date != "" {
		return fmt.Sprintf("%s (%s, %s)", out, Commit, Date)
	}
	if Commit != "" {
		return fmt.Sprintf("%s (%s)", out, Commit)
	}
	if Date != "" {
		return fmt.Sprintf("%s (%s)", out, Date)
	}
	return out
}
