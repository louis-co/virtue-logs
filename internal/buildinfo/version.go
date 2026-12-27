// Package buildinfo identifies the implementation independently of wire,
// storage and compatibility versions.
package buildinfo

import "runtime/debug"

const Release = "0.1.0"

// revision is set by the archive builder when the build has no .git directory.
var revision string

var Version = version()

func version() string {
	ref := revision
	dirty := false
	if ref == "" {
		if info, ok := debug.ReadBuildInfo(); ok {
			for _, item := range info.Settings {
				switch item.Key {
				case "vcs.revision":
					ref = item.Value
				case "vcs.modified":
					dirty = item.Value == "true"
				}
			}
		}
	}
	if len(ref) < 12 {
		return Release
	}
	v := Release + "+" + ref[:12]
	if dirty {
		v += ".modified"
	}
	return v
}
