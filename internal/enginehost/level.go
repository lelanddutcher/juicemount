// Package enginehost starts, watches, restarts and stops the engine helper
// (`juicefs jm-engine`, JuiceFS patch 0037) and talks to it over its private
// Unix socket.
//
// Step 1 of engine-direct ("shadow"): the helper runs read-only with no
// cache beside the unchanged macFUSE path. Only health passes through the
// socket (hello, ping, stats, getattr, shutdown). No user data does.
package enginehost

import (
	"fmt"
	"strings"
)

// Level is the JM_ENGINE switch. Levels above Reads arrive in later steps.
type Level int

const (
	// LevelFUSE is today's behaviour: no helper. The default.
	LevelFUSE Level = iota
	// LevelShadow runs an idle, read-only helper beside juicefs mount.
	LevelShadow
	// LevelReads (step 2) serves reads and prefetch through the engine
	// socket inside `juicefs mount` (Door), beside the kernel mount.
	LevelReads
)

func (l Level) String() string {
	switch l {
	case LevelShadow:
		return "shadow"
	case LevelReads:
		return "reads"
	}
	return "fuse"
}

// laterLevels are the design's levels this build does not have yet.
var laterLevels = map[string]bool{"control": true, "meta": true, "writes": true, "direct": true}

// ParseLevel reads a JM_ENGINE value for the levels the app wires today:
// fuse and shadow. Empty is LevelFUSE. "reads" and later levels, and unknown
// words, are errors; the caller then keeps LevelFUSE. The app's switch moves
// to ParseLevelWithReads when it wires the Door (next step).
func ParseLevel(raw string) (Level, error) { return parseLevel(raw, false) }

// ParseLevelWithReads is ParseLevel that also accepts "reads".
func ParseLevelWithReads(raw string) (Level, error) { return parseLevel(raw, true) }

func parseLevel(raw string, reads bool) (Level, error) {
	switch v := strings.ToLower(strings.TrimSpace(raw)); v {
	case "", "fuse":
		return LevelFUSE, nil
	case "shadow":
		return LevelShadow, nil
	case "reads":
		if reads {
			return LevelReads, nil
		}
		return LevelFUSE, fmt.Errorf("engine level %q is not wired in this build", v)
	default:
		hint := "fuse or shadow"
		if reads {
			hint = "fuse, shadow or reads"
		}
		if laterLevels[v] {
			return LevelFUSE, fmt.Errorf("engine level %q is not in this build (it has %s)", v, hint)
		}
		return LevelFUSE, fmt.Errorf("unknown engine level %q (%s)", v, hint)
	}
}
