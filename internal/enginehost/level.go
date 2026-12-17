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
	// LevelControl (step 3) serves allowlisted control messages (1105/1106/1107)
	// through the engine socket.
	LevelControl
	// LevelMeta (step 4) serves metadata RPCs (lookup, readdir, readlink, statfs)
	// through the engine socket.
	LevelMeta
)

func (l Level) String() string {
	switch l {
	case LevelShadow:
		return "shadow"
	case LevelReads:
		return "reads"
	case LevelControl:
		return "control"
	case LevelMeta:
		return "meta"
	}
	return "fuse"
}

// laterLevels are the design's levels this build does not have yet.
var laterLevels = map[string]bool{"writes": true, "direct": true}

// ParseLevel reads a JM_ENGINE value for the levels the app wires today:
// fuse and shadow. Empty is LevelFUSE. "reads", "control", "meta" and later
// levels, and unknown words, are errors; the caller then keeps LevelFUSE. The
// app's switch moves to ParseLevelWithReads / ParseLevelWithControl /
// ParseLevelWithMeta when it wires each path.
func ParseLevel(raw string) (Level, error) { return parseLevel(raw, false, false, false) }

// ParseLevelWithReads is ParseLevel that also accepts "reads".
func ParseLevelWithReads(raw string) (Level, error) { return parseLevel(raw, true, false, false) }

// ParseLevelWithControl is ParseLevel that also accepts "reads" and "control".
func ParseLevelWithControl(raw string) (Level, error) { return parseLevel(raw, true, true, false) }

// ParseLevelWithMeta is ParseLevel that also accepts "reads", "control" and "meta".
func ParseLevelWithMeta(raw string) (Level, error) { return parseLevel(raw, true, true, true) }

func levelHint(reads, control, meta bool) string {
	if meta {
		return "fuse, shadow, reads, control or meta"
	}
	if control {
		return "fuse, shadow, reads or control"
	}
	if reads {
		return "fuse, shadow or reads"
	}
	return "fuse or shadow"
}

func parseLevel(raw string, reads, control, meta bool) (Level, error) {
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
	case "control":
		if control {
			return LevelControl, nil
		}
		return LevelFUSE, fmt.Errorf("engine level %q is not wired in this build", v)
	case "meta":
		if meta {
			return LevelMeta, nil
		}
		return LevelFUSE, fmt.Errorf("engine level %q is not wired in this build (it has %s)", v, levelHint(reads, control, meta))
	default:
		hint := levelHint(reads, control, meta)
		if laterLevels[v] {
			return LevelFUSE, fmt.Errorf("engine level %q is not in this build (it has %s)", v, hint)
		}
		return LevelFUSE, fmt.Errorf("unknown engine level %q (%s)", v, hint)
	}
}
