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
	// LevelWrites (step 5) serves write and namespace-mutation RPCs through
	// the engine socket.
	LevelWrites
	// LevelDirect (step 6) runs the standalone helper with no macFUSE mount:
	// every operation goes through the engine socket (StartDirect).
	LevelDirect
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
	case LevelWrites:
		return "writes"
	case LevelDirect:
		return "direct"
	}
	return "fuse"
}

// NeedsDoor reports whether l uses the engine socket inside the `juicefs mount`
// that the serving process started itself.
func (l Level) NeedsDoor() bool { return l >= LevelReads && l < LevelDirect }

// ParseLevel reads a JM_ENGINE value for the levels the app wires today:
// fuse, shadow, reads, control, meta, writes and direct. Empty is LevelFUSE.
// Unknown words are errors; the caller refuses to start. The WithX
// variants stop below direct, so a caller capped there keeps its ceiling.
func ParseLevel(raw string) (Level, error) { return parseLevel(raw, true, true, true, true, true) }

// ParseLevelWithReads is ParseLevel that also accepts "reads".
func ParseLevelWithReads(raw string) (Level, error) { return parseLevel(raw, true, false, false, false, false) }

// ParseLevelWithControl is ParseLevel that also accepts "reads" and "control".
func ParseLevelWithControl(raw string) (Level, error) {
	return parseLevel(raw, true, true, false, false, false)
}

// ParseLevelWithMeta is ParseLevel that also accepts "reads", "control" and "meta".
func ParseLevelWithMeta(raw string) (Level, error) { return parseLevel(raw, true, true, true, false, false) }

// ParseLevelWithWrites is ParseLevel that also accepts "reads", "control", "meta" and "writes".
func ParseLevelWithWrites(raw string) (Level, error) { return parseLevel(raw, true, true, true, true, false) }

func levelHint(reads, control, meta, writes, direct bool) string {
	if direct {
		return "fuse, shadow, reads, control, meta, writes or direct"
	}
	if writes {
		return "fuse, shadow, reads, control, meta or writes"
	}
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

func parseLevel(raw string, reads, control, meta, writes, direct bool) (Level, error) {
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
		return LevelFUSE, fmt.Errorf("engine level %q is not wired in this build (it has %s)", v, levelHint(reads, control, meta, writes, direct))
	case "direct":
		if direct {
			return LevelDirect, nil
		}
		return LevelFUSE, fmt.Errorf("engine level %q is not wired in this build (it has %s)", v, levelHint(reads, control, meta, writes, direct))
	case "writes":
		if writes {
			return LevelWrites, nil
		}
		return LevelFUSE, fmt.Errorf("engine level %q is not wired in this build (it has %s)", v, levelHint(reads, control, meta, writes, direct))
	default:
		hint := levelHint(reads, control, meta, writes, direct)
		return LevelFUSE, fmt.Errorf("unknown engine level %q (%s)", v, hint)
	}
}
