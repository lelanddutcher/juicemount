package enginehost

import (
	"strings"
	"testing"
)

func TestParseLevelWiredReadsAndControl(t *testing.T) {
	for in, want := range map[string]Level{
		"":          LevelFUSE,
		"fuse":      LevelFUSE,
		" FUSE ":    LevelFUSE,
		"shadow":    LevelShadow,
		"reads":     LevelReads,
		" READS ":   LevelReads,
		"control":   LevelControl,
		" CONTROL ": LevelControl,
		"meta":      LevelMeta,
		" META ":    LevelMeta,
		"writes":    LevelWrites,
		" WRITES ":  LevelWrites,
		"direct":    LevelDirect,
		" DIRECT ":  LevelDirect,
	} {
		got, err := ParseLevel(in)
		if err != nil || got != want {
			t.Fatalf("ParseLevel(%q) = %v, %v; want %v, nil", in, got, err, want)
		}
	}

	for _, bad := range []string{"unknown"} {
		got, err := ParseLevel(bad)
		if err == nil || got != LevelFUSE {
			t.Fatalf("ParseLevel(%q) = %v, %v; want LevelFUSE and error", bad, got, err)
		}
		if !strings.Contains(err.Error(), "writes or direct") {
			t.Fatalf("ParseLevel(%q) error = %q; want hint listing writes", bad, err)
		}
	}

	// Callers capped below direct keep their exact ceiling.
	for name, parse := range map[string]func(string) (Level, error){
		"reads": ParseLevelWithReads, "control": ParseLevelWithControl,
		"meta": ParseLevelWithMeta, "writes": ParseLevelWithWrites,
	} {
		if got, err := parse("direct"); err == nil || got != LevelFUSE {
			t.Fatalf("ParseLevelWith%s(direct) = %v, %v; want LevelFUSE and error", name, got, err)
		}
	}
	// A capped caller's hint stops at its own ceiling and never offers direct.
	if _, err := ParseLevelWithWrites("bogus"); err == nil || strings.Contains(err.Error(), "direct") {
		t.Fatalf("ParseLevelWithWrites hint = %v; must not offer direct", err)
	}
	if LevelDirect.String() != "direct" {
		t.Fatalf("LevelDirect.String() = %q", LevelDirect.String())
	}
	if got, err := ParseLevelWithWrites("writes"); err != nil || got != LevelWrites {
		t.Fatalf("ParseLevelWithWrites(\"writes\") = %v, %v; want LevelWrites", got, err)
	}
	if got, err := ParseLevelWithMeta("meta"); err != nil || got != LevelMeta {
		t.Fatalf("ParseLevelWithMeta(\"meta\") = %v, %v; want LevelMeta", got, err)
	}
	if got, err := ParseLevelWithControl("control"); err != nil || got != LevelControl {
		t.Fatalf("ParseLevelWithControl(\"control\") = %v, %v; want LevelControl", got, err)
	}
	if got, err := ParseLevelWithReads("reads"); err != nil || got != LevelReads {
		t.Fatalf("ParseLevelWithReads(\"reads\") = %v, %v; want LevelReads", got, err)
	}
}
