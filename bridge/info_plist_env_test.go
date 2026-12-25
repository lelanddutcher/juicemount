package main

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The packaged app's Info.plist LSEnvironment reaches the GUI process, and
// servingConfiguration refuses any JM_ variable outside servingGUIEnvAllowed.
// An entry here that the service rejects makes every packaged launch fail
// (H-12, 2026-10-06).
func TestInfoPlistEnvironmentIsAcceptedByServingService(t *testing.T) {
	raw, err := os.ReadFile("../app/JuiceMount/Resources/Info.plist")
	if err != nil {
		t.Fatal(err)
	}
	plist := string(raw)
	start := strings.Index(plist, "<key>LSEnvironment</key>")
	if start < 0 {
		return
	}
	end := strings.Index(plist[start:], "</dict>")
	if end < 0 {
		t.Fatal("unterminated LSEnvironment dict")
	}
	for _, m := range regexp.MustCompile(`<key>([^<]+)</key>`).FindAllStringSubmatch(plist[start:start+end], -1) {
		key := m[1]
		if key == "LSEnvironment" || !strings.HasPrefix(key, "JM_") {
			continue
		}
		if !servingGUIEnvAllowed[key] {
			t.Errorf("Info.plist LSEnvironment sets %s, which the serving service refuses; every packaged Start would fail", key)
		}
	}
}

// The refusal names every variable that is in the way, and the app finds the
// names behind words that both sides know.
func TestStartNamesTheEnvironmentVariablesItRefuses(t *testing.T) {
	swift, err := os.ReadFile("../app/JuiceMount/Sources/JuiceMount/Core/LifecycleDecisions.swift")
	if err != nil {
		t.Fatal(err)
	}
	prefix := regexp.MustCompile(`environmentPrefix = "([^"]+)"`).FindSubmatch(swift)
	if prefix == nil {
		t.Fatal("the app does not know the words of the refusal")
	}
	t.Setenv("JM_ZZ_UNKNOWN", "1")
	t.Setenv("JM_AA_UNKNOWN", "x=y")
	t.Setenv("JM_EMPTY_UNKNOWN", "")
	t.Setenv("JM_NFS_DEADTIMEOUT", "0")
	_, err = servingConfiguration(`{}`)
	if err == nil || !strings.HasPrefix(err.Error(), string(prefix[1])) {
		t.Fatalf("the refusal does not begin with %q: %v", prefix[1], err)
	}
	names := strings.Split(strings.TrimPrefix(err.Error(), string(prefix[1])), ", ")
	if !slices.IsSorted(names) || !slices.Contains(names, "JM_ZZ_UNKNOWN") || !slices.Contains(names, "JM_AA_UNKNOWN") ||
		slices.Contains(names, "JM_EMPTY_UNKNOWN") || slices.Contains(names, "JM_NFS_DEADTIMEOUT") {
		t.Fatalf("names: %q", names)
	}
}

// docs/mount-folder.md tells people to set JM_NFS_DEADTIMEOUT with launchctl,
// which gives it to the app too.
func TestTheDocumentedVariableDoesNotStopTheStart(t *testing.T) {
	doc, err := os.ReadFile("../docs/mount-folder.md")
	if err != nil {
		t.Fatal(err)
	}
	found := regexp.MustCompile(`launchctl setenv (JM_\w+)`).FindAllSubmatch(doc, -1)
	if len(found) == 0 {
		t.Fatal("the document names no variable")
	}
	for _, m := range found {
		if err := unsupportedServingEnv([]string{string(m[1]) + "=0"}); err != nil {
			t.Errorf("%s: %v", m[1], err)
		}
	}
}
