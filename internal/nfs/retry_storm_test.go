package nfs

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// A report from a person's Mac is for just this kind of trouble. The line used to end in
// "retry-storm signature", and the export took it for one that may hold a key.
func TestTheExportForSupportKeepsTheRetryStorm(t *testing.T) {
	src, err := os.ReadFile("../../app/JuiceMount/Sources/JuiceMount/Core/CredentialMarkers.swift")
	if err != nil {
		t.Fatal(err)
	}
	list, _, _ := strings.Cut(string(src), "static func found")
	_, list, _ = strings.Cut(list, "markers")
	words := regexp.MustCompile(`"([^"\n]+)"`).FindAllStringSubmatch(regexp.MustCompile(`(?m)//.*$`).ReplaceAllString(strings.ReplaceAll(list, `"://"`, ""), ""), -1)
	if len(words) < 15 {
		t.Fatalf("only %d words found in the list", len(words))
	}
	for _, w := range words {
		if strings.Contains(strings.ToLower(retryStorm), w[1]) {
			t.Errorf("the export leaves this line out for the word %q: %s", w[1], retryStorm)
		}
	}
}
