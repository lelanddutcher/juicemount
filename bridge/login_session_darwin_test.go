//go:build darwin

package main

import (
	"strings"
	"testing"
)

func TestLoginSessionIsKnownAndStable(t *testing.T) {
	first := nativeLoginSession()
	boot, session, ok := strings.Cut(first, "/")
	if !ok || boot == "" || session == "" || first != nativeLoginSession() {
		t.Fatalf("login session %q", first)
	}
}
