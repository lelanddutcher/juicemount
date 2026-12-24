//go:build darwin && cgo

package main

import (
	"io"
	"os"
	"testing"
)

// Writes one line in the way the helper does. The CI step then reads it back
// with the command of "Export Diagnostics" (app/.../Core/HelperLog.swift).
func TestSystemLogLine(t *testing.T) {
	mark := os.Getenv("JM_SYSLOG_MARK")
	if mark == "" {
		t.Skip("CI sets JM_SYSLOG_MARK and reads the line back")
	}
	newLogger(io.Discard).Printf("unmount of volume %q begins: %s", "/Volumes/Probe", mark)
}
