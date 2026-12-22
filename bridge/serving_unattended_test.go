//go:build !serviceclient

package main

import (
	"testing"

	"github.com/lelanddutcher/juicemount/internal/version"
)

// The mount folder is gone after a restart, so mounting needs an administrator.
// The service alone never asks; the volume waits for the app, which does.
func TestServiceNeverAsksForAnAdministratorWithoutTheApp(t *testing.T) {
	for name, end := range map[string]func(*simMac){
		"restart":            func(m *simMac) { m.quit(); m.reboot() },
		"power loss":         func(m *simMac) { m.reboot() },
		"power loss, update": func(m *simMac) { m.reboot(); version.Commit += "-next" },
	} {
		t.Run(name, func(t *testing.T) {
			m := newSimMac(t)
			m.launch()
			end(m)
			m.newProcess()
			m.folderGone = true
			m.serviceStart()
			if m.prompts != 0 || m.mounted() || recoveryStatus() != recoveryWaitsForApp {
				t.Fatalf("without the app: prompts=%d mounted=%v status=%s", m.prompts, m.mounted(), recoveryStatus())
			}
			m.launch()
			m.settled()
			if m.prompts != 1 || !m.mounted() {
				t.Fatalf("with the app: prompts=%d mounted=%v", m.prompts, m.mounted())
			}
			m.call("is-running")
			m.settled()
			if m.prompts != 1 || recoveryStatus() == recoveryWaitsForApp {
				t.Fatalf("asked again: prompts=%d status=%s", m.prompts, recoveryStatus())
			}
		})
	}
}

// Quitting the app, or asking what to do about it, is not the app opening.
func TestQuitDoesNotAnswerAWaitingVolume(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	m.reboot()
	m.newProcess()
	m.folderGone = true
	m.serviceStart()
	m.quit()
	m.settled()
	if m.prompts != 0 || m.mounted() {
		t.Fatalf("Quit asked for an administrator: prompts=%d mounted=%v", m.prompts, m.mounted())
	}
}
