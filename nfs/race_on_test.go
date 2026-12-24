//go:build race

package nfs

// raceEnabled: tests that go through every case take each third one, because the race
// detector makes them ten times slower. The other CI job runs all of them.
const raceEnabled = true
