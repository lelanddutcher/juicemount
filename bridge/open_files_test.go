package main

import (
	"testing"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

// The file service asks about the mount of this app, by the number that the kernel gave
// it. Without such a mount there is nobody to ask, and a save ends by the older rules.
func TestOpenFilesAreAskedForTheMountOfThisApp(t *testing.T) {
	globalMu.Lock()
	was := globalNFSController
	globalMu.Unlock()
	set := func(c nfsMountController) {
		globalMu.Lock()
		globalNFSController = c
		globalMu.Unlock()
	}
	t.Cleanup(func() { set(was) })

	set(nil)
	if openFilesOfVolume() != nil {
		t.Error("an answer without a mount")
	}
	mount := &mounttable.MountEntry{Path: "/Volumes/JuiceMount", Type: "nfs", FSID: [2]int32{7, 9}}
	c := &fakeNFSCustody{active: true, record: &mountbroker.Record{Mount: mount}}
	set(c)
	if openFilesOfVolume() == nil {
		t.Error("no answer for the mount of this app")
	}
	c.active = false
	if openFilesOfVolume() != nil {
		t.Error("an answer for a mount that this app gave up")
	}
	c.active, c.record = true, &mountbroker.Record{}
	if openFilesOfVolume() != nil {
		t.Error("an answer for a mount that the kernel does not have yet")
	}
	c.record = &mountbroker.Record{Mount: &mounttable.MountEntry{Path: "/Volumes/JuiceMount", Type: "nfs"}}
	if openFilesOfVolume() != nil {
		t.Error("an answer for a mount without a number")
	}
}
