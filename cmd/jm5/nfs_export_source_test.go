package main

import (
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
)

func TestCLINFSMountSourceUsesServerExportPath(t *testing.T) {
	for _, path := range []string{
		"/jm-0123456789abcdef0123456789abcdef",
		"/jm-0123456789abcdef0123456789abcdef/Studio Media",
	} {
		source, port, err := cliNFSMountSource("127.0.0.1:12049", path)
		if err != nil {
			t.Fatalf("path %q: %v", path, err)
		}
		if source != "127.0.0.1:"+path || port != "12049" {
			t.Fatalf("source=%q port=%q, want exact export at listener port", source, port)
		}
	}
}

func TestCLINFSMountUsesCanonicalProductionOptions(t *testing.T) {
	savedCreator, savedFactory, savedCustody, savedStopping := newCLINFSMountCreator, newCLINFSCustodyController, cliNFSCustody, cliNFSStopping
	defer func() {
		newCLINFSMountCreator, newCLINFSCustodyController, cliNFSCustody, cliNFSStopping = savedCreator, savedFactory, savedCustody, savedStopping
	}()
	cliNFSCustody = nil
	cliNFSStopping = false
	newCLINFSMountCreator = func() (mountbroker.Creator, error) { return mountbroker.Creator{}, nil }
	var gotOpts string
	newCLINFSCustodyController = func(_ mountbroker.Creator, _ mountbroker.Spec, opts string, _ bool) (cliNFSController, error) {
		gotOpts = opts
		return &fakeCLICustody{}, nil
	}
	_ = mountNFS("127.0.0.1:12049", "/jm-0123456789abcdef0123456789abcdef/zpool", "/Volumes/zpool", "/meta.db")
	for _, want := range []string{"acregmin=1,acregmax=3", "acdirmin=1,acdirmax=2", "readahead=2", "mutejukebox", "dsize=1048576"} {
		if !strings.Contains(gotOpts, want) {
			t.Errorf("mount opts missing %q: %s", want, gotOpts)
		}
	}
	for _, forbid := range []string{"acregmin=3600", "acregmax=3600", "readahead=16"} {
		if strings.Contains(gotOpts, forbid) {
			t.Errorf("mount opts contain stale legacy %q: %s", forbid, gotOpts)
		}
	}
}

func TestCLINFSMountRejectsUnavailableExportBeforePrivilegedCommand(t *testing.T) {
	for _, path := range []string{"", "/", "/jm-00000000000000000000000000000000", "/jm-0123456789abcdef0123456789abcdeF"} {
		if source, port, err := cliNFSMountSource("127.0.0.1:12049", path); err == nil || source != "" || port != "" {
			t.Errorf("path %q: source=%q port=%q err=%v, want refusal", path, source, port, err)
		}
		if err := mountNFS("127.0.0.1:12049", path, "/Volumes/unused", "/unused/meta.db"); err == nil {
			t.Errorf("CLI mount accepted invalid path %q", path)
		}
	}
}

func TestCLINFSMountSourceRejectsInvalidListener(t *testing.T) {
	const path = "/jm-0123456789abcdef0123456789abcdef"
	for _, addr := range []string{"", "127.0.0.1", "127.0.0.1:0", "127.0.0.1:bad", ":12049"} {
		if source, port, err := cliNFSMountSource(addr, path); err == nil || source != "" || port != "" {
			t.Errorf("addr %q: source=%q port=%q err=%v, want refusal", addr, source, port, err)
		}
	}
}
