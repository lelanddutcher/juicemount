package main

import (
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

func TestNFSMountArgsUseServerExportPath(t *testing.T) {
	const path = "/jm-0123456789abcdef0123456789abcdef"
	source, opts, err := nfsMountArgs("127.0.0.1:12049", path)
	if err != nil {
		t.Fatal(err)
	}
	if source != "127.0.0.1:"+path || strings.HasSuffix(source, ":/") {
		t.Fatalf("mount source = %q, want exact server export", source)
	}
	if !hasOpt(opts, "port=12049") || !hasOpt(opts, "mountport=12049") {
		t.Fatalf("mount options lost listener port: %q", opts)
	}
}

func TestNFSMountArgsRejectLegacyAndMalformedExports(t *testing.T) {
	for _, path := range []string{
		"", "/", "/jm-", "/jm-00000000000000000000000000000000", "/jm-0123456789abcdef0123456789abcde",
		"/jm-0123456789abcdef0123456789abcdef/", "/jm-0123456789abcdef0123456789abcdeF",
		"/jm-0123456789abcdef0123456789abcdeg",
	} {
		if source, opts, err := nfsMountArgs("127.0.0.1:12049", path); err == nil || source != "" || opts != "" {
			t.Errorf("path %q: source=%q opts=%q err=%v, want refusal", path, source, opts, err)
		}
		if err := mountNFSWithPrompt("127.0.0.1:12049", path, "/Volumes/unused"); err == nil {
			t.Errorf("interactive mount accepted invalid path %q", path)
		}
		if err := mountNFSNonInteractive("127.0.0.1:12049", path, "/Volumes/unused"); err == nil {
			t.Errorf("unattended mount accepted invalid path %q", path)
		}
	}
}

func TestNFSMountArgsRejectInvalidListenerBeforeMount(t *testing.T) {
	const path = "/jm-0123456789abcdef0123456789abcdef"
	for _, addr := range []string{"", "127.0.0.1", "127.0.0.1:0", "127.0.0.1:bad", ":12049"} {
		if source, opts, err := nfsMountArgs(addr, path); err == nil || source != "" || opts != "" {
			t.Errorf("addr %q: source=%q opts=%q err=%v, want refusal", addr, source, opts, err)
		}
	}
}

func TestValidNFSExportPath(t *testing.T) {
	const tok = "0123456789abcdef0123456789abcdef"

	for _, valid := range []string{
		"/jm-" + tok,
		"/jm-" + tok + "/zpool-dev",
		"/jm-" + tok + "/Studio Media",
		"/jm-" + tok + "/" + strings.Repeat("a", 64),
	} {
		if !validNFSExportPath(valid) {
			t.Errorf("validNFSExportPath(%q) = false, want true", valid)
		}
		source, opts, err := nfsMountArgs("127.0.0.1:12049", valid)
		if err != nil || source != "127.0.0.1:"+valid || !hasOpt(opts, "port=12049") {
			t.Errorf("nfsMountArgs(%q) = (%q, %q, %v), want valid source+opts", valid, source, opts, err)
		}
	}

	for _, invalid := range []string{
		"", "/", "/jm-",
		"/jm-00000000000000000000000000000000",
		"/jm-00000000000000000000000000000000/zpool",
		"/jm-0123456789abcdef0123456789abcde",
		"/jm-0123456789abcdef0123456789abcdeF/zpool",
		"/jm-0123456789abcdef0123456789abcdeg/zpool",
		"/jm-" + tok + "/",
		"/jm-" + tok + "//zpool",
		"/jm-" + tok + "/a/b",
		"/jm-" + tok + "/.",
		"/jm-" + tok + "/..",
		"/jm-" + tok + "/../etc",
		"/jm-" + tok + `/a\b`,
		"/jm-" + tok + "/a\x00b",
		"/jm-" + tok + "/a\nb",
		"/jm-" + tok + "/a\x7fb",
		"/jm-" + tok + "/   ",
		"/jm-" + tok + "/ lead",
		"/jm-" + tok + "/trail ",
		"/jm-" + tok + "/" + strings.Repeat("a", 65),
		"/jm-" + tok + "/bad\xffname",
	} {
		if validNFSExportPath(invalid) {
			t.Errorf("validNFSExportPath(%q) = true, want false", invalid)
		}
	}
}

func TestNFSServerConfigExportPathWiring(t *testing.T) {
	store, err := metadata.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	for _, tc := range []struct {
		name       string
		cfg        ServerConfig
		wantSuffix string
		wantBare   bool
	}{
		{
			name:       "mountpoint-basename-fallback",
			cfg:        ServerConfig{MountPoint: "/Volumes/zpool-dev"},
			wantSuffix: "/zpool-dev",
		},
		{
			name:       "explicit-volume-name",
			cfg:        ServerConfig{VolumeName: "Studio Media", MountPoint: "/Users/alice/mnt"},
			wantSuffix: "/Studio Media",
		},
		{
			name:     "hostile-volume-name-falls-back-bare",
			cfg:      ServerConfig{VolumeName: "../etc", MountPoint: "/Volumes/zpool-dev"},
			wantBare: true,
		},
		{
			name:     "empty-config-stays-bare",
			cfg:      ServerConfig{},
			wantBare: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := jmnfs.NewServer(nfsServerConfig(tc.cfg), store)
			defer srv.Handler().StopHandler()
			exportPath := srv.ExportPath()
			if !validNFSExportPath(exportPath) {
				t.Fatalf("ExportPath() = %q failed validNFSExportPath", exportPath)
			}
			tok, ok := mountbroker.ExportToken(exportPath)
			if !ok || len(tok) != 32 {
				t.Fatalf("ExportToken(%q) = (%q, %v), want 32-char token", exportPath, tok, ok)
			}
			if tc.wantBare {
				if exportPath != "/jm-"+tok {
					t.Fatalf("ExportPath() = %q, want bare /jm-%s", exportPath, tok)
				}
			} else {
				if exportPath != "/jm-"+tok+tc.wantSuffix {
					t.Fatalf("ExportPath() = %q, want /jm-%s%s", exportPath, tok, tc.wantSuffix)
				}
			}
			source, _, err := nfsMountArgs("127.0.0.1:12049", exportPath)
			if err != nil {
				t.Fatalf("nfsMountArgs(%q): %v", exportPath, err)
			}
			spec := mountbroker.Spec{
				MountPath:    "/Volumes/zpool-dev",
				Source:       source,
				Endpoint:     "127.0.0.1:12049",
				ExportPath:   exportPath,
				MetadataPath: "/private/meta.db",
			}
			if err := spec.Validate(); err != nil {
				t.Fatalf("mountbroker.Spec.Validate() failed for %q: %v", exportPath, err)
			}
		})
	}
}
