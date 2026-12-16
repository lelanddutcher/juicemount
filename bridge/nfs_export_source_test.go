package main

import (
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/nfsexport"
	"github.com/lelanddutcher/juicemount/internal/unmountd"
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
		"/jm-" + tok + "/Caf\u00e9",
		"/jm-" + tok + "/Cafe\u0301",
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
		"/jm-" + tok + "/Edit:2026",
		"/jm-" + tok + "/a,b",
		"/jm-" + tok + "/a;b",
		"/jm-" + tok + "/a@b",
		"/jm-" + tok + "/a%20b",
		"/jm-" + tok + "/\u202Eevil",
		"/jm-" + tok + "/\u200B",
		"/jm-" + tok + "/a\u2028b",
		"/jm-" + tok + "/a\u2029b",
		"/jm-" + tok + "/a\u00a0b",
		"/jm-" + tok + "/\u0301abc",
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
			name:       "separator-volume-name-sanitized",
			cfg:        ServerConfig{VolumeName: "Edit:2026", MountPoint: "/Volumes/zpool-dev"},
			wantSuffix: "/Edit-2026",
		},
		{
			name:       "empty-sanitized-volume-falls-back-to-mountpoint",
			cfg:        ServerConfig{VolumeName: "///", MountPoint: "/Volumes/zpool-dev"},
			wantSuffix: "/zpool-dev",
		},
		{
			name:       "dotdot-volume-falls-back-to-mountpoint",
			cfg:        ServerConfig{VolumeName: "..", MountPoint: "/Volumes/zpool-dev"},
			wantSuffix: "/zpool-dev",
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

// TestValidNFSExportCrossPackageAgreement verifies nfs, mountbroker, bridge,
// and unmountd enforce the exact same display-name character set.
func TestValidNFSExportCrossPackageAgreement(t *testing.T) {
	tok := strings.Repeat("0123456789abcdef", 2)
	store, err := metadata.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	vectors := []struct {
		name      string
		segment   string
		wantValid bool
		wantSan   string
	}{
		{"normal-hyphen", "zpool-dev", true, "zpool-dev"},
		{"normal-space", "Studio Media", true, "Studio Media"},
		{"cafe-nfc", "Caf\u00e9", true, "Caf\u00e9"},
		{"cafe-nfd", "Cafe\u0301", true, "Cafe\u0301"},
		{"colon", "Edit:2026", false, "Edit-2026"},
		{"comma", "a,b", false, "a-b"},
		{"semicolon", "a;b", false, "a-b"},
		{"at", "a@b", false, "a-b"},
		{"percent", "a%20b", false, "a-20b"},
		{"bidi-rlo", "\u202Eevil", false, "evil"},
		{"zwsp", "\u200B", false, ""},
		{"line-sep", "a\u2028b", false, "a-b"},
		{"para-sep", "a\u2029b", false, "a-b"},
		{"nbsp", "a\u00a0b", false, "a-b"},
		{"standalone-mark", "\u0301abc", false, "abc"},
		{"traversal", "../etc", false, "etc"},
		{"slash", "a/b", false, "a-b"},
		{"slashes-only", "///", false, ""},
		{"dot", ".", false, ""},
		{"dotdot", "..", false, ""},
		{"nul", "a\x00b", false, "a-b"},
		{"newline", "a\nb", false, "a-b"},
		{"overlong", strings.Repeat("a", 80), false, strings.Repeat("a", 64)},
	}

	verifyUnmountd := func(token, source string) bool {
		fsid := unmountd.FSID{0x1a000031, 0x31}
		r := unmountd.Receipt{
			Version:     1,
			UID:         501,
			Boot:        "boot-1",
			OpID:        "op1",
			Type:        unmountd.TypeNFS,
			FSID:        fsid,
			Token:       token,
			MntOnName:   "/Volumes/zpool",
			MntFromName: source,
			CreatedAt:   time.Unix(1_800_000_000, 0).UTC(),
		}
		snap := unmountd.Snapshot{
			Boot: "boot-1",
			Entries: []unmountd.Entry{
				{FSID: fsid, Owner: 501, Type: "nfs", MntOnName: "/Volumes/zpool", MntFromName: source},
			},
		}
		v := unmountd.Verify(r, unmountd.Caller{UID: 501, Role: unmountd.RoleService}, snap)
		return v.Kind == unmountd.VerdictAct
	}

	for _, tc := range vectors {
		t.Run(tc.name, func(t *testing.T) {
			rawExport := "/jm-" + tok + "/" + tc.segment
			rawSource := "127.0.0.1:" + rawExport

			gotBridge := validNFSExportPath(rawExport)
			_, gotBroker := mountbroker.ExportToken(rawExport)
			gotUnmountd := verifyUnmountd(tok, rawSource)
			gotShared := nfsexport.ValidSegment(tc.segment)

			if gotBridge != tc.wantValid || gotBroker != tc.wantValid || gotUnmountd != tc.wantValid || gotShared != tc.wantValid {
				t.Fatalf("validator disagreement on %q: shared=%v bridge=%v mountbroker=%v unmountd=%v want=%v",
					tc.segment, gotShared, gotBridge, gotBroker, gotUnmountd, tc.wantValid)
			}

			// Verify nfs server sanitization always yields an export accepted by every layer.
			srv := jmnfs.NewServer(jmnfs.Config{VolumeName: tc.segment}, store)
			defer srv.Handler().StopHandler()
			gotExport := srv.ExportPath()
			sanTok, sanSeg, ok := nfsexport.ParseExportPath(gotExport)
			if !ok || sanSeg != tc.wantSan {
				t.Fatalf("nfs ExportPath(%q) = %q (seg=%q ok=%v), want seg=%q", tc.segment, gotExport, sanSeg, ok, tc.wantSan)
			}
			sanSource := "127.0.0.1:" + gotExport
			if !validNFSExportPath(gotExport) {
				t.Fatalf("bridge rejected sanitized export %q", gotExport)
			}
			if brokerTok, ok := mountbroker.ExportToken(gotExport); !ok || brokerTok != sanTok {
				t.Fatalf("mountbroker rejected sanitized export %q", gotExport)
			}
			if !verifyUnmountd(sanTok, sanSource) {
				t.Fatalf("unmountd rejected sanitized source %q", sanSource)
			}
		})
	}
}
