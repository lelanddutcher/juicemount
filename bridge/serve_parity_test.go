package main

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/internal/nfsexport"
	"github.com/lelanddutcher/juicemount/internal/serve"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

func TestServeParityNFSMountOptsDefaultsAndOverrides(t *testing.T) {
	cases := []struct {
		name         string
		port         string
		acreg        string
		acdir        string
		legacyActime string
		wantOpts     []string
	}{
		{
			name: "defaults",
			port: "11049",
			wantOpts: []string{
				"port=11049",
				"mountport=11049",
				"mutejukebox",
				"nonegnamecache",
				"nordirplus",
				"dsize=1048576",
				fmt.Sprintf("readahead=%d", netprofile.Default().NFSReadahead()),
				"acregmin=1",
				"acregmax=3",
				"acdirmin=1",
				"acdirmax=2",
			},
		},
		{
			name:  "valid-acreg",
			port:  "12049",
			acreg: "2,5",
			wantOpts: []string{
				"acregmin=2",
				"acregmax=5",
				"acdirmin=1",
				"acdirmax=2",
			},
		},
		{
			name:  "valid-acreg-with-spaces",
			port:  "12049",
			acreg: " 3600 , 3600 ",
			wantOpts: []string{
				"acregmin=3600",
				"acregmax=3600",
				"acdirmin=1",
				"acdirmax=2",
			},
		},
		{
			name:  "valid-acdir",
			port:  "12049",
			acdir: "2,4",
			wantOpts: []string{
				"acregmin=1",
				"acregmax=3",
				"acdirmin=2",
				"acdirmax=4",
			},
		},
		{
			name:  "valid-acreg-and-acdir",
			port:  "12049",
			acreg: "2,6",
			acdir: " 1 , 4 ",
			wantOpts: []string{
				"acregmin=2",
				"acregmax=6",
				"acdirmin=1",
				"acdirmax=4",
			},
		},
		{
			name:         "legacy-actimeo-overrides-acreg-and-acdir",
			port:         "12049",
			acreg:        "2,5",
			acdir:        "2,4",
			legacyActime: "1",
			wantOpts: []string{
				"actimeo=3600",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("JM_NFS_ACREG", tc.acreg)
			t.Setenv("JM_NFS_ACDIR", tc.acdir)
			t.Setenv("JM_NFS_LEGACY_ACTIMEO", tc.legacyActime)

			got := nfsMountOpts(tc.port)
			want := serve.NFSMountOpts(tc.port)
			if got != want {
				t.Fatalf("nfsMountOpts(%q) = %q, want exact serve.NFSMountOpts parity %q", tc.port, got, want)
			}
			for _, opt := range tc.wantOpts {
				if !hasOpt(got, opt) {
					t.Errorf("opts missing %q: %s", opt, got)
				}
			}
			if tc.legacyActime == "1" {
				if strings.Contains(got, "acregmin=") || strings.Contains(got, "acdirmin=") {
					t.Errorf("JM_NFS_LEGACY_ACTIMEO=1 must replace acreg/acdir: %s", got)
				}
			}
		})
	}
}

func TestServeParityNFSMountOptsRejectsMalformedAndInjection(t *testing.T) {
	badInputs := []string{
		"1",
		"1,2,3",
		"1,2,soft",
		"1,2,evil=1",
		"a,b",
		"1,x",
		"-1,2",
		"5,1",
		"1.5,3",
		" , ",
	}

	for _, bad := range badInputs {
		t.Run("acreg/"+bad, func(t *testing.T) {
			t.Setenv("JM_NFS_ACREG", bad)
			t.Setenv("JM_NFS_ACDIR", "")
			t.Setenv("JM_NFS_LEGACY_ACTIMEO", "")

			got := nfsMountOpts("12049")
			want := serve.NFSMountOpts("12049")
			if got != want {
				t.Fatalf("nfsMountOpts parity mismatch for bad JM_NFS_ACREG=%q:\ngot:  %s\nwant: %s", bad, got, want)
			}
			if !hasOpt(got, "acregmin=1") || !hasOpt(got, "acregmax=3") ||
				hasOpt(got, "soft") || strings.Contains(got, "evil=") {
				t.Errorf("malformed JM_NFS_ACREG=%q leaked into opts: %s", bad, got)
			}
		})

		t.Run("acdir/"+bad, func(t *testing.T) {
			t.Setenv("JM_NFS_ACREG", "")
			t.Setenv("JM_NFS_ACDIR", bad)
			t.Setenv("JM_NFS_LEGACY_ACTIMEO", "")

			got := nfsMountOpts("12049")
			want := serve.NFSMountOpts("12049")
			if got != want {
				t.Fatalf("nfsMountOpts parity mismatch for bad JM_NFS_ACDIR=%q:\ngot:  %s\nwant: %s", bad, got, want)
			}
			if !hasOpt(got, "acdirmin=1") || !hasOpt(got, "acdirmax=2") ||
				hasOpt(got, "soft") || strings.Contains(got, "evil=") {
				t.Errorf("malformed JM_NFS_ACDIR=%q leaked into opts: %s", bad, got)
			}
		})
	}
}

func TestServeParityDefaultFreeSpaceRatio(t *testing.T) {
	if serve.DefaultFreeSpaceRatio != "0.01" {
		t.Fatalf("serve.DefaultFreeSpaceRatio = %q, want %q", serve.DefaultFreeSpaceRatio, "0.01")
	}
	cfg := serve.Config{
		RedisURL: "redis://127.0.0.1:6379",
		FUSEPath: "/tmp/jm-fuse",
		DataDir:  t.TempDir(),
	}
	if err := cfg.Normalize(); err != nil {
		t.Fatalf("serve.Config.Normalize: %v", err)
	}
	if cfg.FreeSpaceRatio != serve.DefaultFreeSpaceRatio {
		t.Fatalf("normalized FreeSpaceRatio = %q, want %q", cfg.FreeSpaceRatio, serve.DefaultFreeSpaceRatio)
	}
}

func TestServeParityNFSExportPath(t *testing.T) {
	const tok = "0123456789abcdef0123456789abcdef"

	cases := []struct {
		path      string
		wantValid bool
	}{
		{"/jm-" + tok, true},
		{"/jm-" + tok + "/Studio Media", true},
		{"", false},
		{"/", false},
		{"/jm-00000000000000000000000000000000", false},
		{"/jm-" + tok + "/a,b", false},
		{"/jm-" + tok + "/../etc", false},
	}

	for _, tc := range cases {
		_, _, parsedOK := nfsexport.ParseExportPath(tc.path)
		bridgeOK := validNFSExportPath(tc.path)
		if parsedOK != tc.wantValid || bridgeOK != tc.wantValid {
			t.Errorf("export path %q: nfsexport.ParseExportPath=%v validNFSExportPath=%v want=%v",
				tc.path, parsedOK, bridgeOK, tc.wantValid)
		}
		_, _, err := nfsMountArgs("127.0.0.1:12049", tc.path)
		if (err == nil) != tc.wantValid {
			t.Errorf("nfsMountArgs(%q) err=%v, wantValid=%v", tc.path, err, tc.wantValid)
		}
	}

	store, err := metadata.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	srv := jmnfs.NewServer(nfsServerConfig(ServerConfig{VolumeName: "Studio Media"}), store)
	defer srv.Handler().StopHandler()

	exportPath := srv.ExportPath()
	gotTok, gotSeg, ok := nfsexport.ParseExportPath(exportPath)
	if !ok || gotTok == "" || gotSeg != "Studio Media" {
		t.Fatalf("nfsexport.ParseExportPath(%q) = (%q, %q, %v), want valid Studio Media", exportPath, gotTok, gotSeg, ok)
	}
	if !validNFSExportPath(exportPath) {
		t.Fatalf("validNFSExportPath rejected server export %q", exportPath)
	}
	source, opts, err := nfsMountArgs("127.0.0.1:12049", exportPath)
	if err != nil {
		t.Fatalf("nfsMountArgs(%q): %v", exportPath, err)
	}
	if source != "127.0.0.1:"+exportPath {
		t.Fatalf("source = %q, want %q", source, "127.0.0.1:"+exportPath)
	}
	if opts != serve.NFSMountOpts("12049") {
		t.Fatalf("opts = %q, want serve.NFSMountOpts(%q) = %q", opts, "12049", serve.NFSMountOpts("12049"))
	}
}
