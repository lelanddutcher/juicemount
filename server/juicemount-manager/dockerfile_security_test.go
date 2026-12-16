package juicemountmanager

import (
	"os"
	"strings"
	"testing"
)

func TestManagerDoesNotExposeAdminKeyInArgv(t *testing.T) {
	for _, name := range []string{"Dockerfile", "Dockerfile.binary-only"} {
		t.Run(name, func(t *testing.T) {
			src, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}

			// The binary already defaults --admin-key from JM_ADMIN_KEY.
			// Expanding the secret into the entrypoint command copies it into
			// /proc/<pid>/cmdline and docker top output, where it is no longer
			// an environment-only credential.
			if strings.Contains(string(src), "--admin-key=") {
				t.Fatalf("%s must keep JM_ADMIN_KEY out of process arguments", name)
			}
			if strings.Contains(string(src), `-H "X-JuiceMount-Admin-Key: $JM_ADMIN_KEY"`) {
				t.Fatalf("%s must stream the healthcheck auth header over stdin instead of placing JM_ADMIN_KEY in curl argv", name)
			}
			if !strings.Contains(string(src), "curl --config -") {
				t.Fatalf("%s healthcheck must read its auth header from stdin", name)
			}
		})
	}
}

func TestManagerImageRequiresExactMultiArchReleaseIdentity(t *testing.T) {
	src, err := os.ReadFile("Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	s := string(src)
	for _, forbidden := range []string{"ARG JM_COMMIT=unknown", "ARG JM_VERSION=0.5.0", "headscale_0.29.3_linux_amd64"} {
		if strings.Contains(s, forbidden) {
			t.Fatalf("manager image retains non-release or single-architecture value %q", forbidden)
		}
	}
	for _, required := range []string{
		`grep -Eq '^[0-9a-f]{40}$'`,
		`juicemount-manager --build-info`,
		"ARG TARGETARCH",
		"linux_${TARGETARCH}",
	} {
		if !strings.Contains(s, required) {
			t.Fatalf("manager image is missing release contract %q", required)
		}
	}
}

// The Manager links the JuiceFS metadata client (smart folders, standalone
// mode). Its CGO-free build only compiles with the non-Redis engines tagged
// out; without the tags the image build fails on sqlite.
func TestManagerBuildTagsDropCGOMetadataEngines(t *testing.T) {
	for _, name := range []string{"Dockerfile", "Dockerfile.binary-only"} {
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(src), "CGO_ENABLED=0") || !strings.Contains(string(src), "-tags nosqlite,nomysql,nopg,notikv,nobadger,noetcd") {
			t.Fatalf("%s must build CGO-free with the JuiceFS metadata-engine tags", name)
		}
	}
}

func TestManagerImageVerifiesHeadscaleChecksums(t *testing.T) {
	src, err := os.ReadFile("Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	s := string(src)
	const (
		amd64SHA = "8dc183758024ed7095cf610fedea0790233613c71353bc8be2715d82ba29b92c"
		arm64SHA = "ecf0099f9aa1efb56e7c74718342a493f7d44a840626a2877ca526e675040f4e"
	)
	for _, want := range []string{
		"amd64) sum=" + amd64SHA,
		"arm64) sum=" + arm64SHA,
		`echo "$sum  /usr/local/bin/headscale" | sha256sum -c -`,
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("Dockerfile must verify Headscale SHA-256: missing %q", want)
		}
	}
	verifyIdx := strings.Index(s, "sha256sum -c -")
	chmodIdx := strings.Index(s, "chmod +x /usr/local/bin/headscale")
	if verifyIdx < 0 || chmodIdx < 0 || verifyIdx > chmodIdx {
		t.Fatalf("Dockerfile must run sha256sum -c - before chmod +x /usr/local/bin/headscale")
	}

	// Dockerfile.binary-only inherits /usr/local/bin/headscale from BASE_IMAGE
	// and must not introduce an unverified Headscale download.
	binOnly, err := os.ReadFile("Dockerfile.binary-only")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(binOnly), "github.com/juanfont/headscale") {
		t.Fatalf("Dockerfile.binary-only must not download Headscale without checksum verification")
	}
}
