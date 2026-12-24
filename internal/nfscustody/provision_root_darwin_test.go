//go:build darwin

package nfscustody

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

// The administrator step changes the owner of a folder in /Volumes as root. This
// is the only test that runs it: CI has sudo without a password and names the
// built helper. The folders are /Volumes/jm-ci-<random>, and it removes them.
func TestRootProvision(t *testing.T) {
	helper := os.Getenv("JM_ROOT_PROVISION_HELPER")
	if helper == "" {
		t.Skip("needs root in /Volumes; CI sets JM_ROOT_PROVISION_HELPER")
	}
	const other = 54321 // another account of this Mac
	root := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("/usr/bin/sudo", append([]string{"-n"}, args...)...).Output()
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return strings.TrimSpace(string(out))
	}
	list, err := exec.Command(helper).Output()
	var now mounttable.Snapshot
	if err != nil || json.Unmarshal(list, &now) != nil || now.BootID == "" {
		t.Fatalf("mount list: %v %s", err, list)
	}
	id := testNonce(t)
	for i, c := range []struct {
		name  string
		owner int    // of the folder; -1: there is none
		file  string // in the folder
		text  string
		state string
	}{
		{"no folder", -1, "", "", "created"},
		{"an empty folder of another account", other, "", "", "migrated"},
		{"a folder of another account with the marker", other, MountMarker, "", "migrated"},
		{"an empty folder of the system", 0, "", "", "migrated"},
		{"a folder of another account with a file", other, "clip.mov", "footage", "refused"},
		{"a marker that is not empty", other, MountMarker, "footage", "refused"},
		{"the user's own folder", os.Getuid(), "", "", "refused"},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := fmt.Sprintf("/Volumes/jm-ci-%s-%d", id[:8], i)
			t.Cleanup(func() {
				if c.file != "" {
					root("/bin/rm", "-f", path+"/"+c.file)
				}
				root("/bin/rmdir", path)
			})
			if c.owner >= 0 {
				root("/bin/mkdir", path)
				if c.file != "" {
					root("/bin/sh", "-c", `printf %s "$1" > "$2"`, "sh", c.text, path+"/"+c.file)
					root("/usr/sbin/chown", fmt.Sprint(c.owner), path+"/"+c.file)
				}
				root("/usr/sbin/chown", fmt.Sprint(c.owner), path)
				root("/bin/chmod", "500", path)
			}
			mode, pd, pi, ld, li, err := classifyProvision(path) // the app's own look, before the password
			if own := c.owner == os.Getuid(); own != (err != nil) {
				t.Fatalf("the app asks for an administrator: %v", err)
			} else if own {
				var parent, leaf unix.Stat_t
				if err := errors.Join(unix.Lstat("/Volumes", &parent), unix.Lstat(path, &leaf)); err != nil {
					t.Fatal(err)
				}
				mode, pd, pi, ld, li = "migrate", uint64(parent.Dev), parent.Ino, uint64(leaf.Dev), leaf.Ino
			}
			req := provisionRequest{Version: 1, Mode: mode, Nonce: testNonce(t), Boot: now.BootID, Operation: testNonce(t), Path: path,
				UID: uint32(os.Getuid()), GID: uint32(os.Getgid()), ExpectedParentDev: pd, ExpectedParentIno: pi, ExpectedLeafDev: ld, ExpectedLeafIno: li}
			raw := root(append([]string{helper, "--nfs-provision-leaf"}, provisionArgs(req)...)...)
			var got provisionReceipt
			if err := json.Unmarshal([]byte(raw), &got); err != nil || got.State != c.state || got.Request != req {
				t.Fatalf("answer %s (%v), want %s", raw, err, c.state)
			}
			var st unix.Stat_t
			if err := unix.Lstat(path, &st); err != nil {
				t.Fatal(err)
			}
			inside := root("/bin/ls", "-A", path)
			if c.state == "refused" {
				if !got.NoEffects || int(st.Uid) != c.owner || st.Mode&0777 != 0500 || inside != c.file {
					t.Fatalf("a refusal changed the folder: owner %d mode %o files %q %s", st.Uid, st.Mode&0777, inside, raw)
				}
				if c.file != "" && root("/bin/cat", path+"/"+c.file) != c.text {
					t.Fatal("the file changed")
				}
				return
			}
			if int(st.Uid) != os.Getuid() || st.Mode&0777 != closedFolder || inside != "" {
				t.Fatalf("owner %d mode %o files %q", st.Uid, st.Mode&0777, inside)
			}
		})
	}
}

func testNonce(t *testing.T) string {
	t.Helper()
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}
