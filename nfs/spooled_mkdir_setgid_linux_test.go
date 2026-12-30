//go:build linux

package nfs

import (
	"os"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// A queued folder created inside a setgid parent on Linux must keep the inherited setgid
// bit both on disk and in the returned/mirror mode (for both default and explicit chmod).
func TestMkdirInFolderKeepsInheritedSetgid(t *testing.T) {
	t.Run("0755", func(t *testing.T) {
		onFollowApps(t, func(t *testing.T, a *followApp) {
			a.folders("in")
			if err := os.Chmod(a.volume("in"), os.ModeSetgid|0o775); err != nil {
				t.Fatal(err)
			}
			p := inodeOfPath(t, a.volume("in"))
			d := a.drainer
			res, err := d.nsMkdirInFolder(d.nsRoute(), "in/sub", p, 0o755, false, false)
			if err != nil {
				t.Fatal(err)
			}
			st, err := os.Stat(a.volume("in/sub"))
			if err != nil {
				t.Fatal(err)
			}
			if st.Mode()&os.ModeSetgid == 0 {
				t.Errorf("server folder lost setgid: got %v", st.Mode())
			}
			if st.Mode().Perm() != 0o755 {
				t.Errorf("server folder perm = %#o, want 0755", st.Mode().Perm())
			}
			if d.nsRoute().we == nil && res.mode&os.ModeSetgid == 0 {
				t.Errorf("mount returned mode lost setgid: got %v", res.mode)
			}
			ents, _ := os.ReadDir(a.volume("in"))
			for _, en := range ents {
				if strings.HasPrefix(en.Name(), ".jm-") {
					t.Errorf("leftover temp dir %s", en.Name())
				}
			}
		})
	})

	t.Run("0775_chmod_mount", func(t *testing.T) {
		onFollowApp(t, 0, func(t *testing.T, a *followApp) {
			a.folders("in")
			if err := os.Chmod(a.volume("in"), os.ModeSetgid|0o775); err != nil {
				t.Fatal(err)
			}
			p := inodeOfPath(t, a.volume("in"))
			d := a.drainer
			res, err := d.nsMkdirInFolder(d.nsRoute(), "in/sub", p, 0o775, true, false)
			if err != nil {
				t.Fatal(err)
			}
			st, err := os.Stat(a.volume("in/sub"))
			if err != nil {
				t.Fatal(err)
			}
			if st.Mode()&os.ModeSetgid == 0 {
				t.Errorf("server folder lost setgid after chmod: got %v", st.Mode())
			}
			if st.Mode().Perm() != 0o775 {
				t.Errorf("server folder perm = %#o, want 0775", st.Mode().Perm())
			}
			if res.mode&os.ModeSetgid == 0 {
				t.Errorf("mount returned mode lost setgid after chmod: got %v", res.mode)
			}
		})
	})
}

func TestMkdirInFolderKeepsInheritedSetgidEndToEnd(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		if err := os.Chmod(a.volume("in"), os.ModeSetgid|0o775); err != nil {
			t.Fatal(err)
		}
		pin.SetOffline(true)
		j := &juiceFS{handler: a.srv.Handler()}
		if err := j.MkdirAll("in/sub", 0o755); err != nil {
			t.Fatal(err)
		}
		a.put("in/sub/f", []byte("mine"))
		a.goesOn()
		a.serverIs(map[string][]byte{"in/": nil, "in/sub/": nil, "in/sub/f": []byte("mine")})
		st, err := os.Stat(a.volume("in/sub"))
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode()&os.ModeSetgid == 0 {
			t.Errorf("server folder lost setgid after drain: got %v", st.Mode())
		}
	})
}
