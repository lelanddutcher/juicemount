package manager

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// An empty or unmounted state folder must not take the Macs off the proxy's
// list, and must not be filled with a new, empty state.
func TestEmptyStateFolderKeepsTheMacs(t *testing.T) {
	const macs = `{"principals":[{"name":"bg","kind":"bg"},{"name":"mac-0123456789ab","kind":"mac"},{"name":"mac-ba9876543210","kind":"mac"}]}`
	const people = `{"version":2,"principals":[],"people":[{"id":"p1"}]}`
	const server = `{"principals":[{"name":"bg","kind":"bg"}]}`
	for _, tc := range []struct {
		name, list string
		stops      bool
	}{
		{"two Macs", macs, true},
		{"a person and no Mac", people, true},
		{"not readable as a list", "{", true},
		{"server entries only", server, false},
		{"no list yet", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, proxy := t.TempDir(), t.TempDir()
			list := filepath.Join(proxy, proxyPrincipalsName)
			if tc.list != "" {
				if err := os.WriteFile(list, []byte(tc.list), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("JM_PRINCIPALS_STATE", "")
			t.Setenv("JM_RESPPROXY_DIR", proxy)
			check := CheckStateFolder(Config{StateFile: filepath.Join(state, "state.json")})
			_, err := NewPrincipalStore(PrincipalStoreOptions{StatePath: filepath.Join(state, "principals-store.json"), ProxyDir: proxy})
			if (check != nil) != tc.stops || (err != nil) != tc.stops {
				t.Fatalf("CheckStateFolder = %v, NewPrincipalStore = %v, want an error: %v", check, err, tc.stops)
			}
			if !tc.stops {
				return
			}
			// The operator sees folders on the NAS, not in the container.
			if tc.name != "not readable as a list" && (!strings.Contains(check.Error(), "<data>/manager-state") || !strings.Contains(check.Error(), "<data>/respproxy/principals.json")) {
				t.Errorf("the message does not name the folders on the NAS: %v", check)
			}
			if got, _ := os.ReadFile(list); string(got) != tc.list {
				t.Fatalf("the proxy's list was changed to %s", got)
			}
			if left, _ := os.ReadDir(state); len(left) != 0 {
				t.Fatalf("the empty state folder was filled: %v", left)
			}
		})
	}
}

// gc deletes only on an explicit dry_run=false, and every run that can delete
// keeps blocks of the last 7 days, which an unfinished upload may still need.
func TestGCDeletesOnlyWhenAsked(t *testing.T) {
	for query, deletes := range map[string]bool{"": false, "?dry_run=true": false, "?dry_run=0": false, "?dry_run=false": true} {
		a := &API{maintenance: newMaintenanceManager("juicefs", "", "redis://x:6379/1", "/jfs")}
		argv := make(chan string, 1)
		a.maintenance.SetRunner(func(_ context.Context, args []string, op *MaintenanceOp) error {
			if !envHas(op.env, "JFS_GC_SKIPPEDTIME=604800") {
				t.Errorf("%q: gc runs without the 7-day limit", query)
			}
			argv <- strings.Join(args, " ")
			return nil
		})
		w := httptest.NewRecorder()
		a.handleMaintenanceGC(w, httptest.NewRequest(http.MethodPost, "/api/maintenance/gc"+query, nil))
		if w.Code != http.StatusAccepted {
			t.Fatalf("%q: %d %s", query, w.Code, w.Body)
		}
		if got := <-argv; strings.Contains(got, "--delete") != deletes {
			t.Errorf("%q runs %q, want delete: %v", query, got, deletes)
		}
	}
}
