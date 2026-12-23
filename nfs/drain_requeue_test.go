package nfs

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// An upload has all its bytes on the server, but the application uses the name
// when it wants to end, so the row waits again. The application then saves into
// the same waiting row. What is on the server is this Mac's own earlier version:
// the next upload replaces it. It is not another client's change, and it is not
// the new version either, also when both have one length.
func TestSaveIntoARowWhoseUploadCouldNotEnd(t *testing.T) {
	for _, onServer := range []string{"a new file", "over a file"} {
		for _, tc := range []struct {
			what      string
			second    []byte // nil: the application does not save again
			teammate  []byte // written into the server's file before the retry
			conflicts int
		}{
			{"same length", patternedPayload(4096, 2), nil, 0},
			{"longer", patternedPayload(20480, 2), nil, 0},
			{"shorter", patternedPayload(300, 2), nil, 0},
			{"no new save", nil, nil, 0},
			{"a teammate changed it", patternedPayload(4096, 2), patternedPayload(4096, 7), 1},
			{"a teammate changed it, no new save", nil, patternedPayload(4096, 7), 1},
		} {
			t.Run(onServer+", "+tc.what, func(t *testing.T) {
				jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
				const name = "._clip.mov"
				first := patternedPayload(4096, 1)
				again := tc.second != nil || tc.teammate != nil
				if !again {
					first = patternedPayload(directMaxBytes+4096, 1) // a smaller one is adopted by its checksum
				}
				dest := filepath.Join(root, name)
				if onServer == "over a file" {
					if err := os.WriteFile(dest, patternedPayload(900, 9), 0o644); err != nil {
						t.Fatal(err)
					}
				}
				save := func(body []byte) {
					simulateNFSCreateThenWrite(t, jfs, name, body, 1<<20)
					spool.sweepOnce(0)
				}
				save(first)
				if onServer == "over a file" { // the save knew the file it goes over
					var st unix.Stat_t
					if err := unix.Lstat(dest, &st); err != nil {
						t.Fatal(err)
					}
					if _, err := jfs.handler.store.DB().Exec(`UPDATE spool_entries SET base_ino=?,base_mtime_ns=?,base_ctime_ns=?,base_len=?`,
						int64(st.Ino), st.Mtim.Nano(), st.Ctim.Nano(), st.Size); err != nil { //nolint:unconvert // uint64 on Darwin
						t.Fatal(err)
					}
				}
				admit, refused := d.onDrainAdmission, false
				var id int64
				var last metadata.SpoolBase // the row's claim when the retry ends
				d.onDrainAdmission = func(name string) *namespaceOperation {
					if at, err := os.ReadFile(dest); err == nil && bytes.Equal(at, first) && !refused {
						refused = true
						return nil
					}
					if refused && id != 0 {
						last, _, _ = spool.Meta().DrainBase(id)
					}
					return admit(name)
				}
				drainAllForTest(t, d)
				if rows, err := spool.Meta().ListAll(); err != nil || !refused || len(rows) != 1 || rows[0].DrainState != metadata.DrainReady {
					t.Fatalf("precondition: refused %v, rows %+v, %v", refused, *rows[0], err)
				} else {
					id = rows[0].ID
				}
				want := first
				if tc.second != nil {
					save(tc.second)
					want = tc.second
				}
				if tc.teammate != nil {
					time.Sleep(5 * time.Millisecond) // another change time
					f, err := os.OpenFile(dest, os.O_WRONLY, 0)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := f.Write(tc.teammate); err != nil {
						t.Fatal(err)
					}
					if err := f.Close(); err != nil {
						t.Fatal(err)
					}
					want = tc.teammate
				}
				drainAllForTest(t, d)
				if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, want) {
					t.Errorf("the server's file has %d bytes that are not the right version, %v", len(got), err)
				}
				if copies, _ := filepath.Glob(filepath.Join(root, "*conflict*")); len(copies) != tc.conflicts {
					t.Errorf("conflict copies: %q, want %d", copies, tc.conflicts)
				}
				// A claim with the file's times is of an upload from the start.
				if !again && (last.Kind != metadata.SpoolBaseClaimed || last.MtimeNs != 0) {
					t.Errorf("the finished file was sent again: claim %+v", last)
				}
			})
		}
	}
}
