package nfs

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// The app stopped inside an in-place upload. The resume may write only where
// the server's bytes are accounted for.
func TestResumedUploadNeverReplacesOtherBytes(t *testing.T) {
	original, mine := patternedPayload(64<<10, 1), patternedPayload(96<<10, 2)
	other := patternedPayload(200<<10, 9)
	oneByte := append([]byte(nil), mine[:40<<10]...)
	oneByte[100] ^= 1
	for _, tc := range []struct {
		name     string
		server   []byte // the file on the server when the app starts again
		conflict bool
	}{
		{"nothing written", original, false},
		{"emptied", nil, false},
		{"part written", mine[:40<<10], false},
		{"all written", mine, false},
		{"edited, same size as this save", other[:96<<10], true},
		{"edited, longer", other, true},
		{"edited, shorter", other[:10<<10], true},
		{"edited, size of the original", other[:64<<10], true},
		{"edited, size and date of the original", other[:64<<10], true},
		{"one byte changed", oneByte, true},
		{"bytes added after the part", append(append([]byte(nil), mine[:40<<10]...), "teammate"...), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
			const name = "clip.mov"
			dest := filepath.Join(root, name)
			if err := os.WriteFile(dest, original, 0o644); err != nil {
				t.Fatal(err)
			}
			var st unix.Stat_t
			if err := unix.Lstat(dest, &st); err != nil {
				t.Fatal(err)
			}
			if err := jfs.handler.store.Insert(metadata.MakeEntry(name, false, st.Size, time.Unix(st.Mtim.Unix()), uint64(st.Ino))); err != nil {
				t.Fatal(err)
			}
			simulateNFSCreateThenWrite(t, jfs, name, mine, 32<<10)
			spool.sweepOnce(0)
			// The state an app leaves that stopped after its claim.
			if _, err := jfs.handler.store.DB().Exec(`UPDATE spool_entries SET drain_state='draining',
 base_ino=?,base_mtime_ns=?,base_ctime_ns=-1,base_len=?,claim_ctime_ns=?`, int64(st.Ino), st.Mtim.Nano(), st.Size, st.Ctim.Nano()); err != nil { //nolint:unconvert // uint64 on Darwin
				t.Fatal(err)
			}
			if tc.name != "nothing written" {
				time.Sleep(2 * time.Millisecond)
				if err := os.WriteFile(dest, tc.server, 0o644); err != nil { // the same inode
					t.Fatal(err)
				}
				if strings.Contains(tc.name, "date") {
					date := time.Unix(0, st.Mtim.Nano())
					if err := os.Chtimes(dest, date, date); err != nil {
						t.Fatal(err)
					}
				}
			}
			next, spool2, d2 := relaunch(t, jfs, spool, root)
			if !tc.conflict {
				requireUploaded(t, next, spool2, d2, root, name, mine)
				return
			}
			drainPasses(t, d2, 25)
			if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, tc.server) {
				t.Fatalf("the teammate's file changed: %d bytes, %v", len(got), err)
			}
			copies, _ := filepath.Glob(filepath.Join(root, "*onflict*"))
			if len(copies) != 1 {
				t.Fatalf("conflict copies: %v", copies)
			}
			if got, err := os.ReadFile(copies[0]); err != nil || !bytes.Equal(got, mine) {
				t.Fatalf("this save's copy: %d bytes, %v", len(got), err)
			}
		})
	}
}

// A teammate saves while the resume compares: the comparison starts again.
func TestResumeComparesAgainWhenTheFileChanges(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	const name = "clip.mov"
	dest := filepath.Join(root, name)
	mine, theirs := patternedPayload(96<<10, 2), patternedPayload(40<<10, 9)
	if err := os.WriteFile(dest, mine[:40<<10], 0o644); err != nil {
		t.Fatal(err)
	}
	ino := inodeOfPath(t, dest)
	if err := jfs.handler.store.Insert(metadata.MakeEntry(name, false, 40<<10, time.Now(), ino)); err != nil {
		t.Fatal(err)
	}
	simulateNFSCreateThenWrite(t, jfs, name, mine, 32<<10)
	spool.sweepOnce(0)
	if _, err := jfs.handler.store.DB().Exec(`UPDATE spool_entries SET drain_state='draining',
 base_ino=?,base_mtime_ns=0,base_ctime_ns=-1,base_len=0`, int64(ino)); err != nil {
		t.Fatal(err)
	}
	_, _, d := relaunch(t, jfs, spool, root)
	leases := 0
	drainPreOpenHook = func(*metadata.SpoolRow) {
		if leases++; leases == 2 { // after the first comparison
			if err := os.WriteFile(dest, theirs, 0o644); err != nil {
				t.Error(err)
			}
		}
	}
	t.Cleanup(func() { drainPreOpenHook = nil })
	drainPasses(t, d, 5)
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, theirs) {
		t.Fatalf("the teammate's save was replaced: %d bytes, %v", len(got), err)
	}
	if copies, _ := filepath.Glob(filepath.Join(root, "*onflict*")); len(copies) != 1 {
		t.Fatalf("conflict copies: %v", copies)
	}
}

// Another client that never stops writing keeps its file; this save lands
// beside it instead of failing.
func TestResumeEndsAsConflictCopyWhenTheFileKeepsChanging(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	const name = "clip.mov"
	dest := filepath.Join(root, name)
	mine := patternedPayload(96<<10, 2)
	if err := os.WriteFile(dest, mine[:40<<10], 0o644); err != nil {
		t.Fatal(err)
	}
	ino := inodeOfPath(t, dest)
	if err := jfs.handler.store.Insert(metadata.MakeEntry(name, false, 40<<10, time.Now(), ino)); err != nil {
		t.Fatal(err)
	}
	simulateNFSCreateThenWrite(t, jfs, name, mine, 32<<10)
	spool.sweepOnce(0)
	if _, err := jfs.handler.store.DB().Exec(`UPDATE spool_entries SET drain_state='draining',
 base_ino=?,base_mtime_ns=0,base_ctime_ns=-1,base_len=0`, int64(ino)); err != nil {
		t.Fatal(err)
	}
	_, _, d := relaunch(t, jfs, spool, root)
	var last []byte
	drainPreOpenHook = func(*metadata.SpoolRow) {
		last = patternedPayload(40<<10+len(last)%2+1, 9)
		if err := os.WriteFile(dest, last, 0o644); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { drainPreOpenHook = nil })
	drainPasses(t, d, 1)
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, last) {
		t.Fatalf("the other client's file was replaced: %d bytes, %v", len(got), err)
	}
	copies, _ := filepath.Glob(filepath.Join(root, "*onflict*"))
	if len(copies) != 1 {
		t.Fatalf("conflict copies: %v", copies)
	}
	if got, err := os.ReadFile(copies[0]); err != nil || !bytes.Equal(got, mine) {
		t.Fatalf("this save's copy: %d bytes, %v", len(got), err)
	}
}

// What the comparison proves is not written again.
func TestResumeContinuesAfterProvenBytes(t *testing.T) {
	dir := t.TempDir()
	mine := patternedPayload(300<<10+17, 4)
	for _, keep := range []int64{0, 1, 128 << 10, int64(len(mine)) - 1, int64(len(mine))} {
		p := filepath.Join(dir, "f")
		if err := os.WriteFile(p, mine[:keep], 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(p, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := startDrainWriteAt(f, keep); err != nil {
			t.Fatal(err)
		}
		w := &countingWriter{durableSyncWriter: f}
		res, err := copyWithDurableCheckpoints(&resumeWriter{durableSyncWriter: w, skip: keep}, bytes.NewReader(mine), 64<<10, make([]byte, 50<<10))
		if err != nil || res.Bytes != int64(len(mine)) || w.n != int64(len(mine))-keep || w.syncs == 0 {
			t.Fatalf("keep %d: copied %d, wrote %d, %d syncs, %v", keep, res.Bytes, w.n, w.syncs, err)
		}
		_ = f.Close()
		if got, _ := os.ReadFile(p); !bytes.Equal(got, mine) {
			t.Fatalf("keep %d: wrong bytes", keep)
		}
	}
}

type countingWriter struct {
	durableSyncWriter
	n     int64
	syncs int
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	return w.durableSyncWriter.Write(p)
}
func (w *countingWriter) Sync() error { w.syncs++; return w.durableSyncWriter.Sync() }

// The same rule without a mount: the upload goes to the engine by name.
func TestResumedUploadWithoutAMount(t *testing.T) {
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
	mine, theirs := patternedPayload(96<<10, 2), patternedPayload(40<<10, 9)
	for _, tc := range []struct {
		name     string
		server   []byte
		conflict bool
	}{{"part written", mine[:40<<10], false}, {"edited", theirs, true}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPubDirectFixture(t, filepath.Join(t.TempDir(), "no", "mount"))
			f.cl.mu.Lock()
			a := f.cl.add(60, "clip.mov", wire.Attr{Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
				Nlink: 1, Size: uint64(len(tc.server)), Mtime: 1500 * 1e9, Ctime: 1500 * 1e9})
			f.cl.data[a.Inode] = append([]byte(nil), tc.server...)
			f.cl.mu.Unlock()
			if err := f.h.store.Insert(metadata.MakeEntry("w/clip.mov", false, int64(len(tc.server)), time.Unix(1500, 0), a.Inode)); err != nil {
				t.Fatal(err)
			}
			f.createSpooledFile(t, "w/clip.mov", mine, 0o644)
			if _, err := f.h.store.DB().Exec(`UPDATE spool_entries SET base_ino=?,base_mtime_ns=0,base_ctime_ns=-1,base_len=0`, int64(a.Inode)); err != nil {
				t.Fatal(err)
			}
			drainOnce(t, f.drainer)
			want := mine
			if tc.conflict {
				want = theirs
			}
			if got, _ := f.cl.fileBytes("w/clip.mov"); !bytes.Equal(got, want) {
				t.Fatalf("file on the volume: %d bytes, want %d", len(got), len(want))
			}
			copies := 0
			for _, name := range f.cl.listNames("w") {
				if strings.Contains(name, "(conflict ") {
					copies++
					if got, _ := f.cl.fileBytes("w/" + name); !bytes.Equal(got, mine) {
						t.Fatalf("conflict copy: %d bytes", len(got))
					}
				}
			}
			if copies != map[bool]int{true: 1}[tc.conflict] {
				t.Fatalf("%d conflict copies: %v", copies, f.cl.listNames("w"))
			}
		})
	}
}
