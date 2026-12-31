package nfs

import (
	"bytes"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/metadata"
)

const nfs3Stale = 70

var oldHandleBytes = []byte("WRITE-THROUGH-THE-OLD-HANDLE")

// writeAt sends one WRITE through the handle fh and returns its NFS status.
func (c *saveClient) writeAt(fh []byte, off int64, data []byte) (status uint32, err error) {
	type args struct {
		rpc.Header
		FH       []byte
		Offset   uint64
		Count    uint32
		How      uint32
		Contents []byte
	}
	err = again(func() error {
		r, err := c.v.Call(&args{Header: rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: nfsc.NFSProc3Write,
			Cred: rpc.NewAuthUnix("t", 0, 0).Auth(), Verf: rpc.AuthNull}, FH: fh, Offset: uint64(off), Count: uint32(len(data)), How: 2, Contents: data})
		if err != nil {
			return err
		}
		if status, err = xdr.ReadUint32(r); err == nil && status == 10008 { // NFS3ERR_JUKEBOX
			return os.ErrInvalid
		}
		return err
	})
	return status, err
}

func (c *saveClient) setAttr(fh []byte, attr nfsc.Sattr3) error {
	return again(func() error { _, err := c.v.SetAttr(fh, attr); return err })
}

func (c *saveClient) handleOf(t *testing.T, name string) (fh []byte) {
	t.Helper()
	if err := again(func() (err error) { _, fh, err = c.v.Lookup(name); return err }); err != nil {
		t.Fatalf("LOOKUP %s: %v", name, err)
	}
	return fh
}

// create makes name with body and returns the handle that CREATE gave.
func (c *saveClient) create(t *testing.T, name string, body []byte) (fh []byte) {
	t.Helper()
	err := again(func() (err error) { fh, err = c.v.Create(name, 0o644); return err })
	if err != nil && bytes.Contains([]byte(err.Error()), []byte("exists")) {
		// As macOS does on "exists": look the name up and cut the file.
		if _, fh, err = c.v.Lookup(name, false); err == nil {
			err = again(func() error {
				_, err := c.v.SetAttr(fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true}})
				return err
			})
		}
	}
	if err != nil {
		t.Fatalf("CREATE %s: %v", name, err)
	}
	for off := 0; off < len(body); off += 256 << 10 {
		if status, err := c.writeAt(fh, int64(off), body[off:min(off+256<<10, len(body))]); err != nil || status != 0 {
			t.Fatalf("WRITE %s: status %d, %v", name, status, err)
		}
	}
	return fh
}

// saveOver writes body through fh into a waiting save over the file at name, as
// an offline save does (TruncateFile). A CREATE of the name does not make one.
func (x *oldHandleCase) saveOver(fh, body []byte) {
	x.Helper()
	h, name := x.p.srv.Handler(), x.name[1:]
	save, err := h.spool.Load().OpenWrite(name)
	if err != nil {
		x.Fatal(err)
	}
	save.SetInode(h.store.LookupByPath(name).Inode)
	if err := h.store.SetSizeExact(name, 0, time.Now()); err != nil {
		x.Fatal(err)
	}
	save.ReleaseHandle()
	if status, err := x.c.writeAt(fh, 0, body); err != nil || status != 0 {
		x.Fatalf("WRITE into the waiting save: status %d, %v", status, err)
	}
}

// oldHandleCase is one file of one test, with its own name.
type oldHandleCase struct {
	*testing.T
	p    *peerApp
	c    *saveClient
	name string
}

// keep holds the file that has the name now, so that the disk below the test
// does not give its inode to a later file. JuiceFS never uses one again.
// An open descriptor keeps the inode pinned without bumping st.Ctim or st.Nlink
// behind JuiceMount's back (an unannounced os.Link looks like an unheard peer
// change to asKnown).
func (x *oldHandleCase) keep() {
	x.Helper()
	f, err := os.Open(x.p.volume(x.name))
	if err != nil {
		x.Fatal(err)
	}
	x.p.t.Cleanup(func() { _ = f.Close() })
}

// fed waits until the mirror has the volume's file at name, through the feeds.
func (x *oldHandleCase) fed(name string) {
	x.Helper()
	var info os.FileInfo
	var asked time.Time
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		var err error
		if info, err = os.Stat(x.p.volume(name)); err != nil {
			x.Fatal(err)
		}
		if row := x.p.store.LookupByPath(name[1:]); row != nil && row.Inode == inodeOf(info) && row.Size == info.Size() {
			return
		}
		if time.Now().After(end) {
			x.Fatalf("%s: the mirror did not get the volume's file: %+v", name, x.p.store.LookupByPath(name[1:]))
		}
		if time.Since(asked) > 3*time.Second { // once, or a late read meets the next step
			asked = time.Now()
			x.p.redis.changed("d", path.Dir(name))
			x.p.redis.changed("i", name)
		}
	}
}

// uploadedFile saves the name and lets the feeds read it.
func (x *oldHandleCase) uploadedFile() (body []byte) {
	x.Helper()
	body = patternedPayload(150000, 5)
	x.c.create(x.T, x.name, body)
	x.p.uploaded(x.name)
	x.fed(x.name)
	x.keep()
	return body
}

// replaced is a teammate's save: a new file, renamed over the name.
func (x *oldHandleCase) replaced(size int) (body []byte) {
	x.Helper()
	body = patternedPayload(size, 9)
	tmp := x.p.volume(x.name) + ".theirs"
	if err := os.WriteFile(tmp, body, 0o644); err != nil {
		x.Fatal(err)
	}
	if err := os.Rename(tmp, x.p.volume(x.name)); err != nil {
		x.Fatal(err)
	}
	return body
}

// unmirroredHandle is the handle of a file that the mirror does not have.
func (x *oldHandleCase) unmirroredHandle() []byte {
	h := x.p.srv.Handler()
	return h.ToHandle(&juiceFS{handler: h}, []string{x.name[1:]})
}

// event leaves the row that a teammate's message with his own number made. Former
// versions took each such message; this one does so while no push session runs
// (metadata/peer_move.go notByNumber). The rows of both are in databases.
func (x *oldHandleCase) event(evt metadata.MetadataEvent) {
	x.Helper()
	row := metadata.MakeEntry(evt.Path, false, evt.Size, time.Unix(evt.Mtime, 0), evt.Inode)
	if done, err := x.p.store.InsertFromFeed(row); err != nil || !done {
		x.Fatalf("the row of the event: %v, %v", done, err)
	}
}

func (x *oldHandleCase) onVolume(name string) []byte {
	x.Helper()
	got, err := os.ReadFile(x.p.volume(name))
	if err != nil {
		x.Error(err)
	}
	return got
}

func runOldHandleCases(t *testing.T, cases map[string]func(x *oldHandleCase), prepare ...func(h *JuiceMountHandler)) {
	p := startPeerApp(t)
	defer p.stop()
	for _, f := range prepare {
		f(p.srv.Handler())
	}
	p.redis.mu.Lock()
	p.redis.noEcho = true
	p.redis.mu.Unlock()
	t.Run("all", func(t *testing.T) { // ends when the parallel cases have
		n := 0
		for label, run := range cases {
			n++
			name := fmt.Sprintf("/c%d/w%d.mov", n, n) // a folder read touches one case only
			if err := os.Mkdir(p.volume(path.Dir(name)), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Run(label, func(t *testing.T) {
				t.Parallel()
				p.redis.changed("d", "/")
				for end := time.Now().Add(20 * time.Second); p.store.LookupByPath(path.Dir(name)[1:]) == nil; time.Sleep(20 * time.Millisecond) {
					if time.Now().After(end) {
						t.Fatal("the mirror did not get the folder")
					}
				}
				run(&oldHandleCase{T: t, p: p, c: p.dial(), name: name})
			})
		}
	})
}

// An application holds a handle, and another file takes the name. No change
// through that handle may reach the other file.
func TestWriteThroughAnOldHandleNeverReachesAnotherFile(t *testing.T) {
	// refused changes the file of fh in the way asked and wants body untouched.
	refused := func(x *oldHandleCase, how string, fh, body []byte, staleOnly bool) {
		x.Helper()
		mode := os.FileMode(0o644)
		if info, err := os.Stat(x.p.volume(x.name)); err == nil {
			mode = info.Mode()
		}
		var status uint32
		var err error
		switch how {
		case "write":
			status, err = x.c.writeAt(fh, 100, oldHandleBytes)
		case "cut":
			err = x.c.setAttr(fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true, Size: 10}})
		case "date":
			err = x.c.setAttr(fh, dateAttr(chosenDate.UnixNano()))
		case "chmod":
			err = x.c.setAttr(fh, nfsc.Sattr3{Mode: nfsc.SetMode{SetIt: true, Mode: 0o400}})
		}
		x.p.uploaded(x.name)
		got := x.onVolume(x.name)
		info, _ := os.Stat(x.p.volume(x.name))
		same := bytes.Equal(got, body) && info.Mode() == mode && !info.ModTime().Equal(chosenDate)
		x.Logf("RESULT wrong file | %s | status %d, %v | other file unchanged: %v", x.Name(), status, err, same)
		if !same {
			x.Errorf("%s reached the file that has the name now", how)
		}
		if status == 0 && err == nil {
			x.Errorf("%s was not refused", how)
		}
		if how == "write" && staleOnly && status != nfs3Stale {
			x.Errorf("status %d, want NFS3ERR_STALE: the client must look the name up again", status)
		}
		// A new LOOKUP works.
		x.fed(x.name)
		if status, err := x.c.writeAt(x.c.handleOf(x.T, x.name), 200, oneLine); status != 0 || err != nil {
			x.Errorf("a write after a new LOOKUP: status %d, %v", status, err)
		}
		if got := x.onVolume(x.name); len(got) < 214 || !bytes.Equal(got[200:214], oneLine) {
			x.Errorf("a write after a new LOOKUP is not in the file")
		}
	}
	cases := map[string]func(x *oldHandleCase){}
	for _, pooled := range []bool{true, false} {
		for _, known := range []bool{true, false} {
			for _, size := range []int{150014, 700} {
				for _, how := range []string{"write", "cut", "date", "chmod"} {
					if how == "chmod" && (!known || pooled || size == 700) {
						continue // it goes by the mirror row, and needs no descriptor
					}
					cases[fmt.Sprintf("teammate/%s/descriptor pooled %v/mirror knows %v/same size %v", how, pooled, known, size != 700)] = func(x *oldHandleCase) {
						body := x.uploadedFile()
						fh := x.c.handleOf(x.T, x.name)
						if status, err := x.c.writeAt(fh, int64(len(body)), oneLine); status != 0 || err != nil {
							x.Fatalf("our own write: status %d, %v", status, err)
						}
						x.fed(x.name)
						if !pooled {
							x.p.srv.Handler().invalidateWriteFDs(x.name[1:], false)
						}
						theirs := x.replaced(size)
						if known {
							x.fed(x.name)
						}
						// The feeds can win the race against the write; both are right.
						refused(x, how, fh, theirs, known)
					}
				}
			}
		}
	}
	for _, known := range []bool{true, false} {
		cases[fmt.Sprintf("teammate/handle from before the upload/mirror knows %v", known)] = func(x *oldHandleCase) {
			fh := x.c.create(x.T, x.name, patternedPayload(150000, 5))
			x.p.uploaded(x.name)
			x.keep()
			theirs := x.replaced(150000)
			if known {
				x.fed(x.name)
			}
			refused(x, "write", fh, theirs, true)
		}
	}
	for _, dropped := range []bool{true, false} {
		cases[fmt.Sprintf("teammate/deleted and made again/mirror has no row/caches dropped it %v", dropped)] = func(x *oldHandleCase) {
			fh := x.c.create(x.T, x.name, patternedPayload(150000, 5)) // a local number
			x.p.uploaded(x.name)
			x.fed(x.name)
			x.keep()
			if dropped { // only the record of local handles still knows the number
				info, err := os.Stat(x.p.volume(x.name))
				if err != nil {
					x.Fatal(err)
				}
				h := x.p.srv.Handler()
				number := h.nextSyntheticInode()
				h.store.RecordSyntheticHandle(number, x.name[1:])
				h.store.NoteFileInode(x.name[1:], number, inodeOf(info))
				fh = h.export.handle(number)
			}
			if err := os.Remove(x.p.volume(x.name)); err != nil {
				x.Fatal(err)
			}
			// A folder read removes the row. The test does it itself: after a
			// slow answer of the mount the feed waits a while before it does.
			if err := x.p.store.DeletePaths([]string{x.name[1:]}); err != nil || x.p.store.LookupByPath(x.name[1:]) != nil {
				x.Fatalf("the row is still there: %v", err)
			}
			theirs := patternedPayload(150000, 9)
			if err := os.WriteFile(x.p.volume(x.name), theirs, 0o644); err != nil {
				x.Fatal(err)
			}
			refused(x, "write", fh, theirs, false) // the row can arrive during the open
		}
	}
	cases["teammate/looked up before the mirror had the file"] = func(x *oldHandleCase) {
		if err := os.WriteFile(x.p.volume(x.name), patternedPayload(150000, 5), 0o644); err != nil {
			x.Fatal(err)
		}
		x.keep()
		fh := x.unmirroredHandle()
		theirs := x.replaced(150000)
		x.fed(x.name)
		refused(x, "write", fh, theirs, true)
	}
	for _, uploaded := range []bool{true, false} {
		cases[fmt.Sprintf("our rename over the open file/uploaded %v", uploaded)] = func(x *oldHandleCase) {
			x.uploadedFile()
			fh := x.c.handleOf(x.T, x.name)
			body := patternedPayload(150000, 7)
			x.c.create(x.T, x.name+".new", body)
			if uploaded {
				x.p.uploaded(x.name + ".new")
				x.fed(x.name + ".new")
			}
			if err := x.c.rename(x.name+".new", x.name); err != nil {
				x.Fatal(err)
			}
			refused(x, "write", fh, body, true)
		}
	}
	runOldHandleCases(t, cases)
}

// Our app deletes the file and saves a new one at the name, while another holds
// a handle of the old one.
func TestWriteThroughTheHandleOfADeletedFileIsRefused(t *testing.T) {
	a := startSaveApp(t, t.TempDir())
	defer a.stop()
	c := a.dial()
	n := 0
	for _, uploaded := range []bool{true, false} {
		for _, known := range []bool{true, false} {
			n++
			name := fmt.Sprintf("/gone%d.mov", n)
			label := fmt.Sprintf("new file uploaded %v/mirror had the volume's inode %v", uploaded, known)
			fh := c.create(t, name, patternedPayload(150000, 5))
			a.uploaded(name)
			volume := filepath.Join(a.dir, "nas", name)
			if err := os.Link(volume, filepath.Join(a.dir, "kept"+name[1:])); err != nil { // see keep
				t.Fatal(err)
			}
			if known {
				info, err := os.Stat(volume)
				if err != nil {
					t.Fatal(err)
				}
				if err := a.store.Insert(metadata.MakeEntry(name[1:], false, info.Size(), info.ModTime(), inodeOf(info))); err != nil {
					t.Fatal(err)
				}
				fh = c.handleOf(t, name)
			}
			if err := again(func() error { return c.v.Remove(name) }); err != nil {
				t.Fatal(err)
			}
			body := patternedPayload(150000, 7)
			fresh := c.create(t, name, body)
			if uploaded {
				a.uploaded(name)
			}
			status, err := c.writeAt(fh, 100, oldHandleBytes)
			freshStatus, freshErr := c.writeAt(fresh, 200, oneLine)
			a.uploaded(name)
			copy(body[200:], oneLine)
			got, _ := os.ReadFile(volume)
			t.Logf("RESULT wrong file | deleted and saved again/%s | status %d, %v | other file unchanged: %v", label, status, err, bytes.Equal(got, body))
			if status != nfs3Stale || freshStatus != 0 || freshErr != nil || !bytes.Equal(got, body) {
				t.Errorf("%s: old handle: status %d, want %d; new handle: status %d, %v; the new file is right: %v",
					label, status, nfs3Stale, freshStatus, freshErr, bytes.Equal(got, body))
			}
		}
	}
}

// The number of a file changes while an application holds it: the upload gives
// it the volume's inode, and a save over a file can give it a new one. Every
// one of these writes goes to the application's own file and must work.
func TestWriteThroughAHandleOfTheSameFileWorks(t *testing.T) {
	works := func(x *oldHandleCase, step, name string, fh []byte) {
		x.Helper()
		line := []byte(fmt.Sprintf("line %d\n", time.Now().UnixNano()))
		off := int64(300)
		status, err := x.c.writeAt(fh, off, line)
		x.p.uploaded(name)
		got := x.onVolume(name)
		landed := len(got) > 320 && bytes.Equal(got[off:off+int64(len(line))], line)
		x.Logf("RESULT right write | %s, %s | status %d, %v | in the file: %v", x.Name(), step, status, err, landed)
		if status != 0 || err != nil || !landed {
			x.Errorf("%s: status %d, %v, in the file: %v", step, status, err, landed)
		}
	}
	body := patternedPayload(150000, 5)
	runOldHandleCases(t, map[string]func(x *oldHandleCase){
		"new file, held from CREATE on": func(x *oldHandleCase) {
			fh := x.c.create(x.T, x.name, body)
			works(x, "before the upload", x.name, fh)
			works(x, "right after the upload", x.name, fh)
			x.fed(x.name)
			works(x, "after the feed", x.name, fh)
		},
		"looked up while CREATE is being recorded": func(x *oldHandleCase) {
			h := x.p.srv.Handler()
			entry, err := h.spool.Load().OpenWrite(x.name[1:])
			if err != nil {
				x.Fatal(err)
			}
			entry.SetInode(h.nextSyntheticInode()) // CREATE is here; the row comes next
			looked := h.ToHandle(&juiceFS{handler: h}, []string{x.name[1:]})
			fh := x.c.create(x.T, x.name, body)
			entry.ReleaseHandle()
			works(x, "looked up", x.name, looked)
			works(x, "from CREATE", x.name, fh)
			x.fed(x.name)
			works(x, "after the feed, looked up", x.name, looked)
		},
		"AppleDouble file": func(x *oldHandleCase) {
			name := path.Dir(x.name) + "/._" + path.Base(x.name)
			fh := x.c.create(x.T, name, body[:4096])
			works(x, "before the upload", name, fh)
			works(x, "right after the upload", name, fh)
			x.p.uploaded(name)
			x.fed(name)
			works(x, "after the feed", name, fh)
		},
		"saved over by our app": func(x *oldHandleCase) {
			x.uploadedFile()
			fh := x.c.handleOf(x.T, x.name)
			x.c.create(x.T, x.name, patternedPayload(150000, 7))
			works(x, "before the upload", x.name, fh)
			works(x, "right after the upload", x.name, fh)
			x.fed(x.name)
			works(x, "after the feed", x.name, fh)
		},
		"saved over by our app, uploaded as a new file": func(x *oldHandleCase) {
			x.uploadedFile()
			first := x.c.handleOf(x.T, x.name)
			for round := range 3 {
				x.saveOver(first, patternedPayload(150000, byte(7+round)))
				if err := os.Remove(x.p.volume(x.name)); err != nil { // the old version goes on the server
					x.Fatal(err)
				}
				x.p.uploaded(x.name)
				works(x, fmt.Sprintf("round %d, right after the upload", round), x.name, first)
				x.fed(x.name)
				x.keep()
				works(x, fmt.Sprintf("round %d, after the feed", round), x.name, first)
			}
		},
		"save by rename, the app writes on": func(x *oldHandleCase) {
			x.uploadedFile()
			fh := x.c.create(x.T, x.name+".new", body)
			if err := x.c.rename(x.name+".new", x.name); err != nil {
				x.Fatal(err)
			}
			// A read of the folder brings the replaced file back into the
			// mirror while the save waits. The app also looks the name up again.
			info, err := os.Stat(x.p.volume(x.name))
			if err != nil {
				x.Fatal(err)
			}
			if in, err := x.p.store.InsertFromFeed(metadata.MakeEntry(x.name[1:], false, info.Size(), info.ModTime(), inodeOf(info))); err != nil || !in {
				x.Fatalf("the replaced file's row did not land: %v", err)
			}
			second := x.c.handleOf(x.T, x.name)
			if status, err := x.c.writeAt(second, 200, oneLine); status != 0 || err != nil {
				x.Errorf("a write after a new LOOKUP, before the upload: status %d, %v", status, err)
			}
			works(x, "before the upload", x.name, fh)
			works(x, "right after the upload", x.name, fh)
			works(x, "right after the upload, looked up again", x.name, second)
			x.fed(x.name)
			works(x, "after the feed", x.name, fh)
			works(x, "after the feed, looked up again", x.name, second)
		},
		"save by rename after its upload": func(x *oldHandleCase) {
			x.uploadedFile()
			fh := x.c.create(x.T, x.name+".new", body)
			x.p.uploaded(x.name + ".new")
			if err := x.c.rename(x.name+".new", x.name); err != nil {
				x.Fatal(err)
			}
			works(x, "right after the rename", x.name, fh)
			x.fed(x.name)
			works(x, "after the feed", x.name, fh)
		},
		"renamed by us": func(x *oldHandleCase) {
			x.uploadedFile()
			fh := x.c.handleOf(x.T, x.name)
			if err := x.c.rename(x.name, x.name+".b"); err != nil {
				x.Fatal(err)
			}
			works(x, "after the rename", x.name+".b", fh)
			x.fed(x.name + ".b")
			works(x, "after the feed", x.name+".b", fh)
			// The former name gets a new file; the handle stays with the old one.
			x.c.create(x.T, x.name, body)
			works(x, "with a new file at the old name", x.name+".b", fh)
			x.p.uploaded(x.name)
			if bytes.Contains(x.onVolume(x.name), []byte("line ")) {
				x.Error("the write is in the new file")
			}
		},
		"folder renamed by us": func(x *oldHandleCase) {
			dir := x.name + ".d"
			if err := again(func() error { _, err := x.c.v.Mkdir(dir, 0o755); return err }); err != nil && !os.IsExist(err) {
				x.Fatal(err)
			}
			early := x.c.create(x.T, dir+"/a.mov", body)
			late := x.c.create(x.T, dir+"/b.mov", body)
			x.p.uploaded(dir+"/a.mov", dir+"/b.mov")
			if err := x.c.rename(dir, dir+"2"); err != nil {
				x.Fatal(err)
			}
			works(x, "after the rename", dir+"2/a.mov", early)
			x.fed(dir + "2/b.mov")
			works(x, "after the feed", dir+"2/b.mov", late)
		},
		"renamed away by a teammate": func(x *oldHandleCase) {
			x.uploadedFile()
			fh := x.c.handleOf(x.T, x.name)
			if err := os.Rename(x.p.volume(x.name), x.p.volume(x.name+".old")); err != nil {
				x.Fatal(err)
			}
			theirs := patternedPayload(150000, 9)
			if err := os.WriteFile(x.p.volume(x.name), theirs, 0o644); err != nil {
				x.Fatal(err)
			}
			x.fed(x.name)
			x.fed(x.name + ".old")
			works(x, "after the feed", x.name+".old", fh)
			if !bytes.Equal(x.onVolume(x.name), theirs) {
				x.Error("the teammate's new file changed")
			}
		},
		"looked up before the mirror had the file": func(x *oldHandleCase) {
			if err := os.WriteFile(x.p.volume(x.name), body, 0o644); err != nil {
				x.Fatal(err)
			}
			fh := x.unmirroredHandle()
			x.fed(x.name)
			works(x, "after the feed", x.name, fh)
		},
		"changed in place by a teammate": func(x *oldHandleCase) {
			x.uploadedFile()
			fh := x.c.handleOf(x.T, x.name)
			if err := os.WriteFile(x.p.volume(x.name), patternedPayload(150000, 9), 0o644); err != nil {
				x.Fatal(err)
			}
			x.fed(x.name)
			works(x, "after the feed", x.name, fh)
		},
		"a teammate's event brings their local number": func(x *oldHandleCase) {
			x.uploadedFile()
			held := x.c.handleOf(x.T, x.name)
			info, err := os.Stat(x.p.volume(x.name))
			if err != nil {
				x.Fatal(err)
			}
			x.event(metadata.MetadataEvent{Op: "create", Path: x.name[1:], Size: info.Size(), Mtime: info.ModTime().Unix() + 1, Inode: 1<<63 | inodeOf(info)})
			fresh := x.c.handleOf(x.T, x.name)
			works(x, "before the feed, held", x.name, held)
			works(x, "before the feed, looked up", x.name, fresh)
			x.fed(x.name)
			works(x, "after the feed, held", x.name, held)
			works(x, "after the feed, looked up", x.name, fresh)
		},
		"open for hours": func(x *oldHandleCase) {
			fh := x.c.create(x.T, x.name, body)
			x.p.uploaded(x.name)
			h := x.p.srv.Handler()
			for round := range 4 {
				works(x, fmt.Sprintf("round %d", round), x.name, fh)
				x.fed(x.name)
				// What two idle hours do: the descriptor and the marks go.
				h.invalidateWriteFDs(x.name[1:], false)
				h.clearWriteSize(x.name[1:])
			}
		},
		"size and mode set through the handle": func(x *oldHandleCase) {
			fh := x.c.create(x.T, x.name, body)
			x.p.uploaded(x.name)
			for round, size := range []int64{140000, 130000} {
				err := x.c.setAttr(fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true, Size: uint64(size)}})
				merr := x.c.setAttr(fh, nfsc.Sattr3{Mode: nfsc.SetMode{SetIt: true, Mode: uint32(0o600 + round*0o40)}})
				info, serr := os.Stat(x.p.volume(x.name))
				ok := err == nil && merr == nil && serr == nil && info.Size() == size && info.Mode().Perm() == os.FileMode(0o600+round*0o40)
				x.Logf("RESULT right write | %s, round %d | size: %v, mode: %v | in the file: %v", x.Name(), round, err, merr, ok)
				if !ok {
					x.Errorf("round %d: size %v, mode %v, file %+v", round, err, merr, info)
				}
				x.fed(x.name)
			}
		},
	})
}
