package nfs

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

const (
	smallFile = 4096
	largeFile = directMaxBytes + 4096 // with a record (recordUploaded)
)

// endlessUpload is a save whose bytes are all on the server under its name, and
// whose upload did not end. The row waits again.
type endlessUpload struct {
	t     *testing.T
	jfs   *juiceFS
	spool *SpoolStore
	d     *Drainer
	root  string
	name  string
	dest  string
	first []byte
	id    int64
	// refuse counts the refusals of the last step that are still to come.
	refuse int
	before func() // runs when the last step is refused, before the row knows it
}

// startEndless runs the first upload up to its last step. how is the way it does
// not end: "refused", "killed" (the app stops there and starts again), "failed"
// (a step after the file got its name) or "released" (the database refused the
// completion, and the hold of it was released).
func startEndless(t *testing.T, how string, size int, over bool, before func(dest string)) *endlessUpload {
	t.Helper()
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	u := &endlessUpload{t: t, jfs: jfs, spool: spool, d: d, root: root, name: "clip.mov", first: patternedPayload(size, 1)}
	u.dest = filepath.Join(root, u.name)
	jfs.handler.drainer.Store(d)
	if over {
		if err := os.WriteFile(u.dest, patternedPayload(900, 9), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	u.save(u.first)
	if over { // the save knew the file it goes over
		st := u.stat(u.name)
		if _, err := jfs.handler.store.DB().Exec(`UPDATE spool_entries SET base_ino=?,base_mtime_ns=?,base_ctime_ns=?,base_len=?`,
			int64(st.Ino), st.Mtim.Nano(), st.Ctim.Nano(), st.Size); err != nil { //nolint:unconvert // uint64 on Darwin
			t.Fatal(err)
		}
	}
	reached := false
	switch how {
	case "refused":
		u.refuseEnds(1)
		if before != nil {
			u.before = func() { before(u.dest) }
		}
		u.drain(1)
		reached = u.refuse == 0
		u.before = nil
	case "killed":
		admit, whole := d.onDrainAdmission, u.whole
		d.onDrainAdmission = func(name string) *namespaceOperation {
			if !reached && whole() {
				reached = true
				u.jfs, u.spool, u.d = relaunch(t, jfs, spool, root)
				u.jfs.handler.drainer.Store(u.d)
				return nil
			}
			return admit(name)
		}
		drainAllForTest(t, d)
	case "failed":
		commit := d.onDrainCommit
		d.onDrainCommit = func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
			if reached {
				return commit(item)
			}
			reached = true
			row, err := spool.Meta().Get(item.SpoolID)
			if err != nil {
				t.Fatal(err)
			}
			d.failTransient(row, unix.EIO)
			return metadata.DrainCommitResult{SpoolID: item.SpoolID}, nil
		}
		u.drain(1)
	case "released":
		commit := d.onDrainCommit
		d.onDrainCommit = func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
			if reached {
				return commit(item)
			}
			reached = true
			return metadata.DrainCommitResult{}, unix.EIO
		}
		u.drain(1)
		untilTrue(t, "the hold is released", func() bool {
			d.finishHeldWork(d.nsRoute())
			return u.row().DrainState == metadata.DrainReady
		})
	default:
		t.Fatal(how)
	}
	if row := u.row(); !reached || row.DrainState != metadata.DrainReady {
		t.Fatalf("precondition: the last step was reached: %v, the row is %s (%s)", reached, row.DrainState, row.LastError)
	}
	u.id = u.row().ID
	return u
}

func (u *endlessUpload) row() *metadata.SpoolRow {
	u.t.Helper()
	rows, err := u.spool.Meta().ListAll()
	if err != nil || len(rows) != 1 {
		u.t.Fatalf("%d rows, %v", len(rows), err)
	}
	return rows[0]
}

func (u *endlessUpload) base() metadata.SpoolBase {
	u.t.Helper()
	base, _, err := u.spool.Meta().DrainBase(u.row().ID)
	if err != nil {
		u.t.Fatal(err)
	}
	return base
}

func (u *endlessUpload) stat(name string) (st unix.Stat_t) {
	u.t.Helper()
	if err := unix.Lstat(filepath.Join(u.root, name), &st); err != nil {
		u.t.Fatal(err)
	}
	return st
}

// whole reports that the server has every byte of the row under its name.
func (u *endlessUpload) whole() bool {
	rows, err := u.spool.Meta().ListAll()
	if err != nil || len(rows) != 1 || rows[0].DrainState != metadata.DrainDraining {
		return false
	}
	at, err := os.ReadFile(filepath.Join(u.root, rows[0].NFSPath))
	local, lerr := os.ReadFile(rows[0].SpoolFile)
	return err == nil && lerr == nil && bytes.Equal(at, local)
}

// refuseEnds refuses the last step n times: the application uses the name.
func (u *endlessUpload) refuseEnds(n int) {
	admit := u.d.onDrainAdmission
	u.refuse = n
	opened := false // a retry looks at the file under the name first
	u.d.onDrainAdmission = func(name string) *namespaceOperation {
		if u.refuse > 0 && u.whole() {
			if u.id != 0 && !opened {
				opened = true
				return admit(name)
			}
			u.refuse--
			opened = false
			if u.before != nil {
				u.before()
			}
			return nil
		}
		return admit(name)
	}
}

func (u *endlessUpload) save(body []byte) {
	u.t.Helper()
	simulateNFSCreateThenWrite(u.t, u.jfs, u.name, body, 1<<20)
	u.spool.sweepOnce(0)
}

func (u *endlessUpload) drain(times int) {
	u.t.Helper()
	for range times {
		drainAllForTest(u.t, u.d)
	}
}

// ends drains and checks the file under the name, and that nothing else is left.
func (u *endlessUpload) ends(want []byte, conflicts int) {
	u.t.Helper()
	u.drain(3)
	got, err := os.ReadFile(filepath.Join(u.root, u.name))
	if err != nil || !bytes.Equal(got, want) {
		u.t.Errorf("the server's file has %d bytes, want %d; they are the first save's: %v, %v", len(got), len(want), bytes.Equal(got, u.first), err)
	}
	files, _ := os.ReadDir(u.root)
	names := make([]string, 0, len(files))
	copies := 0
	for _, f := range files {
		names = append(names, f.Name())
		if strings.Contains(f.Name(), "(conflict ") {
			copies++
		}
	}
	if copies != conflicts || len(names) != 1+conflicts {
		u.t.Errorf("the folder has %q, want the file and %d conflict copies", names, conflicts)
	}
	if row := u.row(); conflicts == 0 && row.DrainState != metadata.DrainDone {
		u.t.Errorf("the row is %s (%s), want done", row.DrainState, row.LastError)
	}
}

// overwrite is another client's change of the file itself. A date brings the
// file's old date back, as a tool that keeps dates does.
func overwrite(t *testing.T, dest string, body []byte, date bool) {
	t.Helper()
	was, err := os.Stat(dest)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond) // another change time
	if err := os.WriteFile(dest, body, 0o644); err != nil {
		t.Fatal(err)
	}
	if date {
		if err := os.Chtimes(dest, was.ModTime(), was.ModTime()); err != nil {
			t.Fatal(err)
		}
	}
}

// The newest save gets the name however the upload before it did not end, and
// also when the app was killed there. There is no conflict copy of our own bytes.
func TestSaveAfterAnUploadThatDidNotEnd(t *testing.T) {
	for _, how := range []string{"refused", "killed", "failed", "released"} {
		for _, size := range []int{smallFile, largeFile} {
			for _, over := range []bool{false, true} {
				seconds := map[string][]byte{"same length": patternedPayload(size, 2)}
				if how == "killed" {
					seconds["shorter"], seconds["longer"] = patternedPayload(300, 2), patternedPayload(size+9000, 2)
					seconds["none"], seconds["same bytes"] = nil, patternedPayload(size, 1)
				}
				for what, second := range seconds {
					t.Run(fmt.Sprintf("%s, %d bytes, over a file %v, %s", how, size, over, what), func(t *testing.T) {
						u := startEndless(t, how, size, over, nil)
						want := u.first
						if second != nil {
							u.save(second)
							want = second
						}
						u.ends(want, 0)
					})
				}
			}
		}
	}
}

// A change of a teammate stays, whenever it comes: before the row knows that its
// upload did not end, or after.
func TestTeammatesChangeOfAnUploadedFileStays(t *testing.T) {
	for _, size := range []int{smallFile, largeFile} {
		theirs := patternedPayload(size, 7)
		for what, change := range map[string]func(t *testing.T, dest string){
			"in place":                    func(t *testing.T, dest string) { overwrite(t, dest, theirs, false) },
			"in place, the old date back": func(t *testing.T, dest string) { overwrite(t, dest, theirs, true) },
			"another file, the same date": func(t *testing.T, dest string) {
				was, err := os.Stat(dest)
				if err != nil {
					t.Fatal(err)
				}
				swapFile(t, dest, theirs)
				if err := os.Chtimes(dest, was.ModTime(), was.ModTime()); err != nil {
					t.Fatal(err)
				}
			},
		} {
			for _, again := range []bool{true, false} {
				for _, when := range []string{"before the refusal", "after it", "after a kill"} {
					t.Run(fmt.Sprintf("%d bytes, %s, %s, we save again %v", size, what, when, again), func(t *testing.T) {
						var u *endlessUpload
						switch when {
						case "before the refusal":
							u = startEndless(t, "refused", size, false, func(dest string) { change(t, dest) })
						case "after it":
							u = startEndless(t, "refused", size, false, nil)
							change(t, u.dest)
						default:
							u = startEndless(t, "killed", size, false, nil)
							change(t, u.dest)
						}
						if again {
							u.save(patternedPayload(size, 2))
						}
						copies := 1
						if when == "after a kill" && size == smallFile && !again && !strings.HasPrefix(what, "another") {
							// The mark of a complete stage, for a volume without direct
							// publishing: our save was on the server, and the teammate
							// changed it afterwards. No copy is needed then.
							u.drain(3)
							if u.row().DrainState == metadata.DrainDone {
								copies = 0
							}
						}
						u.ends(theirs, copies)
					})
				}
			}
		}
	}
}

// The record is of the file exactly as the upload left it, or there is none.
func TestRecordOfAnUploadedFile(t *testing.T) {
	other := patternedPayload(largeFile, 7)
	for what, tc := range map[string]struct {
		change func(t *testing.T, dest string) // directly after the upload's last change
		record bool
	}{
		"as the upload left it": {nil, true},
		"another length":        {func(t *testing.T, dest string) { overwrite(t, dest, append(other, "more"...), true) }, false},
		"another date":          {func(t *testing.T, dest string) { overwrite(t, dest, other, false) }, false},
		"another file of the same length and date": {func(t *testing.T, dest string) {
			was, _ := os.Stat(dest)
			swapFile(t, dest, other)
			if err := os.Chtimes(dest, was.ModTime(), was.ModTime()); err != nil {
				t.Fatal(err)
			}
		}, false},
		"no file": {removeFile, false},
	} {
		for _, over := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, over a file %v", what, over), func(t *testing.T) {
				_, spool, d, root := newSpoolWiredHandlerNoDrain(t)
				const name = "clip.mov"
				dest := filepath.Join(root, name)
				body := patternedPayload(largeFile, 1)
				if err := os.WriteFile(dest, body, 0o644); err != nil {
					t.Fatal(err)
				}
				e := writeSpoolEntry(t, spool, name, body)
				if _, err := spool.Meta().MarkDraining(e.ID()); err != nil {
					t.Fatal(err)
				}
				row, err := spool.Meta().Get(e.ID())
				if err != nil {
					t.Fatal(err)
				}
				fi, err := os.Stat(dest)
				if err != nil {
					t.Fatal(err)
				}
				ino := inodeOfPath(t, dest)
				drainRecordHook = nil
				if tc.change != nil {
					drainRecordHook = func(dest string) { tc.change(t, dest) }
				}
				t.Cleanup(func() { drainRecordHook = nil })
				if got := d.recordUploaded(d.nsRoute(), row, dest, ino, fi.ModTime()); got != tc.record {
					t.Errorf("recorded: %v, want %v", got, tc.record)
				}
				if base, _, err := spool.Meta().DrainBase(row.ID); err != nil || base.Uploaded != tc.record {
					t.Errorf("the row's claim is %+v, %v", base, err)
				}
			})
		}
	}
}

// A close that failed can be a write that did not reach the server. The record
// goes, and the retry reads the server's file before the local copy may go.
func TestRefusedEndWithAFailedCloseKeepsNoRecord(t *testing.T) {
	for _, size := range []int{smallFile, largeFile} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			u := startEndless(t, "refused", size, false, nil)
			if _, err := u.spool.Meta().MarkDraining(u.id); err != nil {
				t.Fatal(err)
			}
			if size == largeFile && !u.base().Uploaded {
				t.Fatal("precondition: there is a record")
			}
			if size == smallFile { // the mark of a complete stage
				if err := u.spool.Meta().ClaimDrainBaseStaged(u.id, inodeOfPath(t, u.dest)); err != nil {
					t.Fatal(err)
				}
			}
			f, err := os.Open(u.dest)
			if err != nil {
				t.Fatal(err)
			}
			_ = f.Close() // so the next close of it fails
			u.d.requeueUnadmitted(&pendingDrain{row: u.row(), dest: u.dest, n: int64(size), fd: f})
			if base := u.base(); base.Uploaded || base.Staged || base.Kind != metadata.SpoolBaseClaimed {
				t.Errorf("the claim says that the file is complete: %+v", base)
			}
			// The bytes that did not arrive; the file has its date.
			damaged := append(append([]byte(nil), u.first[:size/2]...), make([]byte, size-size/2)...)
			overwrite(t, u.dest, damaged, true)
			u.ends(damaged, 1)
			copies, _ := filepath.Glob(filepath.Join(u.root, "*conflict*"))
			if len(copies) == 1 {
				if got, err := os.ReadFile(copies[0]); err != nil || !bytes.Equal(got, u.first) {
					t.Errorf("the whole save is not in the copy: %d bytes, %v", len(got), err)
				}
			}
		})
	}
}

func processIO(t *testing.T) (read, written int64) {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("needs /proc/self/io")
	}
	b, err := os.ReadFile("/proc/self/io")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Sscanf(string(b), "rchar: %d\nwchar: %d", &read, &written); err != nil {
		t.Fatal(err)
	}
	return read, written
}

// A large file that nobody wrote since its upload is neither read back from the
// server nor sent again, however often its last step is refused.
func TestFinishedUploadIsNotReadBack(t *testing.T) {
	const size = 48 << 20
	for _, rename := range []bool{false, true} {
		t.Run(fmt.Sprintf("renamed %v", rename), func(t *testing.T) {
			u := startEndless(t, "refused", size, false, nil)
			if rename {
				if err := u.jfs.Rename(u.name, "final.mov"); err != nil {
					t.Fatal(err)
				}
				u.name = "final.mov"
			}
			refused := 0
			admit := u.d.onDrainAdmission
			passes := 0
			u.d.onDrainAdmission = func(name string) *namespaceOperation {
				if passes++; passes%2 == 0 && refused < 3 { // the second one of each try is the last step
					refused++
					return nil
				}
				return admit(name)
			}
			read, written := processIO(t)
			for range 6 {
				drainAllForTest(t, u.d)
			}
			readNow, writtenNow := processIO(t)
			if refused != 3 || u.row().DrainState != metadata.DrainDone {
				t.Fatalf("%d refusals, the row is %s", refused, u.row().DrainState)
			}
			t.Logf("read %d KiB, wrote %d KiB for a file of %d KiB", (readNow-read)>>10, (writtenNow-written)>>10, size>>10)
			if readNow-read > size/8 || writtenNow-written > size/8 {
				t.Errorf("read %d and wrote %d bytes for a file of %d that was complete", readNow-read, writtenNow-written, size)
			}
			u.ends(u.first, 0)
		})
	}
}

// The file that such an upload left on the server moves with a rename of the
// save. Its old name does not stay for everyone else.
func TestRenameAfterAnUploadThatDidNotEnd(t *testing.T) {
	for _, how := range []string{"refused", "killed"} {
		for _, size := range []int{smallFile, largeFile} {
			for _, then := range []string{"", "save again", "over a file", "a teammate's file has the new name"} {
				t.Run(fmt.Sprintf("%s, %d bytes, %s", how, size, then), func(t *testing.T) {
					u := startEndless(t, how, size, false, nil)
					const to = "final.mov"
					dest := filepath.Join(u.root, to)
					theirs := patternedPayload(700, 7)
					if then == "over a file" || strings.HasPrefix(then, "a teammate") {
						if err := os.WriteFile(dest, theirs, 0o644); err != nil {
							t.Fatal(err)
						}
					}
					if then == "over a file" {
						st := u.stat(to)
						if err := u.jfs.handler.store.Insert(metadata.MakeEntry(to, false, st.Size, time.Unix(0, st.Mtim.Nano()), uint64(st.Ino))); err != nil { //nolint:unconvert // uint64 on Darwin
							t.Fatal(err)
						}
					}
					if err := u.jfs.Rename(u.name, to); err != nil {
						t.Fatal(err)
					}
					if strings.HasPrefix(then, "a teammate") {
						// Not listed here, so the rename did not mean this file.
						u.drain(3)
						if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, theirs) {
							t.Errorf("the teammate's file was replaced: %d bytes, %v", len(got), err)
						}
						copies, _ := filepath.Glob(filepath.Join(u.root, "final (conflict*"))
						if len(copies) != 1 {
							t.Fatalf("conflict copies: %q", copies)
						}
						if got, err := os.ReadFile(copies[0]); err != nil || !bytes.Equal(got, u.first) {
							t.Errorf("our save's copy: %d bytes, %v", len(got), err)
						}
						return
					}
					if _, err := os.Lstat(u.dest); !os.IsNotExist(err) {
						t.Errorf("the old name is still on the server: %v", err)
					}
					u.name = to
					want := u.first
					if then == "save again" {
						want = patternedPayload(size, 2)
						u.save(want)
					}
					u.ends(want, 0)
				})
			}
		}
	}
}

// While the volume does not say whether the file is there, the rename has not
// begun: the application's next try finds everything as it was.
func TestRenameWaitsForTheVolumesAnswer(t *testing.T) {
	u := startEndless(t, "refused", smallFile, false, nil)
	if err := os.Chmod(u.root, 0o000); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(u.root, 0o755)
	if os.Geteuid() == 0 {
		t.Skip("root reads every folder")
	}
	if err := u.jfs.Rename(u.name, "final.mov"); err == nil {
		t.Error("the rename is done without the volume")
	}
	if row := u.row(); row.NFSPath != u.name {
		t.Errorf("the save moved to %q", row.NFSPath)
	}
	if err := os.Chmod(u.root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := u.jfs.Rename(u.name, "final.mov"); err != nil {
		t.Fatal(err)
	}
	u.name = "final.mov"
	u.ends(u.first, 0)
}

// The log says that a last step was refused: once for each file and minute.
func TestRefusedLastStepIsLogged(t *testing.T) {
	var logs lockedLog
	if err := jmlog.Init(jmlog.Config{Stderr: &logs}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = jmlog.Init(jmlog.Config{Stderr: os.Stderr}) })
	u := startEndless(t, "refused", smallFile, false, nil)
	u.refuseEnds(1)
	u.drain(2)
	if u.refuse != 0 {
		t.Fatal("precondition: the last step was refused twice")
	}
	count := func() int { return bytes.Count(logs.Bytes(), []byte("the last step of an upload was refused")) }
	for range 2 { // the second time after one more refusal
		if n := count(); n != 1 {
			t.Errorf("%d lines for the refusals of one minute, want 1", n)
		}
		u.d.noteRefusedEnd(u.name)
	}
	u.d.refusedEnds.last[u.name] = time.Now().Add(-61 * time.Second)
	u.d.noteRefusedEnd(u.name)
	u.d.noteRefusedEnd("other.mov")
	if n := count(); n != 3 {
		t.Errorf("%d lines, want one more after a minute and one for another file", n)
	}
}

// Between the look at the server's file and the first write into it, a teammate
// can change it. Then not one byte of it is cut or written.
func TestChangeBeforeTheRewriteStays(t *testing.T) {
	for _, readOnly := range []bool{false, true} {
		for what, change := range map[string]func(dest string, theirs []byte){
			"longer":                 func(dest string, theirs []byte) { overwrite(t, dest, theirs, false) },
			"same length":            func(dest string, theirs []byte) { overwrite(t, dest, theirs[:largeFile], false) },
			"same length, date kept": func(dest string, theirs []byte) { overwrite(t, dest, theirs[:largeFile], true) },
		} {
			t.Run(fmt.Sprintf("%s, read only %v", what, readOnly), func(t *testing.T) {
				if readOnly && os.Geteuid() == 0 {
					t.Skip("root writes every file")
				}
				u := startEndless(t, "refused", largeFile, false, nil)
				// A second name: such a file is written in place (replacesOwn).
				if err := os.Link(u.dest, filepath.Join(t.TempDir(), "second")); err != nil {
					t.Fatal(err)
				}
				u.save(patternedPayload(largeFile, 2))
				theirs := patternedPayload(largeFile+500, 7)
				want := theirs
				if what != "longer" {
					want = theirs[:largeFile]
				}
				looks := 0
				drainCheckedHook = func(dest string) {
					if looks++; looks > 1 {
						return
					}
					change(dest, theirs)
					if readOnly {
						if err := os.Chmod(dest, 0o444); err != nil {
							t.Error(err)
						}
					}
				}
				t.Cleanup(func() { drainCheckedHook = nil })
				u.ends(want, 1)
				if looks == 0 {
					t.Error("precondition: the upload went on to rewrite the file")
				}
			})
		}
	}
}

// A teammate's file under the old name is not ours to move, although our row
// uploaded a file there.
func TestRenameLeavesATeammatesFile(t *testing.T) {
	for _, size := range []int{smallFile, largeFile} {
		u := startEndless(t, "refused", size, false, nil)
		theirs := patternedPayload(size, 7)
		swapFile(t, u.dest, theirs)
		if err := u.jfs.Rename(u.name, "final.mov"); err != nil {
			t.Fatal(err)
		}
		u.drain(3)
		if got, err := os.ReadFile(u.dest); err != nil || !bytes.Equal(got, theirs) {
			t.Errorf("%d bytes: the teammate's file is gone from the old name: %d bytes, %v", size, len(got), err)
		}
		if got, err := os.ReadFile(filepath.Join(u.root, "final.mov")); err != nil || !bytes.Equal(got, u.first) {
			t.Errorf("%d bytes: our save is not under its new name: %d bytes, %v", size, len(got), err)
		}
	}
}

// The rename looks at the uploaded file, then moves the rows, then renames on the
// volume. A teammate's change in between, of the same length and with the old
// date, is not our upload: it keeps the old name, as a teammate's file does
// (TestRenameLeavesATeammatesFile), and our next save has the new one.
func TestRenameSeesATeammatesChangeInBetween(t *testing.T) {
	u := startEndless(t, "refused", largeFile, false, nil)
	if !u.base().Uploaded {
		t.Fatal("precondition: the row has a record")
	}
	theirs := patternedPayload(largeFile, 7)
	u.spool.lockAllShards() // the rows cannot move yet
	done := make(chan error, 1)
	go func() { done <- u.jfs.Rename(u.name, "final.mov") }()
	select {
	case err := <-done:
		u.spool.unlockAllShards()
		t.Fatalf("precondition: the rename waits: %v", err)
	case <-time.After(700 * time.Millisecond):
	}
	overwrite(t, u.dest, theirs, true)
	u.spool.unlockAllShards()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	u.name = "final.mov"
	u.save(patternedPayload(largeFile, 2))
	u.drain(3)
	if got, err := os.ReadFile(u.dest); err != nil || !bytes.Equal(got, theirs) {
		t.Errorf("the teammate's change is gone from the old name: %d bytes, %v", len(got), err)
	}
	if got, err := os.ReadFile(filepath.Join(u.root, u.name)); err != nil || !bytes.Equal(got, patternedPayload(largeFile, 2)) {
		t.Errorf("our save is not under its new name: %d bytes, %v", len(got), err)
	}
	if copies, _ := filepath.Glob(filepath.Join(u.root, "*(conflict*")); len(copies) != 0 {
		t.Errorf("conflict copies: %q, want none", copies)
	}
}

// A Mac that is offline does not ask the volume: the rename is done at once.
func TestOfflineRenameDoesNotAskTheVolume(t *testing.T) {
	u := startEndless(t, "refused", smallFile, false, nil)
	if os.Geteuid() == 0 {
		t.Skip("root reads every folder")
	}
	was := pin.IsOffline()
	t.Cleanup(func() { pin.SetOffline(was) })
	pin.SetOffline(true)
	if err := os.Chmod(u.root, 0o000); err != nil { // an answer would be an error
		t.Fatal(err)
	}
	err := u.jfs.Rename(u.name, "final.mov")
	if chErr := os.Chmod(u.root, 0o755); chErr != nil {
		t.Fatal(chErr)
	}
	pin.SetOffline(false)
	if err != nil {
		t.Fatalf("the rename waits for the volume: %v", err)
	}
	u.drain(3)
	if got, err := os.ReadFile(filepath.Join(u.root, "final.mov")); err != nil || !bytes.Equal(got, u.first) {
		t.Errorf("our save is not under its new name: %d bytes, %v", len(got), err)
	}
	if _, err := os.Lstat(u.dest); !os.IsNotExist(err) {
		t.Errorf("the old name %q still remains on the server after back online: %v", u.name, err)
	}
}
