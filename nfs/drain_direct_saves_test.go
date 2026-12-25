package nfs

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// numberJuiceFS plays juicefs with the one number that the drain has: the
// first message that arrives makes the file with it. Every later one with the
// number writes nothing, and its answer is "made" (JMNewFile.PreIno).
//
// The kernel shows the name when the answer comes, else (show) between two
// tries, or a moment after the next message.
type numberJuiceFS struct {
	t            *testing.T
	meta         *metadata.SpoolStore
	ino          uint64
	file, dest   string
	made         bool
	shown        sync.Once
	answers      []string
	sends, other int
}

func newNumberJuiceFS(t *testing.T, d *Drainer, dest string, answers ...string) *numberJuiceFS {
	j := &numberJuiceFS{t: t, meta: d.spool.Meta(), dest: dest, answers: answers}
	j.file, j.ino = reservedInodeFile(t, d, filepath.Dir(dest), nil)
	d.direct.send = j.send
	t.Cleanup(func() { j.shown.Do(func() {}) }) // no late rename after the test
	return j
}

func (j *numberJuiceFS) show() {
	j.shown.Do(func() {
		if err := os.Rename(j.file, j.dest); err != nil {
			j.t.Error(err)
		}
	})
}

// send answers the n-th message as answers says: "" the truth; "exists" for a
// file that is there; "lost": carried out, no answer; "dropped": not carried
// out, no answer; "lost, seen": lost, and the kernel shows the name; "not sent".
func (j *numberJuiceFS) send(files []jfsNewFile) ([]jfsCreated, error) {
	f, how := files[0], ""
	if f.name != filepath.Base(j.dest) {
		j.other++ // a conflict copy
		p := filepath.Join(filepath.Dir(j.dest), f.name)
		if err := os.WriteFile(p, f.data, f.mode); err != nil {
			j.t.Error(err)
		}
		return []jfsCreated{{ino: 1}}, nil
	}
	if f.preIno != j.ino {
		return nil, fmt.Errorf("sent with number %d, want %d", f.preIno, j.ino)
	}
	j.onRecord(f.data)
	if j.sends < len(j.answers) {
		how = j.answers[j.sends]
	}
	j.sends++
	was := j.made
	if how != "dropped" && how != "not sent" && !j.made {
		if err := os.WriteFile(j.file, f.data, f.mode); err != nil {
			j.t.Error(err)
		}
		_ = os.Chtimes(j.file, f.mtime, f.mtime)
		j.made = true
	}
	if was {
		time.AfterFunc(150*time.Millisecond, j.show)
	}
	switch how {
	case "lost, seen":
		j.show()
		fallthrough
	case "lost", "dropped":
		return nil, &errControlUnknown{errors.New("no answer in time")}
	case "not sent":
		return nil, &errCreateFilesRefused{errControlOldBuffer}
	case "exists":
		if was {
			return []jfsCreated{{err: syscall.EEXIST}}, nil
		}
	}
	if !was {
		j.show() // made and answered now: juicefs tells the kernel
	}
	return []jfsCreated{{ino: j.ino}}, nil
}

// onRecord: the app can stop while a message runs. What the message carries is
// in the database before it leaves.
func (j *numberJuiceFS) onRecord(data []byte) {
	rows, err := j.meta.ListAll()
	if err != nil {
		j.t.Error(err)
	}
	sum := sha256.Sum256(data)
	for _, row := range rows {
		if base, _, err := j.meta.DrainBase(row.ID); err == nil && base.Ino == j.ino && base.Carried(int64(len(data)), sum[:]) {
			return
		}
	}
	j.t.Error("a message left before its bytes were on record")
}

// saveOver saves payload as an application does that writes a file anew.
func saveOver(t *testing.T, spool *SpoolStore, path string, payload []byte) *SpoolEntry {
	t.Helper()
	e, err := spool.OpenWrite(path)
	if err == nil {
		err = e.Truncate(0)
	}
	if err == nil {
		_, err = e.WriteAt(payload, 0)
	}
	if err == nil {
		err = e.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// drainEntryUntilSettled follows a save that gets another row and name.
func drainEntryUntilSettled(t *testing.T, spool *SpoolStore, d *Drainer, e *SpoolEntry) *metadata.SpoolRow {
	t.Helper()
	for i := 0; i < 60 && mustRow(t, spool, e.ID()).DrainState == metadata.DrainReady; i++ {
		drainOnce(t, d)
		time.Sleep(20 * time.Millisecond)
	}
	return mustRow(t, spool, e.ID())
}

func drainRowUntilSettled(t *testing.T, spool *SpoolStore, d *Drainer, id int64) *metadata.SpoolRow {
	t.Helper()
	for i := 0; i < 60; i++ {
		if r := mustRow(t, spool, id); r.DrainState != metadata.DrainReady {
			return r
		}
		drainOnce(t, d)
		time.Sleep(20 * time.Millisecond)
	}
	return mustRow(t, spool, id)
}

// The application saves again after a message whose answer was lost. The
// number still proves that the file is ours; it no longer proves what is in
// it. The row counts as uploaded only when the server holds the newest save.
func TestDrainDirectEndsWithTheNewestSave(t *testing.T) {
	v1, v2, v3 := patternedPayload(5000, 17), patternedPayload(5000, 23), patternedPayload(5000, 29)
	longer, shorter := patternedPayload(9000, 23), patternedPayload(1200, 23)
	grown := append(append([]byte(nil), v1...), v2...)
	for name, tc := range map[string]struct {
		saves   [][]byte
		answers []string
	}{
		"same length":                          {[][]byte{v1, v2}, []string{"lost"}},
		"same length, exists":                  {[][]byte{v1, v2}, []string{"lost", "exists"}},
		"same length, the second is not sent":  {[][]byte{v1, v2}, []string{"lost", "not sent"}},
		"same length, both lost":               {[][]byte{v1, v2}, []string{"lost", "lost"}},
		"same length, both lost, then seen":    {[][]byte{v1, v2}, []string{"lost", "lost, seen"}},
		"shorter, both lost, then seen":        {[][]byte{v1, shorter}, []string{"lost", "lost, seen"}},
		"same length, the first never arrives": {[][]byte{v1, v2}, []string{"dropped"}},
		"longer":                               {[][]byte{v1, longer}, []string{"lost"}},
		"longer, the same start":               {[][]byte{v1, grown}, []string{"lost"}},
		"shorter":                              {[][]byte{v1, shorter}, []string{"lost"}},
		"shorter, exists":                      {[][]byte{v1, shorter}, []string{"lost", "exists"}},
		"empty":                                {[][]byte{v1, nil}, []string{"lost"}},
		"no second save":                       {[][]byte{v1}, []string{"lost"}},
		"three, two lost":                      {[][]byte{v1, v2, v3}, []string{"lost", "lost"}},
		"three, the second makes the file":     {[][]byte{v1, v2, v3}, []string{"dropped", "lost"}},
		"three, the second is not sent":        {[][]byte{v1, v2, v3}, []string{"lost", "not sent"}},
		"three, other lengths":                 {[][]byte{longer, v2, shorter}, []string{"dropped", "lost"}},
		"back to the first":                    {[][]byte{v1, v2, v1}, []string{"dropped", "lost"}},
		"back to the first, and on":            {[][]byte{v1, v2, v1, v3}, []string{"dropped", "lost", "lost"}},
	} {
		for _, hide := range []bool{false, true} {
			for _, restart := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/hidden=%v/restart=%v", name, hide, restart), func(t *testing.T) {
					fixConflictClock(t)
					spool, d := newTestDrainer(t, DrainerConfig{})
					const path = "/proj/settings.xml"
					dest := filepath.Join(d.fuseRoot, path)
					j := newNumberJuiceFS(t, d, dest, tc.answers...)
					// After three tries a stage goes to the name. It meets the
					// file on the server, also when the kernel hides it.
					drainPreInstallHook = func(row *metadata.SpoolRow) {
						if j.made && row.DrainAttempts >= directUnknownTries {
							j.show()
						}
					}
					defer func() { drainPreInstallHook = nil }()
					var id int64
					for i, save := range tc.saves {
						e := saveOver(t, spool, path, save)
						if id != 0 && e.ID() != id {
							t.Fatalf("save %d made row %d, not %d", i, e.ID(), id)
						}
						id = e.ID()
						if i == len(tc.saves)-1 {
							break
						}
						drainOnce(t, d)
						if r := mustRow(t, spool, id); r.DrainState == metadata.DrainDone {
							// The try rewrote the file that it found. The next
							// save is another row's.
							if got, _ := os.ReadFile(dest); i == 0 || hide || !bytes.Equal(got, save) {
								t.Errorf("save %d counts as uploaded; the server holds it: %v", i, bytes.Equal(got, save))
							}
							return
						} else if r.DrainState != metadata.DrainReady {
							t.Fatalf("after save %d the row is %s (%s)", i, r.DrainState, r.LastError)
						}
						if j.made && !hide {
							j.show()
						}
						if restart {
							d = restartTestDrainer(t, spool, d)
							d.direct.send = j.send
						}
						time.Sleep(50 * time.Millisecond) // the pause before the next try
					}
					row := drainRowUntilSettled(t, spool, d, id)
					got, _ := os.ReadFile(dest)
					if row.DrainState != metadata.DrainDone || !bytes.Equal(got, tc.saves[len(tc.saves)-1]) {
						t.Errorf("row %s (%s) after %d messages; the server holds the newest save: %v", row.DrainState, row.LastError, j.sends,
							bytes.Equal(got, tc.saves[len(tc.saves)-1]))
					}
					if entries, _ := os.ReadDir(filepath.Dir(dest)); j.other != 0 || len(entries) != 1 {
						t.Errorf("%d names in the folder and %d other messages, want one file", len(entries), j.other)
					}
				})
			}
		}
	}
}

// The first answer was lost. The save grew over the limit of the direct way,
// and the kernel hides the name, so the stage path runs. It meets the file of
// the first send: that is no conflict.
func TestDrainStageMeetsTheFileOfAnEarlierDirectSend(t *testing.T) {
	for _, name := range []string{"ours", "ours, the kernel shows it a moment later", "foreign"} {
		foreign := name == "foreign"
		t.Run(name, func(t *testing.T) {
			fixConflictClock(t)
			spool, d := newTestDrainer(t, DrainerConfig{})
			const path = "/proj/grows.bin"
			dest := filepath.Join(d.fuseRoot, path)
			j := newNumberJuiceFS(t, d, dest, "lost")
			id := writeSpoolEntry(t, spool, path, patternedPayload(5000, 17)).ID()
			drainOnce(t, d)
			big := patternedPayload(directMaxBytes+10, 5)
			saveOver(t, spool, path, big)
			time.Sleep(50 * time.Millisecond)
			drainPreInstallHook = func(*metadata.SpoolRow) {
				drainPreInstallHook = nil
				switch name {
				case "foreign":
					_ = os.WriteFile(dest, []byte("theirs"), 0o644)
				case "ours":
					j.show()
				default: // the server has the name, and only its rename says so
					rename := drainRenameNoReplace
					drainRenameNoReplace = func(string, string) error {
						drainRenameNoReplace = rename
						time.AfterFunc(150*time.Millisecond, j.show)
						return syscall.EEXIST
					}
				}
			}
			defer func() { drainPreInstallHook = nil }()
			if foreign {
				drainAllForTest(t, d)
				copied := filepath.Join(d.fuseRoot, wentBeside(t, spool, path).Copy)
				if got, _ := os.ReadFile(dest); string(got) != "theirs" {
					t.Fatalf("another client's file has %d bytes now", len(got))
				}
				if got, _ := os.ReadFile(copied); !bytes.Equal(got, big) {
					t.Fatalf("the conflict copy has %d bytes", len(got))
				}
				return
			}
			row := drainRowUntilSettled(t, spool, d, id)
			got, _ := os.ReadFile(dest)
			entries, _ := os.ReadDir(filepath.Dir(dest))
			if row.DrainState != metadata.DrainDone || !bytes.Equal(got, big) || len(entries) != 1 {
				t.Fatalf("row %s (%s), %d names, newest bytes %v", row.DrainState, row.LastError, len(entries), bytes.Equal(got, big))
			}
		})
	}
}

// A rewrite in place records its claim and stops before the first byte: the file
// still holds the save before. The number alone then says nothing, also when the
// kernel hides the name at the next try.
func TestDrainDirectAfterARewriteThatDidNotBegin(t *testing.T) {
	for _, hidden := range []bool{false, true} {
		t.Run(fmt.Sprintf("hidden=%v", hidden), func(t *testing.T) {
			fixConflictClock(t)
			spool, d := newTestDrainer(t, DrainerConfig{})
			const path = "/proj/settings.xml"
			dest := filepath.Join(d.fuseRoot, path)
			v1, v2 := patternedPayload(5000, 17), patternedPayload(5000, 23)
			j := newNumberJuiceFS(t, d, dest, "lost")
			id := saveOver(t, spool, path, v1).ID()
			drainOnce(t, d)
			j.show()
			if e := saveOver(t, spool, path, v2); e.ID() != id {
				t.Fatalf("the second save made row %d", e.ID())
			}
			time.Sleep(50 * time.Millisecond)
			if ok, err := spool.Meta().MarkDraining(id); err != nil || !ok {
				t.Fatal(ok, err)
			}
			at := backendIdentity(t, dest)
			if err := errors.Join(spool.Meta().ClaimDrainBaseOver(id, at.Ino, at.MtimeNs, at.CtimeNs, at.Len), spool.Meta().ResetToReady(id)); err != nil {
				t.Fatal(err)
			}
			if hidden {
				if err := os.Rename(dest, j.file); err != nil {
					t.Fatal(err)
				}
				j.shown = sync.Once{}
			}
			d = restartTestDrainer(t, spool, d)
			d.direct.send = j.send
			row := drainRowUntilSettled(t, spool, d, id)
			if got, err := os.ReadFile(dest); row.DrainState != metadata.DrainDone || !bytes.Equal(got, v2) {
				t.Errorf("row %s (%s), the server has the save before: %v, %v", row.DrainState, row.LastError, bytes.Equal(got, v1), err)
			}
		})
	}
}

// A row from a version that did not record what it sent: the number is
// known, the bytes are not. They are compared. Other bytes are never taken for
// this save, and the newest ones reach the server beside them.
func TestDrainDirectNumberWithoutARecordOfTheBytes(t *testing.T) {
	v1, v2 := patternedPayload(5000, 17), patternedPayload(5000, 23)
	for name, tc := range map[string]struct {
		second []byte
		hide   bool
		state  metadata.DrainState
	}{
		"same bytes":          {v1, false, metadata.DrainDone},
		"same bytes, hidden":  {v1, true, metadata.DrainDone},
		"other bytes":         {v2, false, metadata.DrainDone},
		"other bytes, hidden": {v2, true, metadata.DrainDone},
	} {
		t.Run(name, func(t *testing.T) {
			fixConflictClock(t)
			spool, d := newTestDrainer(t, DrainerConfig{})
			const path = "/proj/old.xml"
			dest := filepath.Join(d.fuseRoot, path)
			j := newNumberJuiceFS(t, d, dest, "lost")
			e := writeSpoolEntry(t, spool, path, v1)
			drainOnce(t, d)
			if !tc.hide {
				j.show()
			}
			if _, err := spool.Meta().Owner().DB().Exec(`UPDATE spool_entries SET claim_sha256=NULL, claim_size=0`); err != nil {
				t.Fatal(err)
			}
			saveOver(t, spool, path, tc.second)
			time.Sleep(50 * time.Millisecond)
			row := drainEntryUntilSettled(t, spool, d, e)
			if row.DrainState != tc.state {
				t.Fatalf("row %s (%s), want %s", row.DrainState, row.LastError, tc.state)
			}
			entries, _ := os.ReadDir(filepath.Dir(dest))
			newest := 0
			for _, e := range entries {
				if got, _ := os.ReadFile(filepath.Join(filepath.Dir(dest), e.Name())); bytes.Equal(got, tc.second) {
					newest++
				}
			}
			if newest != 1 {
				t.Errorf("%d of %d files hold the newest save, want 1", newest, len(entries))
			}
		})
	}
}

// The mark of a complete stage is of the bytes that the row had then. A
// reopen by another way than ReopenReady leaves the mark in the row.
func TestStagedMarkIsOfItsBytes(t *testing.T) {
	fixConflictClock(t)
	spool, d := newTestDrainer(t, DrainerConfig{})
	d.direct = nil
	const path = "/proj/staged.bin"
	dest := filepath.Join(d.fuseRoot, path)
	v1, v2 := patternedPayload(5000, 17), patternedPayload(5000, 23)
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dest, v1, 0o644); err != nil {
		t.Fatal(err)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(dest, &st); err != nil {
		t.Fatal(err)
	}
	id := writeSpoolEntry(t, spool, path, v1).ID()
	if ok, err := spool.Meta().MarkDraining(id); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := spool.Meta().ClaimDrainBaseStaged(id, st.Ino); err != nil {
		t.Fatal(err)
	}
	if err := spool.Meta().ResetToReady(id); err != nil {
		t.Fatal(err)
	}
	writeSpoolEntry(t, spool, path, v2)
	if _, err := spool.Meta().Owner().DB().Exec(`UPDATE spool_entries SET base_mtime_ns=1`); err != nil {
		t.Fatal(err)
	}
	if b, _ := d.rowDrainBase(mustRow(t, spool, id)); !b.Staged {
		t.Fatalf("precondition: %+v", b)
	}
	row := drainRowUntilSettled(t, spool, d, id)
	if got, _ := os.ReadFile(dest); row.DrainState != metadata.DrainDone || !bytes.Equal(got, v2) {
		t.Fatalf("row %s (%s), the server holds the newest save: %v", row.DrainState, row.LastError, bytes.Equal(got, v2))
	}
}
