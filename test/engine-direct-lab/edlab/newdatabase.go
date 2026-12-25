//go:build linux

package main

import (
	"bufio"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"
)

// databaseProgram makes a database, keeps it open, and does what it is told: one group of
// transactions, or a look at the numbers of its file. It is a program of its own, with the
// SQLite of the system, as on a Mac.
const databaseProgram = `
import json, os, sqlite3, sys
path, journal = sys.argv[1:3]
db = sqlite3.connect(path, timeout=60, isolation_level=None)
db.execute("pragma journal_mode=" + journal); db.execute("pragma synchronous=full")
db.execute("create table rows (id integer primary key, body blob)")
fd, good, bad, first, missed = os.open(path, os.O_RDONLY), 0, 0, "", 0
print(json.dumps({"number": os.fstat(fd).st_ino}), flush=True)
for line in sys.stdin:
    if line == "write\n":
        for _ in range(10):
            try:
                db.execute("begin immediate"); db.execute("insert into rows values (?,?)", (good + bad, os.urandom(900))); db.execute("commit"); good += 1
            except sqlite3.Error as e:
                bad += 1; first = first or "%s (%s)" % (e, getattr(e, "sqlite_errorname", "?"))
                try: db.execute("rollback")
                except sqlite3.Error: pass
    for again in range(5): # a list that is read while others remove their journals can miss a name
        listed = [e.inode() for e in os.scandir(os.path.dirname(path)) if e.name == os.path.basename(path)]
        if listed: break
        missed += 1
    print(json.dumps({"good": good, "bad": bad, "first": first, "missed": missed, "name": os.stat(path).st_ino, "file": os.fstat(fd).st_ino, "listed": (listed + [0])[0]}), flush=True)
`

// openDatabase is one database that a program made on the volume and keeps open.
type openDatabase struct {
	name   string // relative to the volume
	number uint64 // the file's number when it was new
	in     io.WriteCloser
	out    *bufio.Scanner
	now    struct {
		Number, Name, File, Listed uint64
		Good, Bad                  int    // transactions that the program was told are done, or refused
		Missed                     int    // lists of the folder without the file
		First                      string // the first refusal
	}
}

func (d *openDatabase) answer() error {
	if !d.out.Scan() {
		return fmt.Errorf("the program with %s ended: %w", d.name, errors.Join(d.out.Err(), io.EOF))
	}
	return json.Unmarshal(d.out.Bytes(), &d.now)
}

func (d *openDatabase) do(what string) error {
	if _, err := io.WriteString(d.in, what+"\n"); err != nil {
		return err
	}
	return d.answer()
}

// onServer opens a copy of the server's files and counts the rows.
func (d *openDatabase) onServer() (rows int, check string, err error) {
	copied := filepath.Join("/var", "ed-copy-"+filepath.Base(d.name))
	for _, more := range []string{"", "-journal", "-wal"} {
		_ = os.Remove(copied + more)
		b, err := os.ReadFile(filepath.Join(mate, d.name) + more)
		if err == nil {
			err = os.WriteFile(copied+more, b, 0o600)
		}
		if err != nil && (more == "" || !os.IsNotExist(err)) {
			return 0, "", err
		}
	}
	_ = os.Remove(copied + "-shm")
	db, err := sql.Open("sqlite", copied)
	if err != nil {
		return 0, "", err
	}
	defer db.Close()
	return rows, check, errors.Join(db.QueryRow(`PRAGMA integrity_check`).Scan(&check), db.QueryRow(`SELECT count(*) FROM rows`).Scan(&rows))
}

// caseNewDatabase: programs make databases on the volume and keep them open. They change
// them in groups of ten transactions, and pause so long that the files are uploaded. SQLite
// looks at the number of its file before each change, and refuses the change ("attempt to
// write a readonly database") when the name has another number than the open file.
//
// -files databases (10) for each of the two kinds of journal, -rounds groups (5), a pause
// of -pause. -again: the server is killed in the middle and starts again, the mount stays.
func caseNewDatabase(l *lab, r *result) {
	groups, each, pause := l.rounds, l.files, l.pause
	if each == 0 {
		each = 10
	}
	if l.again {
		if l.arm != "direct" {
			fail("-again needs -arm direct: a start after a kill needs macOS for the mount")
		}
		l.starter = newStarter()
	}
	l.start(serverOpts{})
	must(os.MkdirAll(filepath.Join(vol, l.dir, "db"), 0o755), "folder")
	var all []*openDatabase
	for _, journal := range []string{"DELETE", "WAL"} {
		for i := range each {
			d := &openDatabase{name: fmt.Sprintf("%s/db/%s-%d.db", l.dir, journal, i)}
			cmd := exec.Command("python3", "-u", "-c", databaseProgram, filepath.Join(vol, d.name), journal)
			cmd.Stderr = os.Stderr
			in, e1 := cmd.StdinPipe()
			out, e2 := cmd.StdoutPipe()
			must(errors.Join(e1, e2, cmd.Start()), "a program with a database")
			d.in, d.out = in, bufio.NewScanner(out)
			defer func() { _ = d.in.Close(); _ = cmd.Wait() }()
			all = append(all, d)
		}
	}
	begin := time.Now()
	for _, d := range all {
		must(d.answer(), "make a database")
		d.number = d.now.Number
	}
	r.set("made_s", round(time.Since(begin).Seconds()))
	other, notWhole := map[string]int{}, map[string]int{}
	looks := 0
	see := func(when string) {
		for _, d := range all {
			if looks++; d.now.Name != d.number || d.now.File != d.number || d.now.Listed != d.number {
				other[when]++
				logf("%s, %s: number %d by name, %d by the open file, %d listed, first %d", when, d.name, d.now.Name, d.now.File, d.now.Listed, d.number)
			}
		}
	}
	tell := func(what string, kill bool) {
		var wg sync.WaitGroup
		for _, d := range all {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := l.rec.do(what, func() error { return d.do(what) }); err != nil {
					logf("%v", err)
				}
			}()
		}
		if kill {
			time.Sleep(100 * time.Millisecond)
			l.killServer(2 * time.Second)
		}
		wg.Wait()
	}
	for g := range groups {
		tell("write", l.again && g == groups/2)
		see("after a group")
		time.Sleep(pause)
		drained := l.drained(l.drainLimit())
		tell("look", false)
		see("after a pause")
		time.Sleep(1500 * time.Millisecond) // the teammate's client keeps attributes for a second
		for _, d := range all {
			if rows, check, err := d.onServer(); err != nil || check != "ok" || rows != d.now.Good || drained != nil {
				notWhole["after a pause"]++
				logf("%s after group %d on the server: %d rows of %d, %.80s, %v, %v", d.name, g, rows, d.now.Good, check, err, drained)
			}
		}
	}
	good, bad, first, missed := map[string]int{}, 0, "", 0
	for i, d := range all {
		good[[]string{"DELETE", "WAL"}[i/each]] += d.now.Good
		missed += d.now.Missed
		if bad += d.now.Bad; first == "" {
			first = d.now.First
		}
	}
	want := each * groups * 10
	r.set("good_delete", good["DELETE"])
	r.set("good_wal", good["WAL"])
	r.set("lists_without_the_file", missed)
	r.check("every transaction is done", bad == 0 && good["DELETE"]+good["WAL"] == 2*want, "%d of %d refused: %s", bad, 2*want, first)
	r.check("the number stays, by name, by the open file and in the list", len(other) == 0, "%v of %d looks", other, looks)
	r.check("whole on the server after each pause", len(notWhole) == 0, "%v of %d", notWhole, groups*len(all))
	l.rec.report(r)
}
