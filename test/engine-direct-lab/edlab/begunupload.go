//go:build linux

package main

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// saveByRename is how most programs save: a new file over the old one.
func saveByRename(path string, body []byte) error {
	return errors.Join(writeSynced(path+".tmp", body), os.Rename(path+".tmp", path))
}

// offlineNow cuts the link, or brings it back, and waits until the app knows.
func (l *lab) offlineNow(offline bool) {
	l.link(!offline)
	for end := time.Now().Add(90 * time.Second); l.offline() != offline; time.Sleep(200 * time.Millisecond) {
		if time.Now().After(end) {
			fail("the app does not notice the link: offline %v", !offline)
		}
	}
}

// onServer compares the server's folder with want: these files and no other name.
func (l *lab) onServer(r *result, want map[string][]byte) {
	exp := expected{}
	for name, body := range want {
		exp.set(l.dir+"/"+name, sum(body))
	}
	l.compare(r, "the server has the last save of each file", exp)
	entries, err := os.ReadDir(filepath.Join(mate, l.dir))
	var other []string
	for _, e := range entries {
		if _, ok := want[e.Name()]; !ok {
			other = append(other, e.Name())
		}
	}
	r.check("the server has no other name", err == nil && len(other) == 0, "%s %s", strings.Join(other, ", "), errText(err))
}

// caseBegunUpload: the link comes back for a moment and dies in the middle of
// the uploads of files that were saved in place offline, and that have a second name.
// Then the user goes on:
// saves again by rename, and gives files other names. JuiceFS shows an upload in
// steps, so the server has empty files or half ones then. In the end it must have the last saves under the last names only.
func caseBegunUpload(l *lab, r *result) {
	const size = 12 * mib
	l.start(serverOpts{class: "fast"}) // several uploads at a time, also on a thin link
	dir := filepath.Join(vol, l.dir)
	files := []string{"again.mov", "moved.mov", "both.mov"}
	for i, name := range files {
		must(writeSynced(filepath.Join(dir, name), content(uint64(300+i), 100_000)), "a file of the server")
	}
	must(l.drained(l.drainLimit()), "the first upload")
	// A file with a second name is written in place by its upload. Any other gets its
	// whole new file in one step (saveinplace), and is never half there.
	links := filepath.Join(mate, l.dir+"-links")
	must(os.MkdirAll(links, 0o755), "folder for the second names")
	for _, name := range files {
		must(os.Link(filepath.Join(mate, l.dir, name), filepath.Join(links, name)), "a second name")
	}
	l.offlineNow(true)
	for i, name := range files {
		must(writeSynced(filepath.Join(dir, name), content(uint64(400+i), size)), "save in place")
	}
	l.link(true)
	begun := func(name string) int64 {
		fi, err := os.Stat(filepath.Join(mate, l.dir, name))
		if err != nil || fi.Size() == 100_000 {
			return -1
		}
		return fi.Size()
	}
	for end := time.Now().Add(120 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		n := 0
		for _, name := range files {
			if begun(name) >= 0 {
				n++
			}
		}
		if n == len(files) {
			break
		}
		if time.Now().After(end) {
			fail("%d of %d uploads began", n, len(files))
		}
	}
	half := 0
	for _, name := range files {
		n := begun(name)
		r.set("sent_"+name, n)
		if n >= 0 && n < size {
			half++
		}
	}
	l.offlineNow(true)
	r.check("the link died in the middle of the uploads", half == len(files), "%d of %d files are half sent", half, len(files))

	at := func(name string) string { return filepath.Join(dir, name) }
	small := content(500, 40_000)
	step := func(what string, err error) { r.check(what, err == nil, "%s", errText(err)) }
	step("save by rename over a half-sent file", saveByRename(at("again.mov"), small))
	step("rename a half-sent file", os.Rename(at("moved.mov"), at("moved-2.mov")))
	step("rename a half-sent file and save it again", errors.Join(os.Rename(at("both.mov"), at("both-2.mov")), saveByRename(at("both-2.mov"), small)))
	l.offlineNow(false)
	l.onServer(r, map[string][]byte{"again.mov": small, "moved-2.mov": content(401, size), "both-2.mov": small})
	l.rec.report(r)
}

// caseManySaves: 200 saves by rename online and 50 offline, one after another over
// ten files, so that saves meet uploads in each state. No save may become a
// conflict copy. It also counts how long the app's list has its own number for a
// file that is uploaded, instead of the server's.
func caseManySaves(l *lab, r *result) {
	l.start(serverOpts{})
	dir := filepath.Join(vol, l.dir)
	want := map[string][]byte{}
	seed := uint64(5000)
	save := func(i int) {
		seed++
		name := "doc-" + string(rune('a'+i%10)) + ".txt"
		body := content(seed, 30_000+int(seed%7)*1000)
		must(l.rec.do("save "+name, func() error { return saveByRename(filepath.Join(dir, name), body) }), "save "+name)
		want[name] = body
	}
	var took []float64
	for i := range 200 {
		began := time.Now()
		save(i)
		took = append(took, time.Since(began).Seconds())
		time.Sleep(time.Duration(50+i*37%400) * time.Millisecond)
	}
	r.set("online_save_median_s", round(median(took)))
	must(l.drained(l.drainLimit()), "the uploads")
	db, err := sql.Open("sqlite", "file:"+state+"/metadata.db?mode=ro")
	must(err, "open the app's list")
	defer db.Close()
	begin := time.Now()
	for _, wait := range []int{0, 2, 10} {
		time.Sleep(time.Until(begin.Add(time.Duration(wait) * time.Second)))
		var n int
		must(db.QueryRow(`SELECT count(*) FROM entries WHERE inode<0 AND is_dir=0 AND name LIKE 'doc-%'`).Scan(&n), "read the app's list")
		r.set([]string{"own_number_after_0s", "own_number_after_2s", "own_number_after_10s"}[min(wait/2, 2)], n)
	}
	l.offlineNow(true)
	for i := range 50 {
		save(i)
	}
	l.offlineNow(false)
	l.onServer(r, want)
	l.rec.report(r)
}
