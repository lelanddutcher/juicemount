//go:build linux

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// caseOfflineSave: an editor goes on working without a link. Files are saved by
// rename over files of the server, with the "._" files that macOS keeps beside
// them and with the hidden name that it gives to an open file. First in the seconds
// in which the app does not know yet that the link is gone, then offline.
//
// Offline each call must work and end in a second. Back online the server has the
// last save of each file, and no other name.
func caseOfflineSave(l *lab, r *result) {
	l.start(serverOpts{})
	dir := filepath.Join(vol, l.dir)
	want := map[string][]byte{}
	files := []string{"early.prproj", "a.prproj", "b.prproj", "open.prproj"}
	for i, name := range files {
		want[name], want["._"+name] = content(uint64(100+i), 50_000), content(uint64(200+i), 4096)
		must(writeSynced(filepath.Join(dir, name), want[name]), "a file of the server")
		must(writeSynced(filepath.Join(dir, "._"+name), want["._"+name]), "its tag")
	}
	must(l.drained(l.drainLimit()), "the first upload")
	time.Sleep(3 * time.Second) // the list of the server's files is up to date

	seed := uint64(1000)
	// The calls of `cp new X.tmp && mv X.tmp X` on macOS.
	save := func(name string, tag, open bool) error {
		seed++
		body, x := content(seed, 40_000), filepath.Join(dir, name)
		tmp, side := x+".tmp", filepath.Join(dir, "._"+name)
		if err := errors.Join(writeSynced(side+".tmp", content(seed+1, 4096)), writeSynced(tmp, body)); err != nil {
			return err
		}
		if !tag {
			if err := os.Remove(side + ".tmp"); err != nil {
				return err
			}
		}
		if open { // macOS takes "no such file" for "done"
			if err := os.Rename(x, filepath.Join(dir, ".nfs.2005111e.4617")); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		if err := os.Rename(tmp, x); err != nil {
			return err
		}
		want[name] = body
		if tag {
			if err := os.Rename(side+".tmp", side); err != nil {
				return err
			}
			want["._"+name] = content(seed+1, 4096)
		}
		if open {
			_ = os.Remove(filepath.Join(dir, ".nfs.2005111e.4617"))
		}
		return nil
	}
	step := func(name string, f func() error) {
		begin := time.Now()
		err := l.rec.do(name, f)
		took := time.Since(begin)
		r.check(name, err == nil && took < time.Second, "%.2f s, %s", took.Seconds(), errText(err))
	}

	l.link(false)
	begin := time.Now()
	err := l.rec.do("save before the app is offline", func() error { return save("early.prproj", false, false) })
	r.check("a save before the app is offline works", err == nil, "%.1f s, %s", time.Since(begin).Seconds(), errText(err))
	r.set("early_save_s", round(time.Since(begin).Seconds()))
	for end := time.Now().Add(90 * time.Second); !l.offline(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(end) {
			fail("the app does not notice that the link is gone")
		}
	}
	r.set("offline_after_s", round(time.Since(begin).Seconds()))

	step("save", func() error { return save("a.prproj", false, false) })
	step("save with a tag", func() error { return save("b.prproj", true, false) })
	step("save again", func() error { return save("a.prproj", true, false) })
	step("save a file that is open", func() error { return save("open.prproj", false, true) })
	step("save a file that is open, again", func() error { return save("open.prproj", true, true) })
	step("save a new file", func() error { return save("new.prproj", true, false) })
	step("save a new file again", func() error { return save("new.prproj", true, false) })
	step("delete a new file", func() error {
		p := filepath.Join(dir, "gone.txt")
		return errors.Join(writeSynced(p, []byte("x")), os.Remove(p))
	})
	step("rename a new file", func() error {
		p := filepath.Join(dir, "first.txt")
		want["second.txt"] = []byte("x")
		return errors.Join(writeSynced(p, []byte("x")), os.Rename(p, filepath.Join(dir, "second.txt")))
	})
	for what, f := range map[string]func() error{
		"delete": func() error { return os.Remove(filepath.Join(dir, "._early.prproj")) },
		"rename": func() error { return os.Rename(filepath.Join(dir, "._early.prproj"), filepath.Join(dir, "other")) },
	} {
		begin := time.Now()
		err := f()
		r.check(what+" of a file that is only on the server says so at once", errors.Is(err, syscall.ENXIO) && time.Since(begin) < time.Second,
			"%.2f s, %s", time.Since(begin).Seconds(), errText(err))
	}

	l.link(true)
	for end := time.Now().Add(90 * time.Second); l.offline() && time.Now().Before(end); {
		time.Sleep(200 * time.Millisecond)
	}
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
	l.rec.report(r)
	// The names of a failed operation stay refused, so the log must not have one.
	log, _ := os.ReadFile(state + "/server.log")
	r.check("no name was held", !strings.Contains(string(log), "its names are held"), "%s", fmt.Sprint(strings.Count(string(log), "its names are held")))
}

func (l *lab) offline() bool {
	var s struct {
		Offline bool `json:"offline"`
	}
	b, err := httpGet("http://" + httpAddr + "/spool")
	return err == nil && json.Unmarshal(b, &s) == nil && s.Offline
}
