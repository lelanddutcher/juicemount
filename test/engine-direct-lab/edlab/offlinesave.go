//go:build linux

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
	files := []string{"early.prproj", "early-open.prproj", "a.prproj", "b.prproj", "open.prproj", "over.prproj"}
	for i, name := range files {
		want[name], want["._"+name] = content(uint64(100+i), 50_000), content(uint64(200+i), 4096)
		must(writeSynced(filepath.Join(dir, name), want[name]), "a file of the server")
		must(writeSynced(filepath.Join(dir, "._"+name), want["._"+name]), "its tag")
	}
	must(l.drained(l.drainLimit()), "the first upload")
	time.Sleep(3 * time.Second) // the list of the server's files is up to date

	var mu sync.Mutex // want and seed
	seed := uint64(1000)
	// The calls of `cp new X.tmp && mv X.tmp X` on macOS.
	save := func(name string, tag, open bool) error {
		mu.Lock()
		seed += 2
		n := seed
		mu.Unlock()
		note := func(name string, body []byte) {
			mu.Lock()
			defer mu.Unlock()
			want[name] = body
		}
		body, x := content(n, 40_000), filepath.Join(dir, name)
		tmp, side := x+".tmp", filepath.Join(dir, "._"+name)
		if err := errors.Join(writeSynced(side+".tmp", content(n+1, 4096)), writeSynced(tmp, body)); err != nil {
			return err
		}
		if !tag {
			if err := os.Remove(side + ".tmp"); err != nil {
				return err
			}
		}
		hidden := fmt.Sprintf(".nfs.%08x.4617", 0x20051000+n)
		if open { // macOS takes "no such file" for "done"
			if err := os.Rename(x, filepath.Join(dir, hidden)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		if err := os.Rename(tmp, x); err != nil {
			return err
		}
		note(name, body)
		if tag {
			if err := os.Rename(side+".tmp", side); err != nil {
				return err
			}
			note("._"+name, content(n+1, 4096))
		}
		if open {
			_ = os.Remove(filepath.Join(dir, hidden))
		}
		return nil
	}
	step := func(name string, f func() error) {
		begin := time.Now()
		err := within(20*time.Second, name, func() error { return l.rec.do(name, f) })
		took := time.Since(begin)
		r.check(name, err == nil && took < time.Second, "%.2f s, %s", took.Seconds(), errText(err))
	}

	l.link(false)
	begin := time.Now()
	var early sync.WaitGroup
	for name, open := range map[string]bool{"early.prproj": false, "early-open.prproj": true} {
		early.Go(func() {
			begin := time.Now()
			err := l.rec.do("save "+name, func() error { return save(name, false, open) })
			mu.Lock()
			defer mu.Unlock()
			r.check("before the app is offline, a save of "+name+" works", err == nil, "%.1f s, %s", time.Since(begin).Seconds(), errText(err))
		})
	}
	for end := time.Now().Add(90 * time.Second); !l.offline(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(end) {
			fail("the app does not notice that the link is gone")
		}
	}
	r.set("offline_after_s", round(time.Since(begin).Seconds()))
	_ = within(2*time.Minute, "the saves before the app was offline", func() error { early.Wait(); return nil })
	r.set("early_saves_s", round(time.Since(begin).Seconds()))

	step("save", func() error { return save("a.prproj", false, false) })
	step("save with a tag", func() error { return save("b.prproj", true, false) })
	step("save again", func() error { return save("a.prproj", true, false) })
	step("save a file that is open", func() error { return save("open.prproj", false, true) })
	step("save a file that is open, again", func() error { return save("open.prproj", true, true) })
	// `cp new x` on macOS reads the "._" file, cuts x, writes it, and then writes
	// into the "._" file that is there.
	step("copy over a file with a tag", func() error {
		x, side := filepath.Join(dir, "over.prproj"), filepath.Join(dir, "._over.prproj")
		tag, err := readUncached(side)
		if err != nil || !bytes.Equal(tag, want["._over.prproj"]) {
			return fmt.Errorf("the tag has %d bytes: %w", len(tag), errors.Join(err, errors.New("not right")))
		}
		body := content(7, 30_000)
		f, err := os.OpenFile(x, os.O_WRONLY|os.O_TRUNC, 0)
		if err != nil {
			return err
		}
		_, err = f.Write(body)
		if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
			return err
		}
		if f, err = os.OpenFile(side, os.O_WRONLY, 0); err != nil {
			return err
		}
		_, err = f.WriteAt([]byte("another tag"), 100)
		copy(tag[100:], "another tag")
		want["over.prproj"], want["._over.prproj"] = body, tag
		return errors.Join(err, f.Sync(), f.Close())
	})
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
		err := within(20*time.Second, what, f)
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

// within ends the case when f does not come back.
func within(limit time.Duration, what string, f func() error) error {
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(limit):
		fail("%s: no answer after %v", what, limit)
		return nil
	}
}

func (l *lab) offline() bool {
	var s struct {
		Offline bool `json:"offline"`
	}
	b, err := httpGet("http://" + httpAddr + "/spool")
	return err == nil && json.Unmarshal(b, &s) == nil && s.Offline
}
