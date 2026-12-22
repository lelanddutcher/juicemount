package main

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// A disk that does not flush for some seconds: a sleeping drive, a full cache,
// a busy machine. strace holds each flush of the app for that time. Only Linux
// has it; elsewhere these scenarios are left out.

func straceMissing() bool {
	_, err := exec.LookPath("strace")
	return err != nil
}

// hold makes each of these system calls of the app take d, until the returned
// call.
func (l *lab) hold(calls string, d time.Duration) (release func() error, err error) {
	log := l.path("strace.txt")
	cmd := exec.Command("strace", "-f", "-tt", "-T", "-o", log, "-p", strconv.Itoa(l.cmd.Process.Pid),
		"-e", "trace="+calls, "-e", fmt.Sprintf("inject=%s:delay_enter=%d", calls, d.Microseconds()))
	said := l.path("strace.err")
	stderr, err := os.Create(said)
	if err != nil {
		return nil, err
	}
	defer stderr.Close()
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	release = func() error {
		_ = cmd.Process.Signal(os.Interrupt) // strace lets the app go on
		defer time.AfterFunc(2*time.Second, func() { _ = cmd.Process.Kill() }).Stop()
		_ = cmd.Wait()
		if !l.callHeld() {
			return errors.New("no call was held")
		}
		return nil
	}
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if b, _ := os.ReadFile(said); strings.Contains(string(b), "attached") {
			return release, nil
		}
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	b, _ := os.ReadFile(said)
	return nil, fmt.Errorf("strace did not attach: %s", b)
}

// callHeld reports whether a call of the app met the hold.
func (l *lab) callHeld() bool {
	b, _ := os.ReadFile(l.path("strace.txt"))
	return strings.Contains(string(b), "(")
}

// slowFlush saves two files at once. At a random moment the disk stops flushing
// for d. Both saves must end, soon after the disk works again, and both files
// must land whole.
func slowFlush(round int, d time.Duration) scenario {
	second := pattern(20<<20, 41)
	return scenario{name: fmt.Sprintf("slow flush of %.0f s during two saves %d", d.Seconds(), round), want: big, target: "render.mov", mustRecover: true, run: func(l *lab) error {
		if err := l.start(appConfig{}); err != nil {
			return err
		}
		ended := make(chan error, 2)
		go func() { ended <- l.save("render.mov", big, true) }()
		go func() { ended <- l.save("second.mov", second, true) }()

		holdAt := rand.New(rand.NewSource(int64(round))).Int63n(int64(len(big) + len(second)))
		for deadline := time.Now().Add(20 * time.Second); l.spooled() < holdAt && len(ended) == 0; time.Sleep(200 * time.Microsecond) {
			if time.Now().After(deadline) {
				return errors.New("the saves did not start")
			}
		}
		release, err := l.hold("fsync,fdatasync", d)
		if err != nil {
			return err
		}
		time.Sleep(d + 200*time.Millisecond)
		if err := release(); err != nil {
			return err
		}
		for range 2 {
			select {
			case err := <-ended:
				if err != nil {
					return fmt.Errorf("a save failed: %w", err)
				}
			case <-time.After(30 * time.Second):
				return errors.New("a save did not end within 30 s after the disk worked again")
			}
		}
		for deadline := time.Now().Add(uploadTime); l.queued() != 0 || l.copies(big) == 0 || l.copies(second) == 0; time.Sleep(50 * time.Millisecond) {
			if time.Now().After(deadline) {
				return errors.New("the two files did not land")
			}
		}
		for name, body := range map[string][]byte{"render.mov": big, "second.mov": second} {
			if b, err := os.ReadFile(l.path("nas", name)); err != nil || string(b) != string(body) {
				return fmt.Errorf("%s on the NAS is not the save: %v", name, err)
			}
		}
		l.kill()
		return nil
	}}
}

// stuckUpload writes on while the upload of the first part hangs in one call to
// the server. The app must get an error, not "try later" for ever, and the
// first part must stay on this disk and land after a new start.
func stuckUpload() scenario {
	return scenario{name: "save: more bytes while the upload hangs", mustRecover: true, run: func(l *lab) error {
		if err := l.start(appConfig{}); err != nil {
			return err
		}
		if err := l.save("clip.mov", saved, true); err != nil {
			return err
		}
		release, err := l.hold("rename,renameat,renameat2,link,linkat", 10*time.Minute) // the upload takes the public name
		if err != nil {
			return err
		}
		for deadline := time.Now().Add(20 * time.Second); !l.callHeld(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				return errors.New("the upload never took the public name")
			}
		}
		f, err := l.v.OpenFile("clip.mov", 0o644)
		if err != nil {
			return err
		}
		if _, err := f.Seek(int64(len(saved)), io.SeekStart); err != nil {
			return err
		}
		start := time.Now()
		err = tryLater(func() error { _, err := f.Write(strayBody); return err })
		took := time.Since(start).Round(time.Second)
		_ = l.cmd.Process.Kill()
		if err := release(); err != nil { // the app cannot end while strace holds it
			return err
		}
		l.kill()
		if err == nil || errors.Is(err, os.ErrInvalid) || took > 160*time.Second {
			return fmt.Errorf("the write must fail within 160 s: %v after %v", err, took)
		}
		return nil
	}}
}

// spooled is the size of all waiting files.
func (l *lab) spooled() (n int64) {
	files, _ := filepath.Glob(l.strayFile("*"))
	for _, f := range files {
		if fi, err := os.Stat(f); err == nil {
			n += fi.Size()
		}
	}
	return n
}
