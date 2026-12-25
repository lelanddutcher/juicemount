package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
)

const bystander = "other.mov" // a file on the NAS that no fault touches

// settleTime is how long a relaunched app may take to recover alone. A file
// that is still in the upload queue gets uploadTime: a busy machine is slow.
const (
	settleTime = 6 * time.Second
	uploadTime = 40 * time.Second
)

// lab is one scenario's private NAS folder, spool and database.
type lab struct {
	dir   string
	cmd   *exec.Cmd
	stdin io.Closer
	ready appReady
	v     *nfsc.Target
}

func (l *lab) path(parts ...string) string {
	return filepath.Join(append([]string{l.dir}, parts...)...)
}

func (l *lab) db() string { return l.path("meta.db") }

// launch starts the app and returns the reason when it refuses to serve.
func (l *lab) launch(cfg appConfig) (refused string, err error) {
	if _, statErr := os.Stat(l.db()); statErr == nil {
		_ = labSQL(l.db(), `DROP TRIGGER IF EXISTS lab_fault`)
	}
	cfg.Dir = l.dir
	raw, _ := json.Marshal(cfg)
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(), "FAULT_LAB_APP="+string(raw), "JM_SPOOL_SWEEP_IDLE_SEC=1")
	logFile, err := os.OpenFile(l.path("app.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return "", err
	}
	defer logFile.Close()
	cmd.Stderr = logFile
	in, _ := cmd.StdinPipe()
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		return "", err
	}
	l.cmd, l.stdin, l.ready = cmd, in, appReady{}
	line, readErr := bufio.NewReader(out).ReadBytes('\n')
	if err := json.Unmarshal(line, &l.ready); err != nil {
		l.kill()
		return "", fmt.Errorf("app said %q (%v), see %s", line, readErr, l.path("app.log"))
	}
	if l.ready.Refused != "" {
		l.kill()
		return l.ready.Refused, nil
	}
	// The client library picks a random local port, which can be in use.
	c, err := rpc.DialTCP("tcp", l.ready.NFS, false)
	for n := 0; err != nil && n < 20; n++ {
		c, err = rpc.DialTCP("tcp", l.ready.NFS, false)
	}
	if err != nil {
		return "", err
	}
	l.v, err = (&nfsc.Mount{Client: c}).Mount(l.ready.Export, rpc.NewAuthUnix("lab", 0, 0).Auth())
	return "", err
}

func (l *lab) kill() {
	if l.cmd != nil {
		_ = l.cmd.Process.Kill()
		_ = l.cmd.Wait()
		_ = l.stdin.Close()
		l.cmd = nil
	}
}

// waitDeath reports whether the armed fault killed the app.
func (l *lab) waitDeath(d time.Duration) bool {
	done := make(chan struct{})
	go func() { _ = l.cmd.Wait(); close(done) }()
	select {
	case <-done:
		l.cmd = nil
		return true
	case <-time.After(d):
		_ = l.cmd.Process.Kill()
		<-done
		l.cmd = nil
		return false
	}
}

// save creates name and writes body. commit sends the fsync an app sends.
func (l *lab) save(name string, body []byte, commit bool) error {
	var f *nfsc.File
	if err := tryLater(func() (err error) { f, err = l.v.OpenFile(name, 0o644); return err }); err != nil {
		return err
	}
	for off := 0; off < len(body); {
		if _, err := f.Seek(int64(off), io.SeekStart); err != nil {
			return err
		}
		n := min(1<<20, len(body)-off)
		if err := tryLater(func() error { _, err := f.Write(body[off : off+n]); return err }); err != nil {
			return err
		}
		off += n
	}
	if commit {
		return tryLater(f.Close)
	}
	return nil
}

// tryLater repeats call while the server answers "try later", as the macOS
// client does. This Go client reports that answer as os.ErrInvalid.
func tryLater(call func() error) error {
	for start := time.Now(); ; {
		if err := call(); !errors.Is(err, os.ErrInvalid) || time.Since(start) > 3*time.Minute {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (l *lab) read(name string) ([]byte, error) {
	f, err := l.v.Open(name)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(f)
}

type heldFile struct {
	Path   string `json:"path"`
	State  string `json:"drain_state"`
	Reason string `json:"last_error"`
}

func (l *lab) held() ([]heldFile, error) {
	resp, err := http.Get(l.ready.Status)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var st struct {
		Error   string     `json:"error"`
		Entries []heldFile `json:"entries"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return nil, err
	}
	var out []heldFile
	for _, e := range st.Entries {
		if e.State == "failed" {
			out = append(out, e)
		}
	}
	if st.Error != "" {
		return out, errors.New(st.Error)
	}
	return out, nil
}

// queued counts rows that still have work to do.
func (l *lab) queued() int {
	resp, err := http.Get(l.ready.Status)
	if err != nil {
		return -1
	}
	defer resp.Body.Close()
	var st struct {
		Pending int `json:"pending_files"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&st)
	return st.Pending
}

// copies counts the exact bytes on the NAS and in the spool folder.
func (l *lab) copies(body []byte) (n int) {
	want := sha256.Sum256(body)
	for _, root := range []string{l.path("nas"), l.path("spool")} {
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil || !d.Type().IsRegular() {
				return nil
			}
			if fi, err := d.Info(); err != nil || fi.Size() != int64(len(body)) {
				return nil
			}
			if b, err := os.ReadFile(p); err == nil && sha256.Sum256(b) == want {
				n++
			}
			return nil
		})
	}
	return n
}

func (l *lab) copyExists(body []byte) bool { return l.copies(body) > 0 }

// result is one table row.
type result struct {
	Step, Refused      string
	Planned            bool // the fault concerns the whole volume: refusing is right
	Safe, Visible      bool
	Alone, Bystander   bool
	Held, StatusErr    string
	Setup              error
	NothingToKeep      bool // no acknowledged bytes exist in this scenario
	NothingToRecover   bool // the fault leaves only a stray file, not a save
	Unlisted           bool
	MustRecover        bool
	RefusedAfterSettle bool
	Overwritten        bool // another client's bytes are gone
	Conflicts          int
	FalseConflict      bool // a conflict copy, and no other client wrote the file
}

func (r result) yes(b bool) string {
	if b {
		return "yes"
	}
	return "NO"
}

func (r result) row() string {
	refused := "no"
	if r.Refused != "" {
		refused = "YES: " + r.Refused
	} else if r.RefusedAfterSettle {
		refused = "YES, at the launch after"
	}
	if r.Setup != nil {
		return fmt.Sprintf("| %s | lab error: %v | | | | |", r.Step, r.Setup)
	}
	if r.Planned {
		return fmt.Sprintf("| %s | %s | - | - | - | whole-volume fault |", r.Step, refused)
	}
	safe, visible, alone := r.yes(r.Safe), r.yes(r.Visible), r.yes(r.Alone)
	if r.NothingToKeep {
		safe = "-"
	}
	if r.NothingToRecover {
		visible, alone = "-", "-"
	}
	held := strings.ReplaceAll(r.Held, "|", "/")
	if held == "" {
		held = "-"
	}
	if r.Unlisted {
		held = "NOT LISTED"
	}
	if r.Overwritten {
		held += " ANOTHER CLIENT'S FILE WAS OVERWRITTEN"
	}
	if r.FalseConflict {
		held += " FALSE CONFLICT COPY"
	}
	if r.StatusErr != "" {
		held += " (status error: " + r.StatusErr + ")"
	}
	return fmt.Sprintf("| %s | %s | %s | %s | %s | %s |", r.Step, refused, safe, visible, alone, held)
}

// judge relaunches after a fault and measures the state, twice: a fault may
// show only at the launch after the one that met it.
func (l *lab) judge(s scenario) (r result) {
	r = result{Step: s.name, Planned: s.wholeVolume, NothingToKeep: s.noBytes, NothingToRecover: s.stray, MustRecover: s.mustRecover}
	refused, err := l.launch(appConfig{Seed: []string{bystander}})
	if err != nil {
		r.Setup = err
		return r
	}
	name, body := s.file()
	if refused != "" {
		refused = strings.ReplaceAll(refused, l.dir+"/", "")
		r.Refused, r.Safe = refused, l.copyExists(body) || s.stray
		return r
	}
	accept := func(b []byte) bool {
		return bytes.Equal(b, body) || (s.foreign != nil && bytes.Equal(b, s.foreign)) || (s.orOld != nil && bytes.Equal(b, s.orOld))
	}
	start, queued := time.Now(), 0
	var idle time.Time // when the queue was first seen empty
	for {
		again := !idle.IsZero() // this look began after the queue was empty
		b, readErr := l.read(name)
		r.Visible = readErr == nil && accept(b)
		nas, nasErr := os.ReadFile(l.path("nas", name))
		if queued = l.queued(); queued != 0 { // before the list: a file must not slip between the two
			idle = time.Time{}
		} else if idle.IsZero() {
			idle = time.Now() // look again: an upload can end during this look
		}
		held, statusErr := l.held()
		r.StatusErr, r.Held = "", ""
		if statusErr != nil {
			r.StatusErr = statusErr.Error()
		}
		reasons := []string{}
		for _, h := range held {
			reasons = append(reasons, h.Reason)
		}
		r.Held = strings.Join(reasons, "; ")
		r.Alone = r.Visible && nasErr == nil && accept(nas) && r.Held == "" && queued == 0
		final := r.Held != "" && queued == 0 // held and listed: nothing more will happen
		if r.Alone || final || time.Since(start) > uploadTime || again && queued == 0 && time.Since(idle) > settleTime {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	r.Safe = l.copyExists(body) || (s.orOld != nil && l.copyExists(s.orOld)) || (s.stray && l.copyExists(strayBody))
	if !r.Visible { // the last change can be newer than the last look
		b, readErr := l.read(name)
		r.Visible = readErr == nil && accept(b)
	}
	r.Conflicts = l.conflictCopies()
	r.FalseConflict = r.Conflicts > 0 && s.foreign == nil
	if s.foreign != nil {
		b, err := os.ReadFile(l.path("nas", name))
		r.Overwritten = err != nil || !bytes.Equal(b, s.foreign)
	}
	r.Unlisted = r.Held == "" && !r.Alone && !s.stray && queued == 0 || s.mustList && r.Held == ""
	b, readErr := l.read(bystander)
	r.Bystander = readErr == nil && bytes.Equal(b, bystanderBody)
	l.kill()
	again, err := l.launch(appConfig{})
	if err != nil {
		r.Setup = err
	}
	r.RefusedAfterSettle = again != ""
	if again != "" {
		again = strings.ReplaceAll(again, l.dir+"/", "")
		r.Held = strings.TrimPrefix(r.Held+"; "+again, "; ")
	}
	return r
}
