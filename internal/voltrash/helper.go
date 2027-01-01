package voltrash

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// HelperArg is the first argument that turns the Manager's binary into the
// helper: `juicemount-manager trash-helper`.
const HelperArg = "trash-helper"

// Operations of a Request.
const (
	OpRestore     = "restore"      // Items
	OpRestoreFrom = "restore_from" // Folder
	OpRemove      = "remove"       // Marks
	OpBranch      = "branch"       // From, To
)

// Item is one entry to restore. Stamp is Entry.Stamp of what the user saw; 0
// takes the entry as it is.
type Item struct {
	ID    string `json:"id"`
	Stamp int64  `json:"stamp,omitempty"`
}

// Request is the one line the helper reads. The password is never in it: it
// comes in META_PASSWORD.
type Request struct {
	MetaURL string `json:"meta_url"`
	Op      string `json:"op"`
	Items   []Item `json:"items,omitempty"`
	Folder  uint64 `json:"folder,omitempty"`
	Marks   []byte `json:"marks,omitempty"` // Selection.Marks, eight bytes each
	// ProjectDepth and Projects are the projects the caller checked out
	// ("/data/film"): a path at that depth or below must be in one of them.
	// Depth 0 checks nothing.
	ProjectDepth int      `json:"project_depth,omitempty"`
	Projects     []string `json:"projects,omitempty"`
	// History is for OpHistory. OpHistoryRestore takes the version from Items, and the rules;
	// OpHistoryRemove takes Folder, File, Count, the rules and Root; OpHistoryBack takes Folder.
	History *HistoryRequest `json:"history,omitempty"`
	File    []byte          `json:"file,omitempty"`
	Count   int             `json:"count,omitempty"` // the versions that the user saw
	// Zone is the time zone of the person, in minutes east of UTC, for the time
	// in a copy's name. Without it the server's zone counts.
	Zone *int `json:"zone,omitempty"`
	// From and To are the folder of a branch and its new path.
	From string `json:"from,omitempty"`
	To   string `json:"to,omitempty"`
}

// Reply is what an operation did. Err is set when it stopped before the end;
// the other fields then say how far it came.
type Reply struct {
	Restored []Restored     `json:"restored,omitempty"`
	Removed  *Removed       `json:"removed,omitempty"`
	History  *HistoryReport `json:"history,omitempty"`
	Branch   *Branched      `json:"branch,omitempty"`
	Err      *Error         `json:"error,omitempty"`
}

type event struct {
	Done  int    `json:"done,omitempty"`
	Reply *Reply `json:"reply,omitempty"`
}

// PackMarks encodes Selection.Marks for a Request.
func PackMarks(marks []uint64) []byte {
	b := make([]byte, 0, 8*len(marks))
	for _, m := range marks {
		b = binary.BigEndian.AppendUint64(b, m)
	}
	return b
}

func unpackMarks(b []byte) []uint64 {
	out := make([]uint64, len(b)/8)
	for i := range out {
		out[i] = binary.BigEndian.Uint64(b[8*i:])
	}
	return out
}

func (r *Request) allowed(p string) bool {
	parts := strings.FieldsFunc(p, func(c rune) bool { return c == '/' })
	if r.ProjectDepth == 0 || len(parts) < r.ProjectDepth {
		return true
	}
	proj := "/" + strings.Join(parts[:r.ProjectDepth], "/")
	for _, held := range r.Projects {
		if held == proj {
			return true
		}
	}
	return false
}

// Serve is the helper: one request on in, progress and one reply on out. When
// in closes (the Manager stopped) it finishes the change in hand and ends.
func Serve(in io.Reader, out io.Writer) error {
	dec := json.NewDecoder(in)
	var req Request
	if err := dec.Decode(&req); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_, _ = io.Copy(io.Discard, in)
		cancel()
	}()
	var mu sync.Mutex
	enc := json.NewEncoder(out)
	done, sent := 0, 0
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				mu.Lock()
				if done != sent {
					sent = done
					_ = enc.Encode(event{Done: done})
				}
				mu.Unlock()
			}
		}
	}()
	reply := perform(ctx, &req, func(n int) {
		mu.Lock()
		done = n
		mu.Unlock()
	})
	close(stop)
	mu.Lock()
	defer mu.Unlock()
	return enc.Encode(event{Reply: reply})
}

func asError(err error) *Error {
	var e *Error
	switch {
	case err == nil:
		return nil
	case errors.As(err, &e):
		return e
	case errors.Is(err, context.Canceled):
		return &Error{Code: CodeInterrupt, Msg: "The work was stopped before the end."}
	}
	return &Error{Code: CodeIO, Msg: err.Error()}
}

// helperGrace is how long a helper that was asked to stop may take.
const helperGrace = 3 * time.Second

// Runner starts helpers.
type Runner struct {
	// Command returns the helper's program and arguments. Nil runs this
	// program again with HelperArg.
	Command func() (string, []string, error)
	// Stall ends a helper that made no progress for this long (default two
	// minutes): a JuiceFS call has no time limit of its own.
	Stall time.Duration
}

// Run performs one request in a helper process. ctx ends it.
func (r Runner) Run(ctx context.Context, req Request, password string, progress func(done int)) *Reply {
	fail := func(msg string) *Reply { return &Reply{Err: &Error{Code: CodeIO, Msg: msg}} }
	bin, args := "", []string{HelperArg}
	var err error
	if r.Command != nil {
		bin, args, err = r.Command()
	} else {
		bin, err = os.Executable()
	}
	if err != nil {
		return fail("The trash helper could not be found: " + err.Error())
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	cmd := exec.CommandContext(ctx, bin, args...)
	// Only what a metadata client needs: the Manager's environment holds
	// every other secret of the server.
	for _, k := range []string{"PATH", "HOME", "TZ", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if val, ok := os.LookupEnv(k); ok {
			cmd.Env = append(cmd.Env, k+"="+val)
		}
	}
	cmd.Env = append(cmd.Env, "META_PASSWORD="+password, "GOMEMLIMIT=200MiB")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fail(err.Error())
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fail(err.Error())
	}
	// The end of stdin asks the helper to stop: it finishes the change in hand
	// and writes the folder sizes and quota use that it still holds in memory.
	// Only one that hangs is killed, and then those of its last three seconds
	// are missing until `juicefs quota check --repair` counts again.
	cmd.Cancel = stdin.Close
	cmd.WaitDelay = helperGrace
	log := &tail{}
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		return fail("The trash helper did not start: " + err.Error())
	}
	stall := r.Stall
	if stall == 0 {
		stall = 2 * time.Minute
	}
	watch := time.AfterFunc(stall, func() { cancel(errors.New("stall")) })
	defer watch.Stop()
	go func() { _ = json.NewEncoder(stdin).Encode(req) }() // stdin stays open: its end means "stop"
	var reply *Reply
	dec := json.NewDecoder(stdout)
	for {
		var ev event
		if err := dec.Decode(&ev); err != nil {
			break
		}
		watch.Reset(stall)
		if ev.Reply != nil {
			reply = ev.Reply
			break
		}
		if progress != nil {
			progress(ev.Done)
		}
	}
	_ = stdin.Close()
	_ = cmd.Wait()
	if reply != nil {
		return reply
	}
	msg := "The work was stopped before the end. What is not back in the volume is still in the trash."
	if cause := context.Cause(ctx); cause != nil && cause.Error() == "stall" {
		msg = "The metadata server did not answer in time, so the work was stopped. What is not back in the volume is still in the trash."
	}
	return &Reply{Err: &Error{Code: CodeInterrupt, Msg: msg + log.last(password)}}
}

// tail keeps the end of the helper's log for an error message.
type tail struct {
	mu  sync.Mutex
	buf []byte
}

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > 4096 {
		t.buf = append(t.buf[:0], t.buf[len(t.buf)-2048:]...)
	}
	return len(p), nil
}

func (t *tail) last(secret string) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	line := t.buf
	line = bytes.TrimSpace(line)
	if i := bytes.LastIndexByte(line, '\n'); i >= 0 {
		line = line[i+1:]
	}
	if len(line) == 0 {
		return ""
	}
	s := string(line)
	if secret != "" {
		s = strings.ReplaceAll(s, secret, "***")
	}
	return " (" + s + ")"
}
