//go:build linux || (darwin && cgo)

package openfiles

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"
)

// TestMain: the test program is also the other program, which opens one file and waits.
//
//	OPENFILES_CHILD=w|r FILE   open FILE for writing or for reading, say "open", wait for a
//	                           line, close it, say "closed", wait for the end of the input
func TestMain(m *testing.M) {
	if mode := os.Getenv("OPENFILES_CHILD"); mode != "" {
		child(mode, os.Getenv("OPENFILES_FILE"))
		return
	}
	os.Exit(m.Run())
}

func child(mode, name string) {
	flag := os.O_RDONLY
	if mode == "w" {
		flag = os.O_WRONLY
	}
	f, err := os.OpenFile(name, flag, 0)
	if err != nil {
		fmt.Println("error", err)
		os.Exit(2)
	}
	in := bufio.NewReader(os.Stdin)
	fmt.Println("open", f.Fd())
	_, _ = in.ReadString('\n')
	_ = f.Close()
	fmt.Println("closed")
	_, _ = in.ReadString('\n')
}

// other is a program that has name open.
type other struct {
	t   *testing.T
	cmd *exec.Cmd
	in  interface{ Write([]byte) (int, error) }
	out *bufio.Reader
	fd  int32
}

func startOther(t *testing.T, mode, name string) *other {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "OPENFILES_CHILD="+mode, "OPENFILES_FILE="+name)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	o := &other{t: t, cmd: cmd, in: in, out: bufio.NewReader(out)}
	t.Cleanup(func() {
		_ = in.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	var word string
	if _, err := fmt.Fscan(o.out, &word, &o.fd); err != nil || word != "open" {
		t.Fatalf("the other program did not open the file: %q %v", word, err)
	}
	return o
}

func (o *other) close() {
	o.t.Helper()
	if _, err := o.in.Write([]byte("\n")); err != nil {
		o.t.Fatal(err)
	}
	var word string
	if _, err := fmt.Fscan(o.out, &word); err != nil || word != "closed" {
		o.t.Fatalf("the other program did not close the file: %q %v", word, err)
	}
}

func fileNumber(t *testing.T, name string) uint64 {
	t.Helper()
	info, err := os.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	return uint64(info.Sys().(*syscall.Stat_t).Ino) //nolint:unconvert // the type differs between systems
}

// mustBeWhole: a walk that could not read a program of this user cannot say "nobody". On
// macOS every program of the user answers, and the file service depends on it. On Linux a
// program that changed its user (ssh-agent, a sandbox) hides its descriptors from all but
// root, so a developer's machine has some, and a lab, which runs as root, has none.
func mustBeWhole(t *testing.T, l Look) {
	t.Helper()
	if l.Whole == (l.Refused == 0 && l.Missed == 0) && (l.Whole || runtime.GOOS == "linux" && os.Geteuid() != 0) {
		return
	}
	t.Fatalf("the walk did not read every program of this user: whole %v, %d read, %d refused, %d open files missed (%s: %s)",
		l.Whole, l.Programs, l.Refused, l.Missed, l.MissedBy, l.MissedErr)
}

func holdersOf(l Look, file uint64) (found []Holder) {
	for _, h := range l.Writers {
		if h.File == file {
			found = append(found, h)
		}
	}
	return found
}

// A program that has a file open for writing is seen with it, from the open to the close.
// One that reads it is not.
func TestAProgramThatWritesIsSeenUntilItCloses(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "film.mov")
	if err := os.WriteFile(name, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	vol, err := VolumeAt(dir)
	if err != nil {
		t.Fatal(err)
	}
	file := fileNumber(t, name)

	before, err := Writers(vol)
	if err != nil {
		t.Fatal(err)
	}
	mustBeWhole(t, before)
	if before.Has(file) {
		t.Fatalf("somebody has the file open for writing before any program opened it: %+v", holdersOf(before, file))
	}

	reader := startOther(t, "r", name)
	withReader, err := Writers(vol)
	if err != nil {
		t.Fatal(err)
	}
	if withReader.Has(file) {
		t.Fatalf("a program that only reads counts as a writer: %+v", holdersOf(withReader, file))
	}

	writer := startOther(t, "w", name)
	open, err := Writers(vol)
	if err != nil {
		t.Fatal(err)
	}
	found := holdersOf(open, file)
	if len(found) != 1 || int(found[0].PID) != writer.cmd.Process.Pid || found[0].FD != writer.fd {
		t.Fatalf("the writer is program %d with descriptor %d, and the walk says %+v", writer.cmd.Process.Pid, writer.fd, found)
	}
	if found[0].Program == "" {
		t.Error("the writer has no name")
	}
	mustBeWhole(t, open)
	if holds, err := Holds(vol, found[0]); err != nil || !holds {
		t.Fatalf("the writer has the file open, and the short question says %v, %v", holds, err)
	}
	// The same descriptor number of the program that reads is not the writer's.
	if holds, err := Holds(vol, Holder{PID: int32(reader.cmd.Process.Pid), FD: reader.fd, File: file}); err != nil || holds {
		t.Fatalf("the short question takes a descriptor for reading as one for writing: %v, %v", holds, err)
	}
	// Nor is the right descriptor with another file.
	if holds, err := Holds(vol, Holder{PID: found[0].PID, FD: found[0].FD, File: file + 1}); err != nil || holds {
		t.Fatalf("the short question does not compare the file: %v, %v", holds, err)
	}

	writer.close()
	closed, err := Writers(vol)
	if err != nil {
		t.Fatal(err)
	}
	if closed.Has(file) {
		t.Fatalf("the writer closed the file, and the walk still says %+v", holdersOf(closed, file))
	}
	mustBeWhole(t, closed)
	if holds, err := Holds(vol, found[0]); err != nil || holds {
		t.Fatalf("the writer closed the file, and the short question says %v, %v", holds, err)
	}
	reader.close()
}

// A program that ended is not a writer, and the short question says so without an error.
func TestAProgramThatEndedHoldsNothing(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "film.mov")
	if err := os.WriteFile(name, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	vol, err := VolumeAt(dir)
	if err != nil {
		t.Fatal(err)
	}
	writer := startOther(t, "w", name)
	h := Holder{PID: int32(writer.cmd.Process.Pid), FD: writer.fd, File: fileNumber(t, name)}
	if holds, err := Holds(vol, h); err != nil || !holds {
		t.Fatalf("before the end: %v, %v", holds, err)
	}
	mustHaveEnded := func(want bool, what string, pids ...int32) {
		t.Helper()
		if ended, err := Ended(pids); err != nil || ended != want {
			t.Errorf("%s: ended is %v, %v", what, ended, err)
		}
	}
	mustHaveEnded(false, "a program that runs", h.PID)
	if err := writer.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	mustHaveEnded(false, "a program whose parent has not taken note of its end", h.PID)
	_ = writer.cmd.Wait()
	mustHaveEnded(true, "a program that ended", h.PID)
	mustHaveEnded(false, "two programs, and one runs", h.PID, int32(os.Getpid()))
	if holds, err := Holds(vol, h); err != nil || holds {
		t.Fatalf("after the end of the program: %v, %v", holds, err)
	}
	look, err := Writers(vol)
	if err != nil || look.Has(h.File) {
		t.Fatalf("after the end of the program the walk says %+v, %v", holdersOf(look, h.File), err)
	}
}

// A volume that is not there has no answer, and never "nobody": a volume that went away
// took the open files of its programs along.
func TestNoVolumeIsNoAnswer(t *testing.T) {
	for what, vol := range map[string]Volume{
		"no volume at all":          {},
		"a place that has no mount": {Path: "/no/such/place/for/a/volume", FSID: [2]int32{0x7fffffff, 0x7ffffffe}},
	} {
		if look, err := Writers(vol); err == nil || look.Whole {
			t.Errorf("%s gave an answer: %+v, %v", what, look, err)
		}
	}
	if _, err := MountedAt(filepath.Join(t.TempDir(), "sub")); err == nil {
		t.Error("a folder inside a volume counts as the place of a mount")
	}
}

// How long a walk takes, with the programs and files of this machine. The file service
// may spend 1 % of one processor on walks, so this number says how often it can look.
func TestHowLongAWalkTakes(t *testing.T) {
	vol, err := VolumeAt(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var longest, sum time.Duration
	var last Look
	const walks = 20
	for range walks {
		look, err := Writers(vol)
		if err != nil {
			t.Fatal(err)
		}
		longest, sum, last = max(longest, look.Took), sum+look.Took, look
	}
	t.Logf("a walk: mean %.1f ms, longest %.1f ms; %d programs read, %d of other users, %d refused, %d open files, %d of them secret",
		float64(sum.Microseconds())/walks/1000, float64(longest.Microseconds())/1000, last.Programs, last.Others, last.Refused, last.Files+len(last.Skipped), len(last.Skipped))
	if longest > 2*time.Second {
		t.Errorf("a walk took %v", longest)
	}
}

// A walk puts each descriptor where it belongs: a secret one into Skipped, without a file,
// and the writers into Writers. Skips finds a secret one by program and descriptor.
func TestLookPutsSecretFilesApart(t *testing.T) {
	var l Look
	writer := Holder{PID: 9, FD: 4, File: 77, Program: "TextEdit"}
	secret := Holder{PID: 9, FD: 5, File: 1, Program: "TextEdit"}
	l.add(writer, false)
	l.add(secret, true)
	if len(l.Writers) != 1 || l.Writers[0] != writer || !l.Has(77) {
		t.Errorf("the writers are %+v", l.Writers)
	}
	if len(l.Skipped) != 1 || l.Skipped[0].FD != 5 || l.Skipped[0].File != 0 || !l.Skips(Holder{PID: 9, FD: 5}) {
		t.Errorf("the secret ones are %+v", l.Skipped)
	}
	if l.Skips(writer) || l.Has(1) {
		t.Errorf("the writer counts as secret, or the secret one as a writer: %+v", l)
	}
}
