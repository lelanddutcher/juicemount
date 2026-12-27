//go:build linux

package openfiles

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// The questions to libproc (look_darwin.h), run with a libproc of our own. A program has the
// file open for writing all the time. Whatever goes wrong, nobody may hear that it is
// closed: that is JM_GONE or a walk that missed nothing, and 0 for the short question. Only
// "no such program" and "no such descriptor" say that.
func TestLibprocErrorIsNotAClose(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		if os.Getenv("CI") != "" {
			t.Fatal("no C compiler")
		}
		t.Skip("no C compiler")
	}
	run := filepath.Join(t.TempDir(), "run")
	if out, err := exec.Command(cc, "-Wall", "-Wno-unused-function", "-Werror", "-Itestdata/libproc", "-I.", "-o", run, "testdata/libproc/run.c").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	out, err := exec.Command(run).Output()
	if err != nil {
		t.Fatal(err)
	}
	const gone, refused = -1, -2
	errs := map[string]syscall.Errno{"EIO": syscall.EIO, "ESTALE": syscall.ESTALE, "ENOSPC": syscall.ENOSPC, "EACCES": syscall.EACCES,
		"EINTR": syscall.EINTR, "EPERM": syscall.EPERM, "ENOENT": syscall.ENOENT, "EBADF": syscall.EBADF, "ESRCH": syscall.ESRCH}
	cases := 0
	for sc := bufio.NewScanner(strings.NewReader(string(out))); sc.Scan(); cases++ {
		what, rest, _ := strings.Cut(sc.Text(), ": ")
		var writers, missed, code, holds int
		if _, err := fmt.Sscanf(rest, "writers %d missed %d err %d holds %d", &writers, &missed, &code, &holds); err != nil {
			t.Fatalf("%q: %v", sc.Text(), err)
		}
		kind, name, _ := strings.Cut(what, " ")
		no := errs[name]
		isGone := no == syscall.EBADF || no == syscall.ESRCH
		want := [4]int{1, 0, 0, 1}
		switch {
		case what == "a list that always fills its room":
			want = [4]int{0, 1, 0, 1}
		case no == 0:
		case kind == "attributes" && isGone:
			want = [4]int{0, 0, 0, 0}
		case kind == "attributes":
			want = [4]int{0, 1, int(no), -int(no)}
		case isGone:
			want = [4]int{gone, 0, 0, 1}
		default:
			want = [4]int{refused, 0, 0, 1}
		}
		if got := [4]int{writers, missed, code, holds}; got != want {
			t.Errorf("%s: writers, missed, error, short question are %v, want %v", what, got, want)
		}
	}
	if cases != 1+3*len(errs)+2 {
		t.Errorf("%d cases ran", cases)
	}
}
