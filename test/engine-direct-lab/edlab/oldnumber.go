//go:build linux

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// caseOldNumber: a program makes the file a and has it open. The file is uploaded and
// renamed to b, and another file is made at a. A teammate replaces or deletes b. The open
// file gives its own bytes, the file that took its name b, or an error, and never the
// other file at a.
func caseOldNumber(l *lab, r *result) {
	const size = 1 << 20
	l.start(serverOpts{})
	wrong, rounds := 0, 0
	for _, change := range []string{"replace", "delete"} {
		for _, opened := range []string{"new", "later"} {
			rounds++
			dir := fmt.Sprintf("%s/%s-%s", l.dir, change, opened)
			must(os.MkdirAll(filepath.Join(vol, dir), 0o755), "folder")
			body1, body2, theirs := content(uint64(10+rounds), size), content(uint64(20+rounds), size), content(uint64(30+rounds), size)
			a, b := filepath.Join(vol, dir, "a"), filepath.Join(vol, dir, "b")
			readBy := func(f *os.File) string {
				buf := make([]byte, 2*size)
				n, err := f.ReadAt(buf, 0)
				switch got := buf[:n]; {
				case bytes.Equal(got, body1):
					return "its own bytes"
				case bytes.Equal(got, body2):
					return "THE BYTES OF THE OTHER FILE AT a"
				case bytes.Equal(got, theirs):
					return "the teammate's file at b"
				case n == 0:
					return "error: " + errText(err)
				default:
					return fmt.Sprintf("%d other bytes (%s)", n, errText(err))
				}
			}
			w, err := os.OpenFile(a, os.O_CREATE|os.O_RDWR, 0o644)
			must(err, "make a")
			_, err = w.Write(body1)
			must(err, "write a")
			must(w.Sync(), "fsync a")
			var open *os.File
			if opened == "new" {
				open, err = os.OpenFile(a, os.O_RDONLY|syscall.O_DIRECT, 0)
				must(err, "open a")
			}
			must(w.Close(), "close a")
			onServer := func(rel string, want []byte) {
				for end := time.Now().Add(90 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
					if got, err := os.ReadFile(filepath.Join(mate, rel)); err == nil && bytes.Equal(got, want) {
						return
					}
				}
				must(fmt.Errorf("not there after 90 s"), "the server has "+rel)
			}
			onServer(dir+"/a", body1)
			time.Sleep(3 * time.Second) // the list of this Mac gets the server's number
			must(os.Rename(a, b), "rename a to b")
			if opened == "later" {
				open, err = os.OpenFile(b, os.O_RDONLY|syscall.O_DIRECT, 0)
				must(err, "open b")
			}
			must(os.WriteFile(a, body2, 0o644), "make a again")
			onServer(dir+"/a", body2)
			onServer(dir+"/b", body1)
			time.Sleep(3 * time.Second)
			before := readBy(open)
			// The teammate.
			if change == "replace" {
				must(os.WriteFile(filepath.Join(mate, dir, ".b.tmp"), theirs, 0o644), "the teammate's file")
				must(os.Rename(filepath.Join(mate, dir, ".b.tmp"), filepath.Join(mate, dir, "b")), "the teammate's save")
			} else {
				must(os.Remove(filepath.Join(mate, dir, "b")), "the teammate's delete")
			}
			var after []string
			for i := 0; i < 12; i++ { // for a minute: this Mac hears of it at some moment
				time.Sleep(5 * time.Second)
				got := readBy(open)
				if len(after) == 0 || after[len(after)-1] != got {
					after = append(after, fmt.Sprintf("%d s: %s", (i+1)*5, got))
				}
			}
			logf("RESULT teammate %-7s | opened %-5s | before: %s | after: %v", change, opened, before, after)
			for _, line := range after {
				if bytes.Contains([]byte(line), []byte("OTHER FILE")) {
					wrong++
					break
				}
			}
			_ = open.Close()
		}
	}
	r.set("rounds", rounds)
	r.set("rounds_with_the_bytes_of_another_file", wrong)
	r.check("an open file never reads another file", wrong == 0, "%d of %d", wrong, rounds)
}
