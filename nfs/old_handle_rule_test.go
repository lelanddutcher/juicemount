package nfs

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	billy "github.com/go-git/go-billy/v5"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// writeThrough sends body through handle, as internal/nfs followRename does.
func (v *peerVolume) writeThrough(handle []byte, body string) (at string, err error) {
	for range 4 {
		fs, parts, ferr := v.h.fromHandle(handle, metadata.WaitWrite)
		if ferr != nil {
			return at, ferr
		}
		at = fs.Join(parts...)
		var f billy.File
		if f, err = fs.OpenFile(at, os.O_RDWR, 0o644); err == nil {
			_, err = f.(io.WriterAt).WriteAt([]byte(body), 0)
			err = errors.Join(err, f.Close())
		}
		if err == nil {
			return at, nil
		}
		if err = v.h.SettleHandle(handle, at, err); err != nil {
			return at, err
		}
	}
	return at, errors.New("no try left")
}

// ONE RULE FOR A WRITE THROUGH AN OLD HANDLE. An application holds a.mov open
// and writes on, after a teammate changed it:
//
//  1. The name holds this Mac's own file, maybe under another number: go on.
//  2. The handle's file still exists: follow it, or "try later" until this Mac
//     knows where it is.
//  3. It is gone: STALE.
//
// No WRITE reaches the teammate's new file. The handle can carry the file's
// inode, or the local number that a file of this Mac had before its upload.
func TestWriteThroughAnOldHandle(t *testing.T) {
	const theirs = "TEAMMATE DATA"
	mv := func(v *peerVolume, from, to string) {
		if err := os.Rename(filepath.Join(v.root, from), filepath.Join(v.root, to)); err != nil {
			v.t.Fatal(err)
		}
	}
	drop := func(v *peerVolume, name string) {
		v.h.store.DeleteFromCache(name)
		if err := v.h.store.Delete(name); err != nil {
			v.t.Fatal(err)
		}
	}
	const follows, later, stale, fails = "follows", "try later", "stale", "an error"
	type oldHandleCase struct {
		name   string
		told   string // what the list has heard: nothing, the new file, all
		change func(v *peerVolume, r *dirRedis, ino uint64, told string)
		want   string
		then   string // the answer once the list has heard of everything
	}
	var cases []oldHandleCase
	add := func(name string, change func(v *peerVolume, r *dirRedis, ino uint64, told string), answers ...string) {
		for i := 0; i < len(answers); i += 3 {
			cases = append(cases, oldHandleCase{name, answers[i], change, answers[i+1], answers[i+2]})
		}
	}
	add("replaced", func(v *peerVolume, r *dirRedis, _ uint64, told string) {
		r.file(v.replace("a.mov", []byte(theirs)), 1)
		if told != "nothing" {
			v.mirror("a.mov")
		}
	}, "nothing", stale, stale, "all", stale, stale)
	add("renamed", func(v *peerVolume, r *dirRedis, ino uint64, told string) {
		mv(v, "a.mov", "b.mov")
		r.file(ino, 1)
		if told == "all" {
			drop(v, "a.mov")
			v.mirror("b.mov")
		}
	}, "nothing", later, follows, "all", follows, follows)
	add("renamed, and a new file has the name", func(v *peerVolume, r *dirRedis, ino uint64, told string) {
		mv(v, "a.mov", "b.mov")
		r.file(ino, 1)
		r.file(v.write("a.mov", []byte(theirs)), 1)
		if told == "all" {
			v.mirror("b.mov")
		}
		if told != "nothing" {
			v.mirror("a.mov")
		}
	}, "nothing", later, follows, "the new file", later, follows, "all", follows, follows)
	add("deleted", func(v *peerVolume, _ *dirRedis, _ uint64, told string) {
		if err := os.Remove(filepath.Join(v.root, "a.mov")); err != nil {
			v.t.Fatal(err)
		}
		if told == "all" {
			drop(v, "a.mov")
		}
	}, "nothing", fails, fails, "all", fails, fails)

	// answerOf names what a write got; at is the name it reached.
	answerOf := func(at string, err error) string {
		var status *nfslib.NFSStatusError
		switch {
		case err == nil && at == "b.mov":
			return follows
		case err == nil:
			return "written to " + at
		case errors.Is(err, errBackendBlip) || errors.Is(err, errFUSETimeout):
			return later
		case errors.As(err, &status) && status.NFSStatus == nfslib.NFSStatusStale:
			return stale
		}
		return fails
	}
	for _, number := range []string{"the file's inode", "a local number", "a local number that the list has too"} {
		for _, c := range cases {
			t.Run(fmt.Sprintf("%s, told of %s, %s", c.name, c.told, number), func(t *testing.T) {
				v := newPeerVolume(t)
				shortWait(t, 300*time.Millisecond)
				ino := v.write("a.mov", []byte("first version"))
				r := v.redis()
				if number == "the file's inode" {
					v.mirror("a.mov")
				} else { // our own new file, uploaded since
					made := metadata.MakeEntry("a.mov", false, 13, time.Now(), metadata.NewSyntheticInode())
					if err := v.h.store.Insert(made); err != nil {
						t.Fatal(err)
					}
				}
				handle := v.h.ToHandle(v.fs, []string{"a.mov"})
				if number != "the file's inode" {
					v.h.store.NoteFileInode("a.mov", v.h.store.LookupByPath("a.mov").Inode, ino)
					if number == "a local number" {
						v.mirror("a.mov") // the feed has brought the file's inode
					}
				}
				c.change(v, r, ino, c.told)
				check := func(when, want string) {
					t.Helper()
					var at, got string
					var err error
					// A busy machine can answer "try later" once more. The Mac then
					// asks again; it must not have to do that without end.
					for end := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
						at, err = v.writeThrough(handle, "MINE")
						if got = answerOf(at, err); got != later || want == later || time.Now().After(end) {
							break
						}
					}
					if got != want && !(want == fails && got == stale) {
						t.Errorf("%s: %s (at %q, %v), want %s", when, got, at, err, want)
					}
					if body, err := os.ReadFile(filepath.Join(v.root, "a.mov")); err == nil && string(body) != theirs {
						t.Errorf("%s: the teammate's file holds %q", when, body)
					}
				}
				check("first", c.want)
				// The rest of the news arrives.
				if _, err := os.Lstat(filepath.Join(v.root, "b.mov")); err == nil {
					if row := v.h.store.LookupByPath("a.mov"); row != nil && v.h.store.SameFile(row.Inode, ino) {
						drop(v, "a.mov")
					}
					v.mirror("b.mov")
				}
				if _, err := os.Lstat(filepath.Join(v.root, "a.mov")); err == nil {
					v.mirror("a.mov")
				}
				check("then", c.then)
				if body, err := os.ReadFile(filepath.Join(v.root, "b.mov")); err == nil && string(body) != "MINEt version" {
					t.Errorf("the renamed file holds %q, want the WRITE in it", body)
				}
			})
		}
	}
}
