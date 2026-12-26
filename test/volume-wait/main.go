// Command volume-wait serves a folder in memory over NFS with this repository's own server, and
// lets the WRITEs of one file wait. run.py mounts it on a Mac and asks whether the rest
// of the volume, and the rest of the Mac, still answers.
//
// The files whose names begin with "held" are the ones that wait:
//
//	-how wait    a WRITE gets no answer until the program ends
//	-how later   a WRITE is told to come later, each time
//	-how turns   WRITEs take turns, and each one takes -turn
//	-how none    nothing waits
//
// -date says what the Mac hears about the date of a file while a program writes it, which
// decides how long `ls` beside that program takes (beside.py):
//
//	-date moves   each WRITE moves it
//	-date commit  each COMMIT moves it
//	-date before  each WRITE moves it, and its answer names the date before
//	-date second  the same, once in a second and in the answer to the newest request only
//	-date still   it never moves
package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/go-git/go-billy/v5"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	nfs "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/internal/nfs/helpers"
	"github.com/lelanddutcher/juicemount/internal/nfs/helpers/memfs"
	"github.com/lelanddutcher/juicemount/internal/serve"
)

var procs = []string{"NULL", "GETATTR", "SETATTR", "LOOKUP", "ACCESS", "READLINK", "READ", "WRITE", "CREATE", "MKDIR", "SYMLINK",
	"MKNOD", "REMOVE", "RMDIR", "RENAME", "LINK", "READDIR", "READDIRPLUS", "FSSTAT", "FSINFO", "PATHCONF", "COMMIT"}

type volume struct {
	billy.Filesystem
	how  string
	turn time.Duration
	line sync.Mutex
	// memory is held for each change of a file, and of its date.
	memory sync.Mutex
	date   string
	dates  map[string]time.Time
}

// dated is a file whose date the volume decides.
type dated struct {
	os.FileInfo
	at time.Time
}

func (d dated) ModTime() time.Time { return d.at }

func (v *volume) Stat(name string) (os.FileInfo, error)  { return v.withDate(v.Filesystem.Stat, name) }
func (v *volume) Lstat(name string) (os.FileInfo, error) { return v.withDate(v.Filesystem.Lstat, name) }

func (v *volume) withDate(stat func(string) (os.FileInfo, error), name string) (os.FileInfo, error) {
	v.memory.Lock()
	defer v.memory.Unlock()
	fi, err := stat(name)
	if at, ok := v.dates[v.Join(name)]; ok && err == nil {
		return dated{fi, at}, nil
	}
	return fi, err
}

// CommitFile has nothing to do: the memory has all bytes.
func (v *volume) CommitFile(name string) error {
	v.memory.Lock()
	defer v.memory.Unlock()
	if v.date == "commit" {
		v.dates[v.Join(name)] = time.Now()
	}
	return nil
}

// The memory keeps no owner, mode or date, but a Mac sets them on each new file.
func (v *volume) Chmod(string, os.FileMode) error            { return nil }
func (v *volume) Lchown(string, int, int) error              { return nil }
func (v *volume) Chown(string, int, int) error               { return nil }
func (v *volume) Chtimes(string, time.Time, time.Time) error { return nil }

func (v *volume) held(name string) bool { return strings.Contains(name, "held") }

// Create gives the file its date at once: another one at the first WRITE would be a change.
// It never waits, whatever how says: only the WRITEs of a file do. macOS holds the whole
// folder until a CREATE has its answer.
func (v *volume) Create(name string) (billy.File, error) {
	return v.open(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
}

func (v *volume) OpenFile(name string, flag int, perm os.FileMode) (billy.File, error) {
	if v.held(name) && flag&(os.O_RDWR|os.O_WRONLY) != 0 && v.how == "later" {
		return nil, pin.ErrSpoolBusy
	}
	return v.open(name, flag, perm)
}

func (v *volume) open(name string, flag int, perm os.FileMode) (billy.File, error) {
	f, err := v.Filesystem.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	v.memory.Lock()
	defer v.memory.Unlock()
	if name = v.Join(name); v.dates[name].IsZero() {
		v.dates[name] = time.Now()
	}
	return &file{f, v, v.held(name), name}, nil
}

type file struct {
	billy.File
	v    *volume
	held bool
	name string
}

// WriteAtDated implements nfs.DatedWriter.
func (f *file) WriteAtDated(p []byte, off int64, newest func() bool) (int, nfs.Heard, error) {
	switch {
	case !f.held:
	case f.v.how == "wait":
		select {}
	case f.v.how == "turns":
		f.v.line.Lock()
		time.Sleep(f.v.turn)
		f.v.line.Unlock()
	}
	return f.put(p, off, newest)
}

// put is WriteAt for the memory, which has none.
func (f *file) put(p []byte, off int64, newest func() bool) (n int, before nfs.Heard, err error) {
	f.v.memory.Lock()
	defer f.v.memory.Unlock()
	now := time.Now()
	switch f.v.date {
	case "moves":
		f.v.dates[f.name] = now
	case "before", "second":
		fi, err := f.v.Filesystem.Stat(f.name)
		if err != nil {
			return 0, before, err
		}
		before = nfs.Heard{Size: fi.Size(), Date: f.v.dates[f.name]}
		if f.v.date == "before" || now.Sub(before.Date) > time.Second && newest() {
			f.v.dates[f.name] = now
		}
	}
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		return 0, before, err
	}
	n, err = f.File.Write(p)
	return n, before, err
}

func newHandler(how string, turn time.Duration, date string) nfs.Handler {
	disk := memfs.New()
	if err := disk.MkdirAll("/", 0o777); err != nil { // an empty memfs has no root
		log.Fatal(err)
	}
	return helpers.NewCachingHandler(helpers.NewNullAuthHandler(&volume{Filesystem: disk, how: how, turn: turn, date: date, dates: map[string]time.Time{}}), 4096)
}

func main() {
	how := flag.String("how", "wait", "wait, later, turns or none")
	turn := flag.Duration("turn", 15*time.Second, "how long one WRITE takes with -how turns")
	date := flag.String("date", "still", "still, moves, commit, before or second")
	port := flag.Int("port", 12349, "the port on this machine")
	options := flag.Bool("options", false, "print the app's mount options for the port, and end")
	flag.Parse()
	if *options {
		fmt.Println(serve.NFSMountOptsWithReadahead(fmt.Sprint(*port), 2))
		return
	}
	handler := newHandler(*how, *turn, *date)
	nfs.SetObserver(func(program, proc uint32, took time.Duration, err error) {
		if program == 100003 && int(proc) < len(procs) {
			log.Printf("%s %.3f s %v", procs[proc], took.Seconds(), err)
		}
	})
	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *port))
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(nfs.Serve(l, handler))
}
