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
	// memory is held for each change of a file.
	memory sync.Mutex
}

// The memory keeps no owner, mode or date, but a Mac sets them on each new file.
func (v *volume) Chmod(string, os.FileMode) error            { return nil }
func (v *volume) Lchown(string, int, int) error              { return nil }
func (v *volume) Chown(string, int, int) error               { return nil }
func (v *volume) Chtimes(string, time.Time, time.Time) error { return nil }

func (v *volume) held(name string) bool { return strings.Contains(name, "held") }

func (v *volume) OpenFile(name string, flag int, perm os.FileMode) (billy.File, error) {
	if v.held(name) && flag&(os.O_RDWR|os.O_WRONLY) != 0 && v.how == "later" {
		return nil, pin.ErrSpoolBusy
	}
	f, err := v.Filesystem.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &file{f, v, v.held(name)}, nil
}

type file struct {
	billy.File
	v    *volume
	held bool
}

func (f *file) WriteAt(p []byte, off int64) (int, error) {
	switch {
	case !f.held:
	case f.v.how == "wait":
		select {}
	case f.v.how == "turns":
		f.v.line.Lock()
		time.Sleep(f.v.turn)
		f.v.line.Unlock()
	}
	return f.put(p, off)
}

// put is WriteAt for the memory, which has none.
func (f *file) put(p []byte, off int64) (int, error) {
	f.v.memory.Lock()
	defer f.v.memory.Unlock()
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		return 0, err
	}
	return f.File.Write(p)
}

func newHandler(how string, turn time.Duration) nfs.Handler {
	disk := memfs.New()
	if err := disk.MkdirAll("/", 0o777); err != nil { // an empty memfs has no root
		log.Fatal(err)
	}
	return helpers.NewCachingHandler(helpers.NewNullAuthHandler(&volume{Filesystem: disk, how: how, turn: turn}), 4096)
}

func main() {
	how := flag.String("how", "wait", "wait, later, turns or none")
	turn := flag.Duration("turn", 15*time.Second, "how long one WRITE takes with -how turns")
	port := flag.Int("port", 12349, "the port on this machine")
	options := flag.Bool("options", false, "print the app's mount options for the port, and end")
	flag.Parse()
	if *options {
		fmt.Println(serve.NFSMountOptsWithReadahead(fmt.Sprint(*port), 2))
		return
	}
	handler := newHandler(*how, *turn)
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
