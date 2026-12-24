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
	billy.Change
	how  string
	turn time.Duration
	line sync.Mutex
}

func (v *volume) held(name string) bool { return strings.Contains(name, "held") }

func (v *volume) OpenFile(name string, flag int, perm os.FileMode) (billy.File, error) {
	if v.held(name) && flag&(os.O_RDWR|os.O_WRONLY) != 0 && v.how == "later" {
		return nil, pin.ErrSpoolBusy
	}
	f, err := v.Filesystem.OpenFile(name, flag, perm)
	if err != nil || !v.held(name) {
		return f, err
	}
	return &file{f, v}, nil
}

type file struct {
	billy.File
	v *volume
}

func (f *file) WriteAt(p []byte, off int64) (int, error) {
	switch f.v.how {
	case "wait":
		select {}
	case "turns":
		f.v.line.Lock()
		time.Sleep(f.v.turn)
		f.v.line.Unlock()
	}
	return f.File.(interface {
		WriteAt([]byte, int64) (int, error)
	}).WriteAt(p, off)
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
	disk := memfs.New()
	change, _ := disk.(billy.Change)
	v := &volume{Filesystem: disk, Change: change, how: *how, turn: *turn}
	nfs.SetObserver(func(program, proc uint32, took time.Duration, err error) {
		if program == 100003 && int(proc) < len(procs) {
			log.Printf("%s %.3f s %v", procs[proc], took.Seconds(), err)
		}
	})
	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *port))
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(nfs.Serve(l, helpers.NewCachingHandler(helpers.NewNullAuthHandler(v), 4096)))
}
