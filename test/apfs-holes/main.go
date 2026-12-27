// apfs-holes asks the file system of this Mac: does SEEK_HOLE name exactly the blocks that
// F_PUNCHHOLE freed, right after it and while other files are written? JuiceMount takes only
// holes back from the server ("Save to this Mac"), so a freed block that is not named stays
// zeros in the file of a person.
//
//	go run ./test/apfs-holes [-for 50s] [-at once 8] FOLDER
package main

import (
	"bytes"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

const (
	size  = 20 << 20
	block = 4096
)

func punch(f *os.File, off, n int64) error {
	arg := struct {
		flags, reserved uint32
		off, n          int64
	}{off: off, n: n}
	if _, _, e := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), 99, uintptr(unsafe.Pointer(&arg))); e != 0 {
		return e
	}
	return nil
}

// holes returns for each block if the file system calls it a hole.
func holes(f *os.File) []bool {
	out := make([]bool, size/block)
	for off := int64(0); off < size; {
		hole, err := f.Seek(off, 3)
		if err != nil || hole >= size {
			break
		}
		data, err := f.Seek(hole, 4)
		if err != nil || data > size {
			data = size
		}
		for b := hole / block; b < data/block; b++ {
			out[b] = true
		}
		off = data
	}
	return out
}

var rounds, unsafeHoles, safeSide, badBytes atomic.Int64

func round(dir string, r *rand.Rand, body []byte) error {
	name := filepath.Join(dir, fmt.Sprintf("f%d", r.Int63()))
	w, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer os.Remove(name)
	defer w.Close()
	freed := make([]bool, size/block)
	check := func(when string) error {
		f, err := os.Open(name) // as JuiceMount: another descriptor
		if err != nil {
			return err
		}
		defer f.Close()
		is := holes(f)
		got, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		for b := range freed {
			at := b * block
			zero := len(bytes.Trim(got[at:at+block], "\x00")) == 0
			switch {
			case freed[b] && !is[b]:
				if unsafeHoles.Add(1) < 20 {
					fmt.Printf("UNSAFE %s: block %d is freed (zeros %v), and the file system calls it data\n", when, b, zero)
				}
			case !freed[b] && is[b]:
				if safeSide.Add(1) < 5 {
					fmt.Printf("safe side %s: block %d has data, and the file system calls it a hole\n", when, b)
				}
			}
			if !freed[b] && !bytes.Equal(got[at:at+block], body[at:at+block]) {
				if badBytes.Add(1) < 20 {
					fmt.Printf("WRONG BYTES %s: block %d (zeros %v)\n", when, b, zero)
				}
			}
		}
		return nil
	}
	for off := 0; off < size; off += 256 << 10 {
		if _, err := w.WriteAt(body[off:off+256<<10], int64(off)); err != nil {
			return err
		}
		if off%(3<<20) == 0 {
			_ = w.Sync()
		}
		if off >= 12<<20 && off%(4<<20) == 0 { // freed while the file is still written
			from := int64(off - 12<<20)
			_ = w.Sync()
			rw, err := os.OpenFile(name, os.O_RDWR, 0)
			if err != nil {
				return err
			}
			if err := punch(rw, from, 4<<20); err != nil {
				return err
			}
			rw.Close()
			for b := from / block; b < (from+4<<20)/block; b++ {
				freed[b] = true
			}
		}
	}
	if err := check("while written"); err != nil {
		return err
	}
	_ = w.Sync()
	if err := check("after the flush"); err != nil {
		return err
	}
	// The part comes back, is freed again, and comes back again.
	for k := range 2 {
		for off := int64(0); off < size; off += 1 << 20 {
			if freed[off/block] {
				if _, err := w.WriteAt(body[off:off+1<<20], off); err != nil {
					return err
				}
				for b := off / block; b < (off+1<<20)/block; b++ {
					freed[b] = false
				}
			}
		}
		_ = w.Sync()
		if err := check(fmt.Sprint("back ", k)); err != nil {
			return err
		}
		if k == 0 {
			if err := punch(w, 0, 4<<20); err != nil {
				return err
			}
			for b := range (4 << 20) / block {
				freed[b] = true
			}
			if err := check("freed again"); err != nil {
				return err
			}
		}
	}
	rounds.Add(1)
	return nil
}

func main() {
	long := flag.Duration("for", 50*time.Second, "how long")
	at := flag.Int("n", 8, "files at once")
	flag.Parse()
	dir, err := os.MkdirTemp(flag.Arg(0), "apfs-holes")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	end := time.Now().Add(*long)
	var wg sync.WaitGroup
	for i := range *at {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(i) + time.Now().UnixNano()))
			body := make([]byte, size)
			_, _ = r.Read(body)
			for time.Now().Before(end) {
				if err := round(dir, r, body); err != nil {
					fmt.Println("error:", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	fmt.Printf("%d files; freed blocks that are called data (UNSAFE): %d; data called a hole (safe side): %d; wrong bytes: %d\n",
		rounds.Load(), unsafeHoles.Load(), safeSide.Load(), badBytes.Load())
}
