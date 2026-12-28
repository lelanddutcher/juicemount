// Package openfiles asks the kernel which programs have which files of one volume open
// for writing.
//
// NFS has no "close", so the file service cannot hear that a program is done with a file.
// The kernel of this machine knows it, for the programs that this user may look at:
// libproc on macOS, /proc on Linux. Programs of other users stay hidden unless the caller
// is root. So an answer that names nobody does not say that nobody has the file open: it
// says that no program which could be read has. The caller must know which of the two it
// needs (Sees).
//
// Every question can stand still in the kernel. On macOS the kernel reads the attributes
// of each open file to answer, and a file on a network volume whose server is silent
// makes that wait. Ask from a thread that nothing else waits for.
package openfiles

import (
	"errors"
	"os"
	"slices"
	"time"
)

// ErrNotSupported is the answer on a system that has no such question.
var ErrNotSupported = errors.New("openfiles: this system cannot say who has a file open")

// ErrNoVolume: the volume is not mounted, as far as this process can see.
var ErrNoVolume = errors.New("openfiles: the volume is not mounted")

// Volume names one mounted volume to the kernel.
type Volume struct {
	// FSID is the number of the mount (statfs f_fsid). macOS goes by it, and never by a
	// path: a path on a dead mount does not answer. Another mount at the same place has
	// another number.
	FSID [2]int32
	// Path is the place of the mount. Linux goes by it, through /proc/self/mountinfo,
	// which asks no file system.
	Path string
}

// Holder is one descriptor of a program that is open for writing.
type Holder struct {
	PID     int32
	FD      int32
	File    uint64 // the number of the file on its volume (st_ino)
	Program string
}

// Look is the answer to one walk over the programs.
type Look struct {
	Began time.Time
	Took  time.Duration
	// Writers are the descriptors on the volume that are open for writing.
	Writers []Holder
	// Whole: every program that this process may read was read to its end. Only then does
	// "nobody" mean that none of those programs has the file open.
	Whole bool
	// Programs were read, Others belong to users that this process may not read, Refused
	// are programs of this user that did not answer, Files are the descriptors that were
	// looked at.
	Programs, Others, Refused, Files int
	// Missed are descriptors of which the kernel did not say what they are: the file did
	// not answer, or the list was cut off. MissedBy is a program that has one, and MissedErr is
	// what the kernel said. Any of them can be a file of the volume, so the look is not whole.
	Missed    int
	MissedBy  string
	MissedErr string
	// Skipped are descriptors of programs of macOS itself on files that macOS keeps secret, as
	// the places a person was at. Every Mac has some, so they do not count as missed.
	// The kernel refuses such a file whoever has it open. So none of them is a file that it has
	// described to this process before, unless that file became secret since: a caller that
	// knows who had its file open looks for that descriptor here. File is 0.
	Skipped []Holder
}

// add puts a descriptor that a walk found into the look: one that macOS keeps secret into
// Skipped, any other into Writers.
func (l *Look) add(h Holder, secret bool) {
	if secret {
		h.File = 0
		l.Skipped = append(l.Skipped, h)
		return
	}
	l.Writers = append(l.Writers, h)
}

// Skips reports whether h is a descriptor of which the kernel did not say what it is now.
func (l Look) Skips(h Holder) bool {
	return slices.ContainsFunc(l.Skipped, func(s Holder) bool { return s.PID == h.PID && s.FD == h.FD })
}

// Has reports whether a program has file open for writing.
func (l Look) Has(file uint64) bool {
	for _, h := range l.Writers {
		if h.File == file {
			return true
		}
	}
	return false
}

// Ended reports whether none of the programs is there any more. A program is there until it
// has closed its files and its parent has taken note of its end. "No such program" from a
// question about its files comes before that, while the last bytes of a file can still be on
// their way (proc_exit of macOS: proc_refdrain, then fdt_invalidate).
func Ended(pids []int32) (bool, error) {
	there, err := running()
	if err != nil {
		return false, err
	}
	for _, pid := range pids {
		if _, is := there[pid]; is {
			return false, nil
		}
	}
	return true, nil
}

// Sees reports whether a walk of this process reads the programs of uid.
func Sees(uid uint32) bool {
	me := os.Geteuid()
	return me == 0 || me >= 0 && uint32(me) == uid
}
