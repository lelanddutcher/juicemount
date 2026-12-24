// Package procid tells whether one exact process has ended. A process number
// alone does not: macOS uses it again. The number and the start time together
// name one process of this boot.
//
// It proves death only. It is no authority and no identity of a caller.
package procid

// ID is one process. The zero value is an unknown process.
type ID struct {
	PID   int   `json:"pid"`
	Start int64 `json:"start"` // microseconds since 1970, from the kernel
}

// state is what the kernel says about a process number now.
type state struct {
	found   bool
	start   int64
	exiting bool
}

// Of returns the process that has this number now, or the zero ID.
func Of(pid int) ID { return of(pid, look) }

func of(pid int, look func(int) (state, error)) ID {
	if pid <= 1 { // launchd never ends
		return ID{}
	}
	s, err := look(pid)
	if err != nil || !s.found || s.exiting || s.start == 0 {
		return ID{}
	}
	return ID{PID: pid, Start: s.start}
}

// Gone is true only when it is proven that the process has ended or is ending.
// The kernel marks a process at the beginning of its end. From then on it runs no
// code of its own and cannot go on, but it can stay in that state for a long
// time: a thread that waits for a dead mount holds it, with its children, its
// open files and its network ports. An unknown process or a question without an
// answer proves nothing.
func (id ID) Gone() bool { return id.gone(look) }

func (id ID) gone(look func(int) (state, error)) bool {
	if id.PID <= 1 || id.Start == 0 {
		return false
	}
	s, err := look(id.PID)
	if err != nil {
		return false
	}
	return !s.found || s.exiting || s.start != id.Start
}
