package procid

import (
	"errors"

	"golang.org/x/sys/unix"
)

const (
	flagExiting = 0x2000 // P_WEXIT, <sys/proc.h>; ps shows it as "E"
	statZombie  = 5      // SZOMB
)

func look(pid int) (state, error) {
	p, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		// The kernel answers with an empty list, and x/sys makes an error of
		// that. Only a second answer of the kernel counts as "no such process".
		if errors.Is(unix.Kill(pid, 0), unix.ESRCH) {
			return state{}, nil
		}
		return state{}, err
	}
	if int(p.Proc.P_pid) != pid {
		return state{}, errors.New("the kernel answered for another process")
	}
	start := p.Proc.P_starttime
	return state{found: true, start: start.Sec*1e6 + int64(start.Usec),
		exiting: p.Proc.P_flag&flagExiting != 0 || p.Proc.P_stat == statZombie}, nil
}
