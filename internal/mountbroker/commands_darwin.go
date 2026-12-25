//go:build darwin

package mountbroker

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

// NoMountCommand reports an error while a mount_nfs of this user runs, or when
// the list of processes cannot be read. A command of a killed service runs on.
func NoMountCommand() error {
	processes, err := unix.SysctlKinfoProcSlice("kern.proc.all")
	if err != nil {
		return fmt.Errorf("list of processes: %w", err)
	}
	if len(processes) == 0 {
		return errors.New("list of processes is empty")
	}
	for _, p := range processes {
		if p.Eproc.Ucred.Uid == uint32(os.Getuid()) && unix.ByteSliceToString(p.Proc.P_comm[:]) == "mount_nfs" {
			return fmt.Errorf("a mount command is still running (process %d)", p.Proc.P_pid)
		}
	}
	return nil
}

// Custodians lists the NFS custodians of this user, also those that hang in the
// kernel.
func Custodians() ([]Custodian, error) {
	processes, err := unix.SysctlKinfoProcSlice("kern.proc.all")
	if err != nil {
		return nil, fmt.Errorf("list of processes: %w", err)
	}
	var found []Custodian
	for _, p := range processes {
		const comm = "juicemount-mount-probe"
		name := unix.ByteSliceToString(p.Proc.P_comm[:])
		if p.Eproc.Ucred.Uid != uint32(os.Getuid()) || name == "" || !strings.HasPrefix(comm, name) {
			continue
		}
		raw, err := unix.SysctlRaw("kern.procargs2", int(p.Proc.P_pid))
		if err != nil {
			continue // it has ended
		}
		if op, ok := custodianOperation(raw); ok {
			found = append(found, Custodian{PID: int(p.Proc.P_pid), Orphan: p.Eproc.Ppid == 1, Operation: op})
		}
	}
	return found, nil
}

// EndCustodian kills one custodian.
func EndCustodian(pid int) error { return unix.Kill(pid, unix.SIGKILL) }
