//go:build darwin

package mountbroker

import (
	"errors"
	"fmt"
	"os"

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
