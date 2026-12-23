package derivatives

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// The derivative tree and the volume's trash.
//
// JuiceFS keeps every file that is deleted or replaced for the trash's
// retention. For the farm's own files that is only cost: a manifest is
// replaced several times for each asset, so a sweep buried the files a user
// deleted under thousands of the farm's. On a JuiceFS mount these two
// functions replace and remove without leaving anything in the trash. They use
// what stock JuiceFS 1.3 has: a rename that exchanges two names, and the
// control file's remove with "skip trash" (`juicefs rmr --skip-trash`), which
// only root can ask for. Anywhere else, and when the mount cannot do one of the
// two, they do the plain rename or unlink.

const (
	jfsControlIno = 0x7FFFFFFF00000002
	jfsRmr        = 1002 // meta.Rmr
	jfsProgress   = 0xFE // meta.CPROGRESS, then 16 bytes
)

// quiet runs f on a thread that no signal reaches. A signal that arrives during
// a call into a FUSE mount cancels the call: JuiceFS answers EINTR or EIO, and
// its change may be done or not. The Go scheduler sends signals all the time,
// and so does every ffmpeg that ends.
func quiet[T any](f func() T) T {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var all, old unix.Sigset_t
	for i := range all.Val {
		all.Val[i] = ^all.Val[i]
	}
	if unix.PthreadSigmask(unix.SIG_BLOCK, &all, &old) == nil {
		defer func() { _ = unix.PthreadSigmask(unix.SIG_SETMASK, &old, nil) }()
	}
	return f()
}

// commitName renames staged onto final inside the directory dfd. After an
// error the caller removes staged, whichever of the two files has that name.
func commitName(dfd int, staged, final string) error {
	return quiet(func() error { return commitQuiet(dfd, staged, final) })
}

func commitQuiet(dfd int, staged, final string) error {
	if jfsControl(dfd) == "" {
		return unix.Renameat(dfd, staged, dfd, final)
	}
	err := error(unix.ENOENT)
	for try := 0; try < 10 && errors.Is(err, unix.ENOENT); try++ {
		err = unix.Renameat2(dfd, staged, dfd, final, unix.RENAME_NOREPLACE)
		if errors.Is(err, unix.EEXIST) {
			// A reader sees the old file or the new one, as with a plain rename.
			// ENOENT: the old one vanished, so look again.
			if err = unix.Renameat2(dfd, staged, dfd, final, unix.RENAME_EXCHANGE); err == nil {
				removeQuiet(dfd, staged) // now the old file
			}
		}
	}
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EOPNOTSUPP) {
		return unix.Renameat(dfd, staged, dfd, final)
	}
	// Any other error can come from an exchange that was made. A plain rename
	// would then put the old file back.
	return err
}

// removeName deletes one of the farm's own files in the directory dfd.
func removeName(dfd int, name string) {
	quiet(func() error { removeQuiet(dfd, name); return nil })
}

func removeQuiet(dfd int, name string) {
	if ctl := jfsControl(dfd); ctl != "" {
		var st unix.Stat_t
		if unix.Fstatat(dfd, name, &st, unix.AT_SYMLINK_NOFOLLOW) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
			return // gone, or not a file this package made
		}
		if unix.Fstat(dfd, &st) == nil {
			for range 3 {
				if err := jfsRemove(ctl, st.Ino, name); err == nil || errors.Is(err, unix.ENOENT) {
					return
				}
			}
		}
	}
	_ = unix.Unlinkat(dfd, name, 0)
}

// jfsRemove asks the mount behind ctl to unlink dir/name without the trash.
func jfsRemove(ctl string, dir uint64, name string) error {
	if len(name) > 255 {
		return unix.ENAMETOOLONG
	}
	f, err := os.OpenFile(ctl, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	body := binary.BigEndian.AppendUint64(nil, dir)
	body = append(append(body, byte(len(name))), name...)
	body = append(body, 1, 1) // skip the trash; one worker
	msg := binary.BigEndian.AppendUint32(nil, jfsRmr)
	msg = binary.BigEndian.AppendUint32(msg, uint32(len(body)))
	if _, err := f.Write(append(msg, body...)); err != nil {
		return err
	}
	// The answer: progress records, then one byte with the error number.
	buf := make([]byte, 4096)
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		n, err := f.Read(buf)
		if n == 0 {
			if err != nil && !errors.Is(err, unix.EAGAIN) && err.Error() != "EOF" {
				return err
			}
			time.Sleep(2 * time.Millisecond)
			continue
		}
		for off := 0; off < n; off += 17 {
			if off+1 == n {
				if buf[off] == 0 {
					return nil
				}
				return unix.Errno(buf[off])
			}
			if buf[off] != jfsProgress {
				return fmt.Errorf("derivatives: unknown answer from %s", ctl)
			}
		}
	}
	return unix.ETIMEDOUT
}

var (
	jfsControlMu sync.Mutex
	jfsControls  = map[uint64]string{} // device -> control file, "" for none
)

// jfsControl finds the control file of the JuiceFS mount that holds dfd, or ""
// when this is another file system or not root. The control file is told by the
// inode number JuiceFS gives only to it, so a planted ".control" is not used.
func jfsControl(dfd int) string {
	var st unix.Stat_t
	if os.Geteuid() != 0 || unix.Fstat(dfd, &st) != nil {
		return ""
	}
	jfsControlMu.Lock()
	defer jfsControlMu.Unlock()
	if ctl, ok := jfsControls[st.Dev]; ok {
		return ctl
	}
	ctl, dev := "", st.Dev
	if dir, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", dfd)); err == nil {
		for dir != "/" && dir != "." {
			if unix.Lstat(dir, &st) != nil || st.Dev != dev {
				break
			}
			if st.Ino == 1 { // the top of the volume
				p := filepath.Join(dir, ".control")
				if unix.Lstat(p, &st) == nil && st.Dev == dev && st.Ino == jfsControlIno {
					ctl = p
				}
				break
			}
			dir = filepath.Dir(dir)
		}
	}
	jfsControls[dev] = ctl
	return ctl
}
