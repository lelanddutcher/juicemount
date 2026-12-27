//go:build linux

package openfiles

import (
	"bufio"
	"bytes"
	"errors"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// procRoot is /proc. A test puts another tree there.
var procRoot = "/proc"

// mounts are the mounts of one volume, as this process sees them.
type mounts struct {
	ids map[int]struct{} // their numbers in /proc/PID/fdinfo ("mnt_id")
	dev uint64           // the device of the volume, for a descriptor of another name space
	all map[int]struct{} // every mount that this process sees
}

// mountsAt reads /proc/self/mountinfo. A volume can be mounted more than once (a bind
// mount, a second mount of the same export): every mount of the same device counts.
func mountsAt(path string) (mounts, error) {
	m := mounts{ids: map[int]struct{}{}, all: map[int]struct{}{}}
	raw, err := os.ReadFile(procRoot + "/self/mountinfo")
	if err != nil {
		return m, err
	}
	if path == "" {
		return m, ErrNoVolume
	}
	if path = strings.TrimRight(path, "/"); path == "" {
		path = "/"
	}
	type row struct {
		id  int
		dev string
	}
	var rows []row
	dev := ""
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(line)
		if len(f) < 5 {
			continue
		}
		id, err := strconv.Atoi(f[0])
		if err != nil {
			continue
		}
		m.all[id] = struct{}{}
		rows = append(rows, row{id, f[2]})
		if unescapeMount(f[4]) == path {
			dev = f[2] // the last mount at a place is the one that shows
		}
	}
	if dev == "" {
		return m, ErrNoVolume
	}
	for _, r := range rows {
		if r.dev == dev {
			m.ids[r.id] = struct{}{}
		}
	}
	major, minor, ok := strings.Cut(dev, ":")
	ma, err1 := strconv.ParseUint(major, 10, 32)
	mi, err2 := strconv.ParseUint(minor, 10, 32)
	if !ok || err1 != nil || err2 != nil {
		return m, ErrNoVolume
	}
	m.dev = unix.Mkdev(uint32(ma), uint32(mi))
	return m, nil
}

// unescapeMount undoes the octal escapes of mountinfo (a space is \040).
func unescapeMount(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// descriptor is what /proc/PID/fdinfo/FD says.
type descriptor struct {
	write  bool
	mount  int
	ino    uint64
	hasIno bool
}

func readDescriptor(pid, fd string) (descriptor, error) {
	var d descriptor
	raw, err := os.ReadFile(procRoot + "/" + pid + "/fdinfo/" + fd)
	if err != nil {
		return d, err
	}
	d.mount = -1
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		key, val, ok := strings.Cut(sc.Text(), ":")
		if !ok {
			continue
		}
		val = strings.TrimSpace(val)
		switch key {
		case "flags":
			if flags, err := strconv.ParseUint(val, 8, 32); err == nil {
				d.write = flags&unix.O_ACCMODE != unix.O_RDONLY && flags&unix.O_PATH == 0
			}
		case "mnt_id":
			if id, err := strconv.Atoi(val); err == nil {
				d.mount = id
			}
		case "ino":
			if ino, err := strconv.ParseUint(val, 10, 64); err == nil {
				d.ino, d.hasIno = ino, true
			}
		}
	}
	return d, nil
}

// onVolume reports whether descriptor fd of pid is on the volume, and the number of its
// file. A mount of this name space is told by its number, without a question to any file
// system. For any other one the file is asked (a kernel before 5.14 does not say the
// number of the file either).
func (m mounts) onVolume(pid, fd string, d descriptor) (uint64, bool) {
	if _, known := m.all[d.mount]; known && d.hasIno {
		_, on := m.ids[d.mount]
		return d.ino, on
	}
	var st unix.Stat_t
	if err := unix.Stat(procRoot+"/"+pid+"/fd/"+fd, &st); err != nil {
		return 0, false
	}
	return st.Ino, uint64(st.Dev) == m.dev //nolint:unconvert // the type differs between systems
}

// Writers walks over the programs once. See the note at the walk of macOS: a program that
// begins while the walk runs is read at its end.
func Writers(v Volume) (Look, error) {
	look := Look{Began: time.Now()}
	m, err := mountsAt(v.Path)
	if err != nil {
		return look, err
	}
	walked := make(map[string]struct{})
	whole := true
	for round := 0; round < 3; round++ {
		dirs, err := os.ReadDir(procRoot)
		if err != nil {
			look.Took = time.Since(look.Began)
			return look, err
		}
		fresh := 0
		for _, dir := range dirs {
			pid := dir.Name()
			if _, done := walked[pid]; done || pid[0] < '0' || pid[0] > '9' {
				continue
			}
			walked[pid] = struct{}{}
			fresh++
			info, err := os.Stat(procRoot + "/" + pid)
			if err != nil {
				continue // it has ended
			}
			if st, ok := info.Sys().(*syscall.Stat_t); ok && !Sees(st.Uid) {
				look.Others++
				continue
			}
			fds, err := os.ReadDir(procRoot + "/" + pid + "/fdinfo")
			switch {
			case errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH):
				continue
			case err != nil:
				look.Refused++
				whole = false
				continue
			}
			look.Programs++
			for _, f := range fds {
				d, err := readDescriptor(pid, f.Name())
				if err != nil {
					continue // closed meanwhile
				}
				look.Files++
				if !d.write {
					continue
				}
				ino, on := m.onVolume(pid, f.Name(), d)
				if !on {
					continue
				}
				n, _ := strconv.Atoi(pid)
				fd, _ := strconv.Atoi(f.Name())
				name, _ := os.ReadFile(procRoot + "/" + pid + "/comm")
				look.Writers = append(look.Writers, Holder{PID: int32(n), FD: int32(fd), File: ino, Program: strings.TrimSpace(string(name))})
			}
		}
		if fresh == 0 {
			look.Whole = whole
			break
		}
	}
	look.Took = time.Since(look.Began)
	// A volume that went away in the middle took the open files of its programs along,
	// by force or not. "Nobody" would then say nothing about a close.
	if after, err := mountsAt(v.Path); err != nil || after.dev != m.dev {
		return look, ErrNoVolume
	}
	return look, nil
}

// MountedAt names the volume that is mounted at exactly path.
func MountedAt(path string) (Volume, error) {
	if _, err := mountsAt(path); err != nil {
		return Volume{}, err
	}
	return Volume{Path: strings.TrimRight(path, "/")}, nil
}

// Holds reports whether the descriptor of h is still open for writing on its file.
func Holds(v Volume, h Holder) (bool, error) {
	m, err := mountsAt(v.Path)
	if err != nil {
		return false, err
	}
	pid, fd := strconv.Itoa(int(h.PID)), strconv.Itoa(int(h.FD))
	d, err := readDescriptor(pid, fd)
	switch {
	case errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH):
		return false, nil
	case err != nil:
		return false, err
	}
	ino, on := m.onVolume(pid, fd, d)
	return d.write && on && ino == h.File, nil
}

// VolumeAt names the volume that is mounted at path, or that holds it.
func VolumeAt(path string) (Volume, error) {
	raw, err := os.ReadFile(procRoot + "/self/mountinfo")
	if err != nil {
		return Volume{}, err
	}
	best := ""
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(line)
		if len(f) < 5 {
			continue
		}
		at := unescapeMount(f[4])
		if (path == at || strings.HasPrefix(path, strings.TrimRight(at, "/")+"/")) && len(at) >= len(best) {
			best = at
		}
	}
	if best == "" {
		return Volume{}, ErrNoVolume
	}
	return Volume{Path: best}, nil
}
