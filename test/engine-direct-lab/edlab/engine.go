//go:build linux

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"
)

// The helper answers only the process that started it, on a private socket, and
// has no metrics port. So the lab borrows one of the server's own connections:
// it copies the descriptor (pidfd_getfd), sends one request while the server is
// quiet, and reads the whole answer. The server never sees it.
//
// The FUSE mount publishes the same counters on a port.

type dupConn struct{ fd int }

func (c dupConn) Read(b []byte) (int, error)  { return unix.Read(c.fd, b) }
func (c dupConn) Write(b []byte) (int, error) { return unix.Write(c.fd, b) }

func (l *lab) helperCall(class wire.Class, op wire.Op, body []byte) (reply []byte, err error) {
	if l.server == nil {
		return nil, errors.New("no server")
	}
	pid := l.server.Process.Pid
	pidfd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		return nil, err
	}
	defer unix.Close(pidfd)
	fds, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid))
	if err != nil {
		return nil, err
	}
	err = errors.New("the server holds no connection to a helper")
	for _, e := range fds {
		n, _ := strconv.Atoi(e.Name())
		link, _ := os.Readlink(fmt.Sprintf("/proc/%d/fd/%s", pid, e.Name()))
		if !strings.HasPrefix(link, "socket:") {
			continue
		}
		fd, derr := unix.PidfdGetfd(pidfd, n, 0)
		if derr != nil {
			err = derr
			continue
		}
		reply, err = helperExchange(fd, class, op, body)
		unix.Close(fd)
		if err == nil {
			return reply, nil
		}
	}
	return nil, err
}

var errNotHelper = errors.New("not a helper connection")

func helperExchange(fd int, class wire.Class, op wire.Op, body []byte) ([]byte, error) {
	// The listener's own descriptor has no peer; a client's has the socket path.
	peer, err := unix.Getpeername(fd)
	if err != nil {
		return nil, errNotHelper
	}
	if a, ok := peer.(*unix.SockaddrUnix); !ok || a.Name == "" {
		return nil, errNotHelper
	}
	// The server's descriptors do not block; wait here instead.
	c := pollConn{dupConn{fd}}
	if err := wire.WriteRequest(c, wire.Request{Op: op, Class: class, Body: body}); err != nil {
		return nil, err
	}
	r, err := wire.ReadReply(c)
	if err != nil {
		return nil, err
	}
	if r.Status != 0 {
		return nil, unix.Errno(r.Status)
	}
	return r.Body, nil
}

type pollConn struct{ dupConn }

func (c pollConn) wait(events int16) error {
	for {
		n, err := unix.Poll([]unix.PollFd{{Fd: int32(c.fd), Events: events}}, 5000)
		if err == unix.EINTR {
			continue
		}
		if err == nil && n == 0 {
			return errors.New("the helper did not answer in 5 s")
		}
		return err
	}
}

func (c pollConn) Read(b []byte) (int, error) {
	for {
		n, err := c.dupConn.Read(b)
		if err != unix.EAGAIN && err != unix.EINTR {
			if n == 0 && err == nil && len(b) > 0 {
				err = errors.New("connection closed")
			}
			return max(n, 0), err
		}
		if err := c.wait(unix.POLLIN); err != nil {
			return 0, err
		}
	}
}

func (c pollConn) Write(b []byte) (int, error) {
	done := 0
	for done < len(b) {
		n, err := c.dupConn.Write(b[done:])
		if n > 0 {
			done += n
		}
		if err == unix.EAGAIN || err == unix.EINTR {
			err = c.wait(unix.POLLOUT)
		}
		if err != nil {
			return done, err
		}
	}
	return done, nil
}

var metricsLine = regexp.MustCompile(`metrics listening on ([0-9.]+:[0-9]+)`)

// engineMetrics is the JuiceFS engine's Prometheus text.
func (l *lab) engineMetrics() (string, error) {
	if l.arm == "fuse" {
		log, err := os.ReadFile(state + "/.juicefs/juicefs.log")
		if err != nil {
			return "", err
		}
		m := metricsLine.FindAllSubmatch(log, -1) // another port when the usual one is taken
		if m == nil {
			return "", errors.New("the mount logged no metrics address")
		}
		b, err := httpGet("http://" + string(m[len(m)-1][1]) + "/metrics")
		return string(b), err
	}
	b, err := l.helperCall(wire.ClassCtl, wire.OpStats, nil)
	if err != nil {
		return "", err
	}
	var s wire.StatsReply
	err = json.Unmarshal(b, &s)
	return s.Metrics, err
}

// metric adds up the series of one counter whose labels contain label.
func metric(text, name, label string) (total float64, found bool) {
	for _, m := range regexp.MustCompile(`(?m)^juicefs_`+name+`(\{[^}]*\})? ([0-9.e+]+)$`).FindAllStringSubmatch(text, -1) {
		found = true
		if v, err := strconv.ParseFloat(m[2], 64); err == nil && strings.Contains(m[1], label) {
			total += v
		}
	}
	return total, found
}

var errNoMetric = errors.New("the engine has no metric")

func (l *lab) engineMetric(name, label string) (float64, error) {
	var err error
	for i := 0; i < 5; i++ {
		var text string
		if text, err = l.engineMetrics(); err == nil {
			if v, ok := metric(text, name, label); ok {
				return v, nil
			}
			err = fmt.Errorf("%w %s", errNoMetric, name)
		}
		time.Sleep(300 * time.Millisecond)
	}
	return 0, err
}

// openHandles is how many file handles the engine holds open, and how many of
// them the server still knows (its pool keeps an idle handle for 2 minutes).
func (l *lab) openHandles() (engine, pooled int, err error) {
	v, err := l.engineMetric("fuse_open_handlers", "")
	if err != nil {
		return 0, 0, err
	}
	b, err := httpGet("http://" + httpAddr + "/metrics")
	if err != nil {
		return 0, 0, err
	}
	var m struct {
		Pool struct {
			Open int `json:"open"`
		} `json:"fd_pool"`
	}
	err = json.Unmarshal(b, &m)
	return int(v), m.Pool.Open, err
}

// objectBytes is how much the engine has downloaded from the object store.
//
// The counter does not exist before the first transfer. So it may be missing
// only in an engine that has just started (fresh).
func (l *lab) objectBytes(fresh bool) float64 {
	v, err := l.engineMetric("object_request_data_bytes", `"GET"`)
	if fresh && errors.Is(err, errNoMetric) {
		return 0
	}
	must(err, "download counter")
	return v
}
