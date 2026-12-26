//go:build linux

package main

import (
	"encoding/binary"
	"os"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// linkCount counts what this machine says to the servers on its link: the round
// trips, the connections and the bytes, for each server port (6379: the database,
// 9000: the store of the blocks).
//
// A round trip is one question with its answer: on one connection, the first
// packet with bytes that leaves after a packet with bytes came in. A block of
// 4 MiB that leaves in 3,000 packets is one question. A server that first says
// "go on" (HTTP 100) makes it two, and they are two.
//
// It reads the headers of all packets of eth0 (a packet socket, which needs
// CAP_NET_RAW). The teammate's client of this machine talks on the same link,
// so nothing else may work on /mate while it counts.
type linkCount struct {
	fd   int
	done chan struct{}

	mu      sync.Mutex
	lastOut map[[3]uint32]bool // of a connection: the last packet with bytes left
	trips   map[uint16]int
	conns   map[uint16]int
	sent    map[uint16]int64 // bytes of the requests, without headers
	got     map[uint16]int64 // bytes of the answers
	wire    int64            // bytes of all packets that left, with their IP headers
}

func htons(v uint16) uint16 { return v<<8 | v>>8 }

func countLink() *linkCount {
	fd, err := unix.Socket(unix.AF_PACKET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, int(htons(unix.ETH_P_ALL))) // only a socket for all kinds sees what leaves
	must(err, "a socket that sees the packets of the link")
	_ = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUFFORCE, 64<<20)
	b, err := os.ReadFile("/sys/class/net/eth0/ifindex")
	must(err, "the link's number")
	index := 0
	for _, c := range b {
		if c >= '0' && c <= '9' {
			index = index*10 + int(c-'0')
		}
	}
	must(unix.Bind(fd, &unix.SockaddrLinklayer{Protocol: htons(unix.ETH_P_ALL), Ifindex: index}), "bind to the link")
	must(unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &unix.Timeval{Usec: 100_000}), "a limit for one read")
	c := &linkCount{fd: fd, done: make(chan struct{}), lastOut: map[[3]uint32]bool{}, trips: map[uint16]int{}, conns: map[uint16]int{}, sent: map[uint16]int64{}, got: map[uint16]int64{}}
	go c.read()
	return c
}

func (c *linkCount) read() {
	defer close(c.done)
	buf := make([]byte, 96)
	for {
		n, from, err := unix.Recvfrom(c.fd, buf, unix.MSG_TRUNC)
		if err == unix.EAGAIN || err == unix.EINTR {
			c.mu.Lock()
			closed := c.fd < 0
			c.mu.Unlock()
			if closed {
				return
			}
			continue
		}
		if err != nil {
			logf("the counter of the link stopped: %v", err)
			return
		}
		ll, ok := from.(*unix.SockaddrLinklayer)
		if !ok || ll.Protocol != htons(unix.ETH_P_IP) || n < 40 || buf[0]>>4 != 4 || buf[9] != unix.IPPROTO_TCP {
			continue
		}
		out := ll.Pkttype == unix.PACKET_OUTGOING
		ihl := int(buf[0]&15) * 4
		total := int(binary.BigEndian.Uint16(buf[2:]))
		if ihl+20 > len(buf) {
			continue
		}
		tcp := buf[ihl:]
		payload := total - ihl - int(tcp[12]>>4)*4
		local, remote, peer := binary.BigEndian.Uint16(tcp[0:]), binary.BigEndian.Uint16(tcp[2:]), binary.BigEndian.Uint32(buf[16:])
		if !out {
			local, remote, peer = remote, local, binary.BigEndian.Uint32(buf[12:])
		}
		if remote != 6379 && remote != 9000 {
			continue
		}
		key := [3]uint32{peer, uint32(remote), uint32(local)}
		c.mu.Lock()
		if out {
			c.wire += int64(total)
			if tcp[13]&2 != 0 { // SYN
				c.conns[remote]++
				delete(c.lastOut, key)
			}
		}
		if payload > 0 {
			if out {
				c.sent[remote] += int64(payload)
				if !c.lastOut[key] {
					c.trips[remote]++
				}
			} else {
				c.got[remote] += int64(payload)
			}
			c.lastOut[key] = out
		}
		c.mu.Unlock()
	}
}

// linkCounts is what was counted up to a moment.
type linkCounts struct {
	databaseTrips, blockTrips, connections int
	sentMB                                 float64 // on the link, with the headers of IP and TCP
	databaseMB, blocksMB, answersMB        float64 // the bytes of the questions to each server, and of all answers
	lost                                   uint32  // packets that the socket could not keep
}

func (c *linkCount) now() linkCounts {
	c.mu.Lock()
	defer c.mu.Unlock()
	return linkCounts{databaseTrips: c.trips[6379], blockTrips: c.trips[9000], connections: c.conns[6379] + c.conns[9000], sentMB: float64(c.wire) / 1e6,
		databaseMB: float64(c.sent[6379]) / 1e6, blocksMB: float64(c.sent[9000]) / 1e6, answersMB: float64(c.got[6379]+c.got[9000]) / 1e6}
}

func (c *linkCount) stop() linkCounts {
	got := c.now()
	if st, err := unix.GetsockoptTpacketStats(c.fd, unix.SOL_PACKET, unix.PACKET_STATISTICS); err == nil {
		got.lost = st.Drops
	}
	c.mu.Lock()
	fd := c.fd
	c.fd = -1
	c.mu.Unlock()
	select {
	case <-c.done:
	case <-time.After(time.Second):
	}
	_ = unix.Close(fd)
	return got
}
