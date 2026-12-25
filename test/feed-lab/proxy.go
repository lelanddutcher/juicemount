package main

import (
	"bytes"
	"net"
	"sync"
	"time"
)

// scope says which connections a cut hits.
type scope int

const (
	feedOnly scope = iota // connections that sent SUBSCRIBE or PSUBSCRIBE
	all
)

// proxy is the link between one client and Redis. It can cut the link the way
// a real one breaks: a reset, or silence (nothing arrives, nothing fails).
type proxy struct {
	ln       net.Listener
	upstream string
	delay    time.Duration // one way

	mu      sync.Mutex
	changed *sync.Cond
	links   map[*link]struct{}
	silent  map[scope]bool // hold bytes of matching links
	refuse  map[scope]bool // reset matching links at once

	scans       []time.Time // starts of a whole-tree scan
	subscribes  []time.Time // PSUBSCRIBE commands that went through
	feedClosed  time.Time   // the first feed link's end since watch()
	bytesDown   int64
	onFeedClose func()
}

type link struct {
	p        *proxy
	cl, up   net.Conn
	feed     bool
	halfOpen bool // the server side is gone, the client side stays mute
	once     sync.Once
}

func newProxy(upstream string, delay time.Duration) (*proxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &proxy{ln: ln, upstream: upstream, delay: delay, links: map[*link]struct{}{},
		silent: map[scope]bool{}, refuse: map[scope]bool{}}
	p.changed = sync.NewCond(&p.mu)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	return p, nil
}

func (p *proxy) addr() string { return p.ln.Addr().String() }

func rst(c net.Conn) {
	if t, ok := c.(*net.TCPConn); ok {
		_ = t.SetLinger(0)
	}
	_ = c.Close()
}

func (p *proxy) serve(cl net.Conn) {
	p.mu.Lock()
	refused := p.refuse[all]
	for p.silent[all] { // a SYN that gets no answer
		p.changed.Wait()
	}
	p.mu.Unlock()
	if refused {
		rst(cl)
		return
	}
	up, err := net.DialTimeout("tcp", p.upstream, 5*time.Second)
	if err != nil {
		rst(cl)
		return
	}
	l := &link{p: p, cl: cl, up: up}
	p.mu.Lock()
	p.links[l] = struct{}{}
	p.mu.Unlock()
	go l.pump(up, cl, false)
	l.pump(cl, up, true)
}

func (l *link) end() {
	l.once.Do(func() {
		rst(l.cl)
		rst(l.up)
		p := l.p
		p.mu.Lock()
		delete(p.links, l)
		var fn func()
		if l.feed {
			if p.feedClosed.IsZero() {
				p.feedClosed = time.Now()
			}
			fn = p.onFeedClose
		}
		p.changed.Broadcast()
		p.mu.Unlock()
		if fn != nil {
			go fn()
		}
	})
}

func (l *link) hit(s scope) bool { return s == all || l.feed }

// scanStart is the tail of EVAL <script> 0 "0" 500: a scan from the beginning.
var scanStart = []byte("$1\r\n0\r\n$1\r\n0\r\n$3\r\n500\r\n")

func (l *link) pump(from, to net.Conn, up bool) {
	p := l.p
	type chunk struct {
		at time.Time
		b  []byte
	}
	queue := make(chan chunk, 4096)
	go func() {
		defer close(queue)
		var tail []byte
		buf := make([]byte, 64<<10)
		for {
			n, err := from.Read(buf)
			if n > 0 {
				b := append([]byte(nil), buf[:n]...)
				if up {
					now := time.Now()
					seen := append(tail, b...)
					p.mu.Lock()
					if bytes.Contains(bytes.ToLower(b), []byte("subscribe\r\n")) {
						l.feed = true
						if bytes.Contains(bytes.ToLower(b), []byte("psubscribe\r\n")) && !p.refuse[feedOnly] && !p.silent[feedOnly] {
							p.subscribes = append(p.subscribes, now)
						}
					}
					if bytes.Contains(seen, scanStart) {
						p.scans = append(p.scans, now)
					}
					p.mu.Unlock()
					tail = append([]byte(nil), seen[max(0, len(seen)-len(scanStart)+1):]...)
				} else {
					p.mu.Lock()
					p.bytesDown += int64(n)
					p.mu.Unlock()
				}
				queue <- chunk{time.Now().Add(p.delay), b}
			}
			if err != nil {
				return
			}
		}
	}()
	for c := range queue {
		time.Sleep(time.Until(c.at))
		p.mu.Lock()
		for !l.halfOpen && (p.silent[all] || (l.feed && p.silent[feedOnly])) {
			p.changed.Wait()
			if _, live := p.links[l]; !live {
				break
			}
		}
		refused := p.refuse[all] || (l.feed && p.refuse[feedOnly])
		half := l.halfOpen
		p.mu.Unlock()
		if half {
			continue
		}
		if refused {
			break
		}
		if _, err := to.Write(c.b); err != nil {
			break
		}
	}
	p.mu.Lock()
	half := l.halfOpen
	p.mu.Unlock()
	if half && !up {
		return // the client never learns that the server side ended
	}
	l.end()
	for range queue { //nolint:revive // let the reader end
	}
}

// reset ends matching links with a TCP reset and refuses new ones for hold.
func (p *proxy) reset(s scope, hold time.Duration) {
	p.mu.Lock()
	p.refuse[s] = hold > 0
	var hit []*link
	for l := range p.links {
		if l.hit(s) {
			hit = append(hit, l)
		}
	}
	p.mu.Unlock()
	for _, l := range hit {
		l.end()
	}
	if hold > 0 {
		time.Sleep(hold)
		p.mu.Lock()
		p.refuse[s] = false
		p.mu.Unlock()
	}
}

// silence holds every byte of matching links for d. Then the bytes go on (as
// after TCP sends them again), or the links are reset.
func (p *proxy) silence(s scope, d time.Duration, thenReset bool) {
	p.mu.Lock()
	p.silent[s] = true
	p.mu.Unlock()
	time.Sleep(d)
	if thenReset {
		p.reset(s, 0)
	}
	p.mu.Lock()
	p.silent[s] = false
	p.changed.Broadcast()
	p.mu.Unlock()
}

// forget drops the server side of the feed links; the client side stays open
// and mute. New links work. This is a router that lost its table, a tunnel
// that moved, or a server that vanished while the Mac slept.
func (p *proxy) forget() {
	p.mu.Lock()
	for l := range p.links {
		if l.feed {
			l.halfOpen = true
			_ = l.up.Close()
		}
	}
	p.changed.Broadcast()
	p.mu.Unlock()
}

// feedAddrs are the feed connections as Redis sees them (CLIENT LIST addr).
func (p *proxy) feedAddrs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for l := range p.links {
		if l.feed {
			out = append(out, l.up.LocalAddr().String())
		}
	}
	return out
}

func (p *proxy) scansSince(t time.Time) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, s := range p.scans {
		if s.After(t) {
			n++
		}
	}
	return n
}

func (p *proxy) lastSubscribe() (time.Time, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.subscribes) == 0 {
		return time.Time{}, 0
	}
	return p.subscribes[len(p.subscribes)-1], len(p.subscribes)
}

// watch starts the measurement: it forgets the ends seen so far.
func (p *proxy) watch() (subscribes int, bytes int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.feedClosed = time.Time{}
	return len(p.subscribes), p.bytesDown
}
