//go:build linux

package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// redisCalls is the number of calls that the volume's Redis did, by kind. Calls that only
// ask or wait for the connection are left out.
func redisCalls() map[string]int {
	host, _, _ := strings.Cut(proxyAddr(), "/")
	c, err := net.DialTimeout("tcp", host, 10*time.Second)
	must(err, "Redis")
	defer c.Close()
	must(c.SetDeadline(time.Now().Add(20*time.Second)), "Redis")
	ask := func(args ...string) string {
		var b strings.Builder
		fmt.Fprintf(&b, "*%d\r\n", len(args))
		for _, a := range args {
			fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
		}
		_, err := c.Write([]byte(b.String()))
		must(err, "Redis")
		return b.String()
	}
	in := bufio.NewReader(c)
	ask("AUTH", "admin", secret("admin.pass"))
	line, err := in.ReadString('\n')
	must(err, "Redis")
	if !strings.HasPrefix(line, "+OK") {
		fail("Redis refuses the login")
	}
	ask("INFO", "commandstats")
	line, err = in.ReadString('\n')
	must(err, "Redis")
	size, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "$")))
	must(err, "INFO: "+strings.TrimSpace(line))
	calls := map[string]int{}
	for read := 0; read < size; {
		line, err := in.ReadString('\n')
		must(err, "INFO")
		read += len(line)
		name, stats, ok := strings.Cut(strings.TrimPrefix(strings.TrimSpace(line), "cmdstat_"), ":calls=")
		if n, _, _ := strings.Cut(stats, ","); ok {
			switch name {
			case "ping", "info", "auth", "client|setinfo", "client|setname", "hello":
			default:
				calls[name], _ = strconv.Atoi(n)
			}
		}
	}
	return calls
}

// caseOnlineCost counts what new folders (200, five deep) and new files (-files, 1,000,
// 50 in a folder) cost the server, with a link. The calls of a quiet time as long are
// taken off. Nothing else may use the lab's server meanwhile.
func caseOnlineCost(l *lab, r *result) {
	files := 1000
	if l.files > 0 {
		files = l.files
	}
	l.startApp(4000)
	top := filepath.Join(vol, l.dir)
	time.Sleep(15 * time.Second)
	total := func(m map[string]int) (n int) {
		for _, c := range m {
			n += c
		}
		return n
	}
	began, before := time.Now(), redisCalls()
	time.Sleep(20 * time.Second)
	idle := float64(total(redisCalls())-total(before)) / time.Since(began).Seconds()
	r.set("quiet_calls_per_s", round(idle))
	count := func(what string, n int, do func()) {
		began, before := time.Now(), redisCalls()
		do()
		r.set(what+"_took_s", round(time.Since(began).Seconds()))
		must(l.drained(l.drainLimit()), "the uploads")
		time.Sleep(8 * time.Second) // the feed reads the folders again
		after := redisCalls()
		took := time.Since(began).Seconds()
		calls := float64(total(after)-total(before)) - idle*took
		r.set("calls_per_"+what, round(calls/float64(n)))
		kinds := map[string]int{}
		for name, c := range after {
			if d := c - before[name]; d*50 > total(after)-total(before) {
				kinds[name] = d
			}
		}
		logf("%s: %.0f calls for %d in %.0f s, %v", what, calls, n, took, kinds)
	}
	count("new_folder", 200, func() {
		for i := range 40 {
			name := top
			for depth := range 5 {
				name = filepath.Join(name, fmt.Sprintf("day%d-%d", i, depth))
				must(os.Mkdir(name, 0o755), "mkdir")
			}
		}
	})
	count("new_file", files, func() {
		for i := range files {
			dir := filepath.Join(top, fmt.Sprintf("card%d", i/50))
			if i%50 == 0 {
				must(os.Mkdir(dir, 0o755), "mkdir")
			}
			must(writeSynced(filepath.Join(dir, fmt.Sprintf("%d.jpg", i)), content(uint64(i), 20_000)), "save")
		}
	})
	r.check("counted", true, "")
}
