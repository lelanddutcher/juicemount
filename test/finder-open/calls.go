package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	jmnfs "github.com/lelanddutcher/juicemount/internal/nfs"
)

func readCalls(file string) ([]call, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []call
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		var c call
		if json.Unmarshal(sc.Bytes(), &c) == nil && c.Proc != "" {
			out = append(out, c)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].T < out[j].T })
	return out, sc.Err()
}

// kindOf is the row of the table that a call belongs to.
func kindOf(c call) string {
	if c.Proc != "LOOKUP" {
		return c.Proc
	}
	k := "LOOKUP found"
	if c.Status == nfsNoEnt {
		k = "LOOKUP no such file"
	} else if c.Status != 0 {
		k = fmt.Sprintf("LOOKUP status %d", c.Status)
	}
	if strings.HasPrefix(c.Name, "._") {
		k += ` ("._" name)`
	}
	return k
}

// burst is a run of calls with no pause of gap or more in it: one opening of a
// folder, one command.
type burst struct {
	From       float64        `json:"from_s"`
	To         float64        `json:"to_s"`
	Calls      int            `json:"calls"`
	Kinds      map[string]row `json:"kinds"`
	WaitMs     float64        `json:"waiting_for_answers_ms"` // at least one call was not yet answered
	IdleMs     float64        `json:"between_calls_ms"`       // no call open: the client's own time
	ReadBytes  int            `json:"read_bytes"`
	ReadFiles  int            `json:"files_read"`
	DateMoves  int            `json:"folder_date_changes"`
	MaxFlight  int            `json:"most_calls_at_once"`
	Folders    map[string]int `json:"calls_by_folder,omitempty"`
	WallMs     float64        `json:"wall_ms"`
	ServerNote string         `json:"note,omitempty"`
}

func summarize(cs []call) burst {
	b := burst{Kinds: map[string]row{}, Folders: map[string]int{}}
	if len(cs) == 0 {
		return b
	}
	times := map[string]*timing{}
	read := map[string]bool{}
	dates := map[string]uint64{}
	type edge struct {
		t float64
		d int
	}
	var edges []edge
	b.From, b.To = cs[0].T, cs[0].T
	for _, c := range cs {
		k := kindOf(c)
		if times[k] == nil {
			times[k] = &timing{}
		}
		times[k].add(time.Duration(c.Ms * float64(time.Millisecond)))
		end := c.T + c.Ms/1000
		b.To = max(b.To, end)
		edges = append(edges, edge{c.T, 1}, edge{end, -1})
		if c.Proc == "READ" {
			b.ReadBytes += c.Bytes
			read[c.Path] = true
		}
		if c.Dir {
			folder := c.Path
			if c.Proc == "GETATTR" || c.Proc == "ACCESS" || strings.HasPrefix(c.Proc, "READDIR") || c.Proc == "LOOKUP" {
				if old, ok := dates[folder]; ok && old != c.Date {
					b.DateMoves++
				}
				dates[folder] = c.Date
			}
		}
		b.MaxFlight = max(b.MaxFlight, c.Flight+1)
		dir := c.Path
		if c.Proc != "LOOKUP" && !strings.HasPrefix(c.Proc, "READDIR") {
			if i := strings.LastIndex(dir, "/"); i >= 0 {
				dir = dir[:i]
			}
		}
		b.Folders[dir]++
	}
	sort.Slice(edges, func(i, j int) bool {
		return edges[i].t < edges[j].t || (edges[i].t == edges[j].t && edges[i].d > edges[j].d)
	})
	open, last := 0, b.From
	for _, e := range edges {
		if open > 0 {
			b.WaitMs += (e.t - last) * 1000
		} else {
			b.IdleMs += (e.t - last) * 1000
		}
		open += e.d
		last = e.t
	}
	for k, t := range times {
		b.Kinds[k] = row{len(t.samples), ms(t.total), us(t.percentile(0.5)), us(t.percentile(0.99))}
	}
	b.Calls, b.ReadFiles, b.WallMs = len(cs), len(read), (b.To-b.From)*1000
	if len(b.Folders) > 6 {
		b.Folders = nil
	}
	return b
}

// calls prints what a tap's log holds, cut into bursts.
func calls(args []string) error {
	fs := flag.NewFlagSet("calls", flag.ExitOnError)
	in := fs.String("in", "calls.jsonl", "a tap's log")
	gap := fs.Duration("gap", 2*time.Second, "a pause this long ends a burst")
	least := fs.Int("least", 100, "leave out bursts of fewer calls")
	asJSON := fs.Bool("json", false, "one JSON line per burst")
	_ = fs.Parse(args)
	cs, err := readCalls(*in)
	if err != nil {
		return err
	}
	var cut [][]call
	start, end := 0, 0.0
	for i, c := range cs {
		if i > start && c.T-end >= gap.Seconds() {
			cut = append(cut, cs[start:i])
			start, end = i, 0
		}
		end = max(end, c.T+c.Ms/1000)
	}
	if start < len(cs) {
		cut = append(cut, cs[start:])
	}
	n := 0
	for _, part := range cut {
		if len(part) < *least {
			continue
		}
		n++
		b := summarize(part)
		if *asJSON {
			out, _ := json.Marshal(b)
			fmt.Println(string(out))
			continue
		}
		fmt.Printf("\nburst %d: %.2f s to %.2f s = %.2f s, %d calls, at most %d at once\n", n, b.From, b.To, b.WallMs/1000, b.Calls, b.MaxFlight)
		fmt.Printf("  waiting for answers %.2f s, between calls (the client's own time) %.2f s\n", b.WaitMs/1000, b.IdleMs/1000)
		fmt.Printf("  READ: %d bytes of %d files; folder date changes seen: %d\n", b.ReadBytes, b.ReadFiles, b.DateMoves)
		fmt.Printf("  %-36s %7s %10s %8s %8s\n", "call", "count", "sum ms", "p50 us", "p99 us")
		kinds := make([]string, 0, len(b.Kinds))
		for k := range b.Kinds {
			kinds = append(kinds, k)
		}
		sort.Slice(kinds, func(i, j int) bool { return b.Kinds[kinds[i]].ClientMs > b.Kinds[kinds[j]].ClientMs })
		for _, k := range kinds {
			r := b.Kinds[k]
			fmt.Printf("  %-36s %7d %10.1f %8.0f %8.0f\n", k, r.Calls, r.ClientMs, r.P50Us, r.P99Us)
		}
		for dir, count := range b.Folders {
			fmt.Printf("  in %s: %d calls\n", dir, count)
		}
	}
	return nil
}

// null serves folders of small files from memory, through the same NFS
// protocol code as JuiceMount, with nothing behind it: no list of the volume,
// no volume, no network. The time Finder needs on it is Finder's and macOS's
// own; no change of JuiceMount can go below it.
func null(args []string) error {
	fs := flag.NewFlagSet("null", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:13049", "address the NFS client mounts")
	sizes := fs.String("files", "500,5000,50000", "one folder dN for each count")
	out := fs.String("calls", "", "also log every call to this file")
	readDelay := fs.Duration("read-delay", 0, "wait this long before each open for reading")
	_ = fs.Parse(args)

	mem := newRAMFS()
	mem.readDelay = *readDelay
	for _, s := range strings.Split(*sizes, ",") {
		var n int
		if _, err := fmt.Sscan(s, &n); err != nil {
			return fmt.Errorf("-files %q: %w", s, err)
		}
		dir := mem.newNode(mem.root, fmt.Sprintf("d%d", n), true)
		for i := 0; i < n; i++ {
			name := fmt.Sprintf("file%05d.txt", i)
			mem.newNode(dir, name, false).data = []byte(name[len(name)-9:])
		}
	}
	var handler jmnfs.Handler = mem
	serveOn := *listen
	if *out != "" {
		serveOn = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", serveOn)
	if err != nil {
		return err
	}
	srv := &jmnfs.Server{Handler: handler, Context: context.Background()}
	go func() { _ = srv.Serve(ln) }()
	var t *runningTap
	if *out != "" {
		if t, err = startTap(*listen, ln.Addr().String(), *out); err != nil {
			return err
		}
	}
	port := portOf(*listen)
	fmt.Fprintf(os.Stderr, "null server on %s, folders d%s. Mount it with JuiceMount's options, for example:\n"+
		"  mount_nfs -o port=%s,mountport=%s,hard,intr,timeo=400,retrans=2,mutejukebox,nonegnamecache,nordirplus,nolocks,locallocks,"+
		"rsize=1048576,wsize=1048576,dsize=1048576,readahead=2,acregmin=1,acregmax=3,acdirmin=1,acdirmax=2,vers=3,tcp 127.0.0.1:/ DIR\n"+
		"Stop with Ctrl-C.\n", *listen, strings.ReplaceAll(*sizes, ",", ", d"), port, port)
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	if t != nil {
		return t.close()
	}
	return nil
}
