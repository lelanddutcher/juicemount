// Command finder-open replays, against a JuiceMount NFS server, the calls that
// the macOS NFS client sends when Finder opens a folder, and says where the
// time went: in our server, in the volume behind it, and on the wire.
//
//	finder-open fill -root DIR -dir NAME -n 5000        (files on the volume)
//	finder-open open -addr HOST:PORT -export /jm-… -dir NAME -metrics URL
//	finder-open peer -addr … -export … -dir NAME -root DIR   (a teammate's changes)
//
// It is not macOS. README.md says which part of the order of calls is read from
// Apple's source and which part is a guess.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: finder-open fill|open|peer [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "fill":
		err = fill(os.Args[2:])
	case "open":
		err = open(os.Args[2:])
	case "peer":
		err = peer(os.Args[2:])
	case "settle":
		err = settle(os.Args[2:])
	case "dates":
		err = dates(os.Args[2:])
	case "tap":
		err = tap(os.Args[2:])
	case "calls":
		err = calls(os.Args[2:])
	case "null":
		err = null(os.Args[2:])
	case "replay":
		err = replay(os.Args[2:])
	case "load":
		err = load(os.Args[2:])
	case "summary":
		err = summary(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "finder-open:", err)
		os.Exit(1)
	}
}

// fill makes n clips in a folder of the volume, through a plain mount, as a
// teammate's or a camera import's files arrive. Every sidecars-th clip gets a
// "._" file, as a clip with a Finder tag has.
func fill(args []string) error {
	fs := flag.NewFlagSet("fill", flag.ExitOnError)
	writers := fs.Int("writers", 8, "files written at the same time")
	root := fs.String("root", "", "a mount of the volume")
	dir := fs.String("dir", "clips", "folder to make")
	n := fs.Int("n", 5000, "files")
	pattern := fs.String("pattern", "", "name of file i, for example file%05d.txt; default: clip names")
	size := fs.Int("size", 4096, "bytes per file")
	sidecars := fs.Int("sidecars", 100, "every n-th file gets a ._ file; 0: none")
	_ = fs.Parse(args)
	base := filepath.Join(*root, *dir)
	if err := os.MkdirAll(base, 0o777); err != nil {
		return err
	}
	body := make([]byte, *size)
	for i := range body {
		body[i] = byte(i)
	}
	work := make(chan int)
	errs := make(chan error, *writers)
	for range *writers {
		go func() {
			var err error
			for i := range work {
				if err != nil {
					continue
				}
				name := clipName(i)
				if *pattern != "" {
					name = fmt.Sprintf(*pattern, i)
				}
				if err = os.WriteFile(filepath.Join(base, name), body, 0o666); err == nil && *sidecars > 0 && i%*sidecars == 0 {
					err = os.WriteFile(filepath.Join(base, "._"+name), appleDouble(), 0o666)
				}
			}
			errs <- err
		}()
	}
	for i := 0; i < *n; i++ {
		work <- i
	}
	close(work)
	for range *writers {
		if err := <-errs; err != nil {
			return err
		}
	}
	return nil
}

func clipName(i int) string { return fmt.Sprintf("A%03dC%04d_261223_R1.mov", i/1000+1, i%10000) }

// appleDouble is a "._" file as macOS writes it for one Finder tag: the
// header, a Finder info entry with an attribute block, an empty resource fork.
func appleDouble() []byte {
	b := make([]byte, 4096)
	copy(b, []byte{0x00, 0x05, 0x16, 0x07, 0x00, 0x02, 0x00, 0x00})
	copy(b[8:], "Mac OS X        ")
	b[25] = 2                                                         // two entries
	copy(b[26:], []byte{0, 0, 0, 9, 0, 0, 0, 50, 0, 0, 0x0e, 0xb0})   // Finder info at 50, 3760 bytes
	copy(b[38:], []byte{0, 0, 0, 2, 0, 0, 0x0e, 0xe2, 0, 0, 1, 0x1e}) // resource fork at 3810, 286 bytes
	copy(b[84:], "ATTR")
	return b
}

// row is one line of the result table.
type row struct {
	Calls    int     `json:"calls"`
	ClientMs float64 `json:"client_ms"` // sent to answered, summed
	P50Us    float64 `json:"p50_us"`
	P99Us    float64 `json:"p99_us"`
}

type serverRow struct {
	Calls    int64   `json:"calls"`
	ServerMs float64 `json:"server_ms"` // inside our server, from its own /metrics
}

type result struct {
	Label      string               `json:"label"`
	Pass       string               `json:"pass"`
	Listing    string               `json:"listing"`
	Files      int                  `json:"files"`
	WallMs     float64              `json:"wall_ms"`
	Calls      map[string]row       `json:"calls"`
	Server     map[string]serverRow `json:"server,omitempty"`
	Volume     map[string]serverRow `json:"volume,omitempty"` // calls into the volume, by who asked
	MetaOps    int64                `json:"volume_meta_round_trips"`
	FolderDate int                  `json:"folder_date_changes"` // each one makes macOS forget the folder's names
	TryLater   int                  `json:"try_later"`
	Sidecars   int                  `json:"sidecars_found"`
}

type snapshot struct {
	RPCs map[string]struct {
		Count  int64   `json:"count"`
		MeanUs float64 `json:"mean_us"`
	} `json:"rpcs"`
	FUSE struct {
		BySource map[string]struct {
			Calls   int64 `json:"calls"`
			TotalNs int64 `json:"total_ns"`
		} `json:"by_source"`
	} `json:"fuse_attrib"`
	Backend *struct {
		MetaOps int64 `json:"meta_ops"`
	} `json:"backend"`
}

func scrape(url string) (*snapshot, error) {
	if url == "" {
		return nil, nil
	}
	c := http.Client{Timeout: 10 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("%s: %s", url, resp.Status)
	}
	var s snapshot
	return &s, json.NewDecoder(resp.Body).Decode(&s)
}

// folder is what the macOS client remembers of one folder between two
// openings: the handle of each name it was given, and nothing about a name
// that was "not found" (the mount has nonegnamecache).
type folder struct {
	fh      []byte
	handles map[string][]byte
	access  map[string]time.Time // when ACCESS was last answered; kept 60 s
	read    map[string]bool      // files whose first bytes macOS holds
	date    [2]uint64            // the folder's mtime and ctime as last seen
	seen    bool
}

// opening sends the calls of one opening of the folder. The order follows
// xnu's readdirattr (bsd/vfs/vfs_attrlist.c), which serves getattrlistbulk on
// an NFS mount: list the folder, then for each name in turn look it up and
// read its attributes, of which the Finder information and the resource fork
// size each cost one lookup of "._NAME" (default_getxattr, vfs_xattr.c).
func (n *conn) opening(f *folder, plus bool, dsize uint32, readHeads bool, res *result) error {
	checkDate := func(at attr) {
		if !at.present {
			return
		}
		d := [2]uint64{at.mtime, at.ctime}
		if f.seen && d != f.date {
			// nfs_getattr_internal: cache_purge of the folder. Every name in
			// it must be looked up again.
			res.FolderDate++
			f.handles = map[string][]byte{}
		}
		f.date, f.seen = d, true
	}
	at, err := n.access(f.fh) // opening the folder: may this user list it?
	if err != nil {
		return err
	}
	checkDate(at)
	ents, _, err := n.readdir(f.fh, plus, dsize)
	if err != nil {
		return err
	}
	res.Files = len(ents)
	lastDir := time.Now()
	for _, e := range ents {
		// The folder's attributes are good for acdirmin (1 s); after that the
		// next lookup in it asks for them first (nfs_vnop_lookup).
		if time.Since(lastDir) >= time.Second {
			at, err := n.getattr(f.fh)
			if err != nil {
				return err
			}
			checkDate(at)
			lastDir = time.Now()
		}
		fh := f.handles[e.name]
		switch {
		case fh == nil && plus && e.fh != nil:
			fh = e.fh // READDIRPLUS gave the handle and the attributes
			f.handles[e.name] = fh
		case fh == nil:
			if fh, _, err = n.lookup(f.fh, e.name, ""); err != nil {
				return err
			}
			if fh == nil {
				continue // gone since the listing
			}
			f.handles[e.name] = fh
		default:
			// A known name: its attributes are older than acregmax (3 s) by the
			// second opening, so the client asks for them again.
			if _, err := n.getattr(fh); err != nil && !errors.Is(err, status(70)) {
				return err
			}
		}
		if time.Since(f.access[e.name]) > 60*time.Second {
			if _, err := n.access(fh); err != nil {
				return err
			}
			f.access[e.name] = time.Now()
		}
		if readHeads && !f.read[e.name] {
			// A GUESS, to be settled by a record from a Mac: Finder reads the
			// start of each file once. macOS keeps the bytes afterwards.
			if _, err := n.read(fh, 32<<10); err != nil {
				return err
			}
			f.read[e.name] = true
		}
		if strings.HasPrefix(e.name, "._") {
			continue // the kernel refuses extended attributes of a "._" file
		}
		// Finder information, then the resource fork size.
		for range 2 {
			side, sat, err := n.lookup(f.fh, "._"+e.name, "")
			if err != nil {
				return err
			}
			if side == nil {
				continue
			}
			// It exists: the kernel opens it and reads its header.
			res.Sidecars++
			if _, err := n.access(side); err != nil {
				return err
			}
			if _, err := n.read(side, uint32(min(sat.size, 64<<10))); err != nil {
				return err
			}
			break // the second question is answered from the file just read
		}
	}
	return nil
}

func open(args []string) error {
	fs := flag.NewFlagSet("open", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:2049", "NFS server")
	export := fs.String("export", "", "export path")
	dir := fs.String("dir", "clips", "folder to open")
	listing := fs.String("listing", "readdir", "readdir (mount option nordirplus) or readdirplus")
	metrics := fs.String("metrics", "", "the server's /metrics URL")
	label := fs.String("label", "", "name of this run")
	gap := fs.Duration("gap", 5*time.Second, "pause before the second opening")
	dsize := fs.Uint("dsize", 1<<20, "READDIR reply size asked for")
	remount := fs.Bool("remount", false, "a third opening over a new connection, with nothing remembered")
	heads := fs.Bool("read-heads", false, "also read the first bytes of each file once (a guess about Finder)")
	_ = fs.Parse(args)

	n, err := dial(*addr, *export)
	if err != nil {
		return err
	}
	f := &folder{handles: map[string][]byte{}, access: map[string]time.Time{}, read: map[string]bool{}}
	if f.fh, err = n.walk(strings.Split(strings.Trim(*dir, "/"), "/")); err != nil {
		return err
	}
	passes := []string{"first", "second"}
	if *remount {
		passes = append(passes, "first after a new mount")
	}
	for _, pass := range passes {
		switch pass {
		case "second":
			time.Sleep(*gap)
		case "first after a new mount":
			// macOS has forgotten everything, the server and the volume's
			// cache have not: the Mac baseline of 2026-12-22 was taken so.
			time.Sleep(*gap)
			if n, err = dial(*addr, *export); err != nil {
				return err
			}
			fh := f.fh
			f = &folder{fh: fh, handles: map[string][]byte{}, access: map[string]time.Time{}, read: map[string]bool{}}
		}
		n.reset()
		res := &result{Label: *label, Pass: pass, Listing: *listing, Calls: map[string]row{}}
		before, err := scrape(*metrics)
		if err != nil {
			return err
		}
		start := time.Now()
		if err := n.opening(f, *listing == "readdirplus", uint32(*dsize), *heads, res); err != nil {
			return fmt.Errorf("%s opening: %w", pass, err)
		}
		res.WallMs = ms(time.Since(start))
		after, err := scrape(*metrics)
		if err != nil {
			return err
		}
		fillResult(res, n, before, after)
		out, _ := json.Marshal(res)
		fmt.Println(string(out))
		printTable(res)
	}
	return nil
}

// fillResult adds the client's timings and the server's own counters.
func fillResult(res *result, n *conn, before, after *snapshot) {
	res.TryLater = n.retries
	for kind, t := range n.times {
		res.Calls[kind] = row{len(t.samples), ms(t.total), us(t.percentile(0.5)), us(t.percentile(0.99))}
	}
	if before == nil || after == nil {
		return
	}
	res.Server, res.Volume = map[string]serverRow{}, map[string]serverRow{}
	for name, a := range after.RPCs {
		b := before.RPCs[name]
		if a.Count > b.Count {
			res.Server[name] = serverRow{a.Count - b.Count, (float64(a.Count)*a.MeanUs - float64(b.Count)*b.MeanUs) / 1000}
		}
	}
	for src, a := range after.FUSE.BySource {
		b := before.FUSE.BySource[src]
		if a.Calls > b.Calls {
			res.Volume[src] = serverRow{a.Calls - b.Calls, float64(a.TotalNs-b.TotalNs) / 1e6}
		}
	}
	if after.Backend != nil && before.Backend != nil {
		res.MetaOps = after.Backend.MetaOps - before.Backend.MetaOps
	}
}

func printTable(res *result) {
	w := os.Stderr
	fmt.Fprintf(w, "\n%s opening, %s, %d names: %.0f ms; folder date changed %d times; try later %d\n",
		res.Pass, res.Listing, res.Files, res.WallMs, res.FolderDate, res.TryLater)
	fmt.Fprintf(w, "  %-36s %7s %10s %8s %8s\n", "call", "count", "client ms", "p50 us", "p99 us")
	kinds := make([]string, 0, len(res.Calls))
	for k := range res.Calls {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	for _, k := range kinds {
		r := res.Calls[k]
		fmt.Fprintf(w, "  %-36s %7d %10.1f %8.0f %8.0f\n", k, r.Calls, r.ClientMs, r.P50Us, r.P99Us)
	}
	var server float64
	for _, k := range sortedKeys(res.Server) {
		fmt.Fprintf(w, "  server %-15s %7d %10.1f\n", k, res.Server[k].Calls, res.Server[k].ServerMs)
		server += res.Server[k].ServerMs
	}
	for _, k := range sortedKeys(res.Volume) {
		fmt.Fprintf(w, "  volume %-15s %7d %10.1f\n", k, res.Volume[k].Calls, res.Volume[k].ServerMs)
	}
	if res.Server != nil {
		fmt.Fprintf(w, "  in our server %.0f ms, wire and client %.0f ms, volume metadata round trips %d\n",
			server, res.WallMs-server, res.MetaOps)
	}
}

func sortedKeys(m map[string]serverRow) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
func us(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1000 }

// settle waits until the server has applied the volume's change feed: its
// count of applied events stands still for three seconds. It does not ask the
// NFS server about any folder, so the opening after it is a first one.
func settle(args []string) error {
	fs := flag.NewFlagSet("settle", flag.ExitOnError)
	metrics := fs.String("metrics", "", "the server's /metrics URL")
	limit := fs.Duration("limit", 5*time.Minute, "give up after")
	_ = fs.Parse(args)
	type feed struct {
		Keyspace *struct {
			EventsApplied int64 `json:"events_applied"`
		} `json:"keyspace"`
	}
	read := func() (int64, error) {
		resp, err := http.Get(*metrics)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		var f feed
		if err := json.NewDecoder(resp.Body).Decode(&f); err != nil || f.Keyspace == nil {
			return 0, fmt.Errorf("no keyspace count in %s: %v", *metrics, err)
		}
		return f.Keyspace.EventsApplied, nil
	}
	last, since := int64(-1), time.Now()
	for end := time.Now().Add(*limit); time.Now().Before(end); time.Sleep(250 * time.Millisecond) {
		n, err := read()
		if err != nil {
			return err
		}
		if n != last {
			last, since = n, time.Now()
		} else if time.Since(since) >= 3*time.Second {
			return nil
		}
	}
	return errors.New("the change feed did not come to rest")
}

// dates saves one small file into the folder, as Finder saves ".DS_Store" when
// it first shows a folder, and then watches the folder's dates. Each change
// that the macOS client sees makes it forget every name of the folder
// (nfs_getattr_internal: cache_purge), and tells Finder that the folder changed.
func dates(args []string) error {
	fs := flag.NewFlagSet("dates", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:2049", "NFS server")
	export := fs.String("export", "", "export path")
	dir := fs.String("dir", "clips", "folder")
	name := fs.String("name", ".DS_Store", "file to save; empty: only watch")
	watch := fs.Duration("watch", 30*time.Second, "how long to watch")
	_ = fs.Parse(args)
	n, err := dial(*addr, *export)
	if err != nil {
		return err
	}
	fh, err := n.walk(strings.Split(strings.Trim(*dir, "/"), "/"))
	if err != nil {
		return err
	}
	at, err := n.getattr(fh)
	if err != nil {
		return err
	}
	last := [2]uint64{at.mtime, at.ctime}
	start := time.Now()
	if *name != "" {
		if err := n.save(fh, *name, make([]byte, 6148)); err != nil {
			return fmt.Errorf("save %s: %w", *name, err)
		}
	}
	var changes []float64
	for time.Since(start) < *watch {
		at, err := n.getattr(fh)
		if err != nil {
			return err
		}
		if d := [2]uint64{at.mtime, at.ctime}; d != last {
			last = d
			changes = append(changes, float64(time.Since(start).Milliseconds())/1000)
		}
		time.Sleep(20 * time.Millisecond)
	}
	out, _ := json.Marshal(map[string]any{"label": "dates", "saved": *name, "folder_date_changes_at_s": changes})
	fmt.Println(string(out))
	return nil
}
