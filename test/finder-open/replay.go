package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"strings"
	"time"
)

// replay sends the calls of a tap's log, in their order and one at a time, to
// another server: the same questions, asked of a server on Linux. Calls that
// change something are left out and counted.
func replay(args []string) error {
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	in := fs.String("in", "calls.jsonl", "a tap's log")
	from := fs.Float64("from", 0, "start of the part to replay, seconds in the log")
	to := fs.Float64("to", 1e18, "its end")
	addr := fs.String("addr", "127.0.0.1:2049", "NFS server")
	export := fs.String("export", "", "export path")
	rename := fs.String("map", "", "OLD=NEW: a folder of the log has another name on this server")
	metrics := fs.String("metrics", "", "the server's /metrics URL")
	label := fs.String("label", "replay", "name of this run")
	_ = fs.Parse(args)

	all, err := readCalls(*in)
	if err != nil {
		return err
	}
	old, renamed, _ := strings.Cut(*rename, "=")
	here := func(p string) string {
		if old != "" && (p == old || strings.HasPrefix(p, old+"/")) {
			return renamed + p[len(old):]
		}
		return p
	}
	n, err := dial(*addr, *export)
	if err != nil {
		return err
	}
	handles := map[string][]byte{".": n.root}
	type listing struct {
		cookie uint64
		verf   []byte
	}
	listings := map[string]*listing{}
	// handle returns the handle of a path, with lookups that are not timed
	// when the log's own lookups have not given it yet.
	var handle func(p string) ([]byte, error)
	handle = func(p string) ([]byte, error) {
		if fh, ok := handles[p]; ok {
			return fh, nil
		}
		dir, name := ".", p
		if i := strings.LastIndex(p, "/"); i >= 0 {
			dir, name = p[:i], p[i+1:]
		}
		dfh, err := handle(dir)
		if err != nil || dfh == nil {
			return nil, err
		}
		fh, _, err := n.lookup(dfh, name, "(not in the log)")
		if err == nil {
			handles[p] = fh
		}
		return fh, err
	}
	res := &result{Label: *label, Pass: "replay", Calls: map[string]row{}}
	skipped := map[string]int{}
	var part []call
	for _, c := range all {
		if c.T >= *from && c.T < *to {
			part = append(part, c)
		}
	}
	// Resolve every handle first, so that the timed part holds only the log's calls.
	for _, c := range part {
		if c.Path != "?" && !strings.HasPrefix(c.Proc, "MOUNT") {
			if _, err := handle(here(c.Path)); err != nil {
				return fmt.Errorf("%s: %w", c.Path, err)
			}
		}
	}
	n.reset()
	before, err := scrape(*metrics)
	if err != nil {
		return err
	}
	start := time.Now()
	for _, c := range part {
		p := here(c.Path)
		fh := handles[p]
		if fh == nil || c.Path == "?" {
			skipped[c.Proc+" of an unknown file"]++
			continue
		}
		kind := kindOf(c)
		var a xdrw
		a.opaque(fh)
		switch c.Proc {
		case "GETATTR":
			_, _, err = n.nfs(procGetattr, kind, a.b)
		case "ACCESS":
			a.u32(0x3f)
			_, _, err = n.nfs(procAccess, kind, a.b)
		case "LOOKUP":
			var got []byte
			if got, _, err = n.lookup(fh, c.Name, kind); err == nil && got != nil {
				handles[child(p, c.Name)] = got
			}
			if err == nil && (got == nil) != (c.Status == nfsNoEnt) {
				skipped["LOOKUP with another answer than in the log"]++
			}
		case "READ":
			a.u64(c.Off)
			a.u32(c.Count)
			_, _, err = n.nfs(procRead, kind, a.b)
		case "READDIR", "READDIRPLUS":
			l := listings[p]
			if l == nil || c.Off == 0 {
				l = &listing{verf: make([]byte, 8)}
				listings[p] = l
			}
			a.u64(l.cookie)
			a.b = append(a.b, l.verf...)
			proc := uint32(procReaddir)
			if c.Proc == "READDIRPLUS" {
				proc = procReaddirplus
				a.u32(1 << 20)
			}
			a.u32(1 << 20)
			var r *xdrr
			var st status
			if r, st, err = n.nfs(proc, kind, a.b); err == nil && st == nfsOK {
				r.postOp()
				l.verf = append([]byte(nil), r.bytes(8)...)
				for r.u32() == 1 && r.err == nil {
					r.u64()
					name := r.str()
					l.cookie = r.u64()
					if proc == procReaddirplus {
						r.postOp()
						if r.u32() == 1 {
							handles[child(p, name)] = r.opaque()
						}
					}
				}
			}
		case "FSSTAT":
			_, _, err = n.nfs(18, kind, a.b)
		case "FSINFO":
			_, _, err = n.nfs(procFSInfo, kind, a.b)
		case "PATHCONF":
			_, _, err = n.nfs(20, kind, a.b)
		default:
			skipped[c.Proc]++
		}
		if err != nil {
			return fmt.Errorf("%s %s %s: %w", c.Proc, c.Path, c.Name, err)
		}
	}
	res.WallMs = ms(time.Since(start))
	after, err := scrape(*metrics)
	if err != nil {
		return err
	}
	fillResult(res, n, before, after)
	out, _ := json.Marshal(struct {
		*result
		Skipped map[string]int `json:"left_out,omitempty"`
	}{res, skipped})
	fmt.Println(string(out))
	printTable(res)
	return nil
}
