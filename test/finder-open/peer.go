package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// load keeps a server busy while openings are timed: it reads one large file
// over and over through the server, and a teammate makes and deletes files in
// another folder, so that the change feed is never quiet.
func load(args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:2049", "NFS server")
	export := fs.String("export", "", "export path")
	root := fs.String("root", "", "the teammate's mount of the volume")
	_ = fs.Parse(args)
	dir := filepath.Join(*root, "load")
	if err := os.MkdirAll(filepath.Join(dir, "churn"), 0o777); err != nil {
		return err
	}
	big := filepath.Join(dir, "big.bin")
	if _, err := os.Stat(big); err != nil {
		if err := os.WriteFile(big, bytes.Repeat([]byte("juicemount "), 64<<20/11), 0o666); err != nil {
			return err
		}
	}
	go func() {
		for i := 0; ; i++ {
			p := filepath.Join(dir, "churn", fmt.Sprintf("f%d", i%200))
			_ = os.WriteFile(p, []byte("x"), 0o666)
			time.Sleep(10 * time.Millisecond)
			_ = os.Remove(p)
			time.Sleep(10 * time.Millisecond)
		}
	}()
	n, err := dial(*addr, *export)
	if err != nil {
		return err
	}
	var fh []byte
	for end := time.Now().Add(time.Minute); fh == nil; time.Sleep(100 * time.Millisecond) {
		if d, _, _ := n.lookup(n.root, "load", "enter"); d != nil {
			fh, _, _ = n.lookup(d, "big.bin", "enter")
		}
		if time.Now().After(end) {
			return fmt.Errorf("the server never showed load/big.bin")
		}
	}
	for off := uint64(0); ; off = (off + 1<<20) % (64 << 20) {
		var a xdrw
		a.opaque(fh)
		a.u64(off)
		a.u32(1 << 20)
		if _, _, err := n.nfs(procRead, "", a.b); err != nil {
			return err
		}
	}
}

// peer measures for how long the server shows something wrong after a
// teammate changed a file of a folder that a client is walking. Each round
// uses its own files. The client reads the first files of the round, as Finder
// does when it shows the folder; the teammate then changes a file a few names
// further on, which the client has not read yet, and the client asks about
// that file until the answer is right.
func peer(args []string) error {
	fs := flag.NewFlagSet("peer", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:2049", "NFS server")
	export := fs.String("export", "", "export path")
	dir := fs.String("dir", "peer", "folder made by fill -pattern 'file%05d.txt' with at least 25 files per round")
	root := fs.String("root", "", "the teammate's mount of the volume")
	rounds := fs.Int("rounds", 20, "rounds per kind of change")
	label := fs.String("label", "", "name of this run")
	_ = fs.Parse(args)

	n, err := dial(*addr, *export)
	if err != nil {
		return err
	}
	dfh, err := n.walk(strings.Split(strings.Trim(*dir, "/"), "/"))
	if err != nil {
		return err
	}
	name := func(i int) string { return fmt.Sprintf("file%05d.txt", i) }
	theirs := func(s string) string { return filepath.Join(*root, *dir, s) }
	readAll := func(fh []byte) string {
		b, err := n.read(fh, 64<<10)
		if err != nil {
			return "error: " + err.Error()
		}
		return string(b)
	}
	// until asks every 2 ms until right() or 20 s have passed.
	until := func(right func() bool) float64 {
		start := time.Now()
		for !right() {
			if time.Since(start) > 20*time.Second {
				return -1
			}
			time.Sleep(2 * time.Millisecond)
		}
		return ms(time.Since(start))
	}
	kinds := []struct {
		name   string
		change func(target string) (right func() bool, err error)
	}{
		{"an ordinary file is changed in place", func(target string) (func() bool, error) {
			fh, _, err := n.lookup(dfh, target, "")
			if err != nil || fh == nil {
				return nil, fmt.Errorf("lookup %s: %v", target, err)
			}
			f, err := os.OpenFile(theirs(target), os.O_WRONLY, 0)
			if err != nil {
				return nil, err
			}
			if _, err := f.WriteAt([]byte("CHANGED!!"), 0); err != nil {
				return nil, err
			}
			return func() bool { return readAll(fh) == "CHANGED!!" }, f.Close()
		}},
		{"an ordinary file is replaced (save by rename)", func(target string) (func() bool, error) {
			tmp := theirs("tmp-" + target)
			if err := os.WriteFile(tmp, []byte("REPLACED by a save"), 0o666); err != nil {
				return nil, err
			}
			return func() bool {
				fh, _, err := n.lookup(dfh, target, "")
				return err == nil && fh != nil && readAll(fh) == "REPLACED by a save"
			}, os.Rename(tmp, theirs(target))
		}},
		{"an ordinary file is removed", func(target string) (func() bool, error) {
			return func() bool { fh, _, err := n.lookup(dfh, target, ""); return err == nil && fh == nil }, os.Remove(theirs(target))
		}},
		{"an ordinary file is made", func(target string) (func() bool, error) {
			made := "new-" + target
			return func() bool { fh, _, err := n.lookup(dfh, made, ""); return err == nil && fh != nil },
				os.WriteFile(theirs(made), []byte("new"), 0o666)
		}},
		{`a "._" file is made, changed and removed`, nil},
	}
	type sample struct {
		Label string    `json:"label"`
		Kind  string    `json:"peer_change"`
		Ms    []float64 `json:"wrong_for_ms"`
		Never int       `json:"never_right"`
	}
	const perRound = 25
	next := 0
	report := func(s sample) {
		out, _ := json.Marshal(s)
		fmt.Println(string(out))
		sort.Float64s(s.Ms)
		if len(s.Ms) > 0 {
			fmt.Fprintf(os.Stderr, "%-48s n=%d  median %.0f ms  max %.0f ms  never right: %d\n", s.Kind, len(s.Ms), s.Ms[len(s.Ms)/2], s.Ms[len(s.Ms)-1], s.Never)
		} else {
			fmt.Fprintf(os.Stderr, "%-48s never right: %d\n", s.Kind, s.Never)
		}
	}
	add := func(s *sample, w float64) {
		if w < 0 {
			s.Never++
		} else {
			s.Ms = append(s.Ms, w)
		}
	}
	failed := false
	for _, k := range kinds {
		s := sample{Label: *label, Kind: k.name}
		// The three steps of a "._" file, each with its own line.
		steps := []sample{{Label: *label, Kind: `a "._" file is made`}, {Label: *label, Kind: `a "._" file is changed`}, {Label: *label, Kind: `a "._" file is removed`}}
		for r := 0; r < *rounds; r++ {
			base := next
			next += perRound
			// The client walks: lookup and read the first files of the round.
			for i := base; i < base+6; i++ {
				fh, _, err := n.lookup(dfh, name(i), "")
				if err != nil || fh == nil {
					return fmt.Errorf("lookup %s: %v (fill the folder with at least %d files)", name(i), err, len(kinds)*(*rounds)*perRound)
				}
				readAll(fh)
				n.lookup(dfh, "._"+name(i), "")
			}
			time.Sleep(40 * time.Millisecond) // the server may open the next files now
			target := name(base + 9)
			if k.change != nil {
				right, err := k.change(target)
				if err != nil {
					return err
				}
				add(&s, until(right))
			} else {
				side := "._" + target
				see := func(want string) func() bool {
					return func() bool {
						fh, _, err := n.lookup(dfh, side, "")
						if want == "" {
							return err == nil && fh == nil
						}
						return err == nil && fh != nil && readAll(fh) == want
					}
				}
				for i, body := range []string{"tag one", "tag two, longer", ""} {
					var err error
					if body == "" {
						err = os.Remove(theirs(side))
					} else {
						err = os.WriteFile(theirs(side), []byte(body), 0o666)
					}
					if err != nil {
						return err
					}
					add(&steps[i], until(see(body)))
				}
			}
			time.Sleep(600 * time.Millisecond) // the walk ends
		}
		if k.change != nil {
			steps = []sample{s}
		}
		for _, s := range steps {
			report(s)
			failed = failed || s.Never > 0
		}
	}
	if failed {
		return fmt.Errorf("a change was never seen within 20 s")
	}
	return nil
}

// summary prints the medians of a results file: one line per case and pass.
func summary(args []string) error {
	fs := flag.NewFlagSet("summary", flag.ExitOnError)
	in := fs.String("in", "", "results.jsonl; default: standard input")
	_ = fs.Parse(args)
	f := os.Stdin
	if *in != "" {
		var err error
		if f, err = os.Open(*in); err != nil {
			return err
		}
		defer f.Close()
	}
	type group struct {
		wall, server, read, volume []float64
		calls                      int
	}
	groups := map[string]*group{}
	var order []string
	var peers []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		var r struct {
			result
			Kind string    `json:"peer_change"`
			Ms   []float64 `json:"wrong_for_ms"`
			Nev  int       `json:"never_right"`
		}
		if json.Unmarshal(sc.Bytes(), &r) != nil {
			continue
		}
		if r.Kind != "" {
			sort.Float64s(r.Ms)
			if len(r.Ms) > 0 {
				peers = append(peers, fmt.Sprintf("| %s | %s | %d | %.0f | %.0f | %d |", r.Label, r.Kind, len(r.Ms), r.Ms[len(r.Ms)/2], r.Ms[len(r.Ms)-1], r.Nev))
			}
			continue
		}
		if r.Pass == "" {
			continue
		}
		key := r.Label + " | " + r.Pass
		g := groups[key]
		if g == nil {
			g = &group{}
			groups[key] = g
			order = append(order, key)
		}
		var server, volume float64
		calls := 0
		for _, s := range r.Server {
			server += s.ServerMs
		}
		for _, v := range r.Volume {
			volume += v.ServerMs
		}
		for _, c := range r.Calls {
			calls += c.Calls
		}
		g.wall, g.server, g.volume, g.calls = append(g.wall, r.WallMs), append(g.server, server), append(g.volume, volume), calls
		g.read = append(g.read, r.Calls["READ"].ClientMs)
	}
	med := func(v []float64) float64 { sort.Float64s(v); return v[len(v)/2] }
	fmt.Println("| case | opening | n | calls | median s | min s | max s | in our server s | in the volume s | READ s |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|")
	for _, key := range order {
		g := groups[key]
		m := med(g.wall)
		fmt.Printf("| %s | %d | %d | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f |\n", key, len(g.wall), g.calls,
			m/1000, g.wall[0]/1000, g.wall[len(g.wall)-1]/1000, med(g.server)/1000, med(g.volume)/1000, med(g.read)/1000)
	}
	if len(peers) > 0 {
		fmt.Println("\n| case | a teammate's change | n | wrong for, median ms | max ms | never right |")
		fmt.Println("|---|---|---|---|---|---|")
		for _, p := range peers {
			fmt.Println(p)
		}
	}
	return sc.Err()
}
