//go:build linux

package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// A TEAMMATE WHO SAVES AT THE WORST MOMENT.
//
// When the link of a Mac is back, its app gives files on the server other names, or
// deletes them. For a moment such a file has a name in between. The peer runs in the
// client of the other arm, whose link is never cut. It lists the folder all the time,
// and when it sees such a name it saves a new file at the former one at once. With the
// first one it also saves the files that the programs of the Mac have saved.
//
// The two talk through the volume, in the folder peer: the case writes N.ask, and the
// peer answers with N.does when N.stop is there.

const peerDir = mate + "/peer"

type peerAsk struct {
	Dir  string   `json:"dir"`
	Most int      `json:"most"` // files with such a name in this round
	Also []string `json:"also"` // saved together with the first one
}

type peerDid struct {
	Saved map[string]string `json:"saved"` // name -> sum of the peer's newest file there
	Over  []string          `json:"over"`  // the files that it saved over
}

// formerName reads a name in between (nfs/aside_names.go).
func formerName(name string) (was string, ok bool) {
	if rest, is := strings.CutPrefix(name, ".juicemount-moving-"); is {
		if parts := strings.SplitN(rest, "-", 4); len(parts) == 4 {
			return parts[3], true
		}
	} else if rest, is := strings.CutPrefix(name, ".nfs."); is {
		if _, tail, _ := strings.Cut(rest, "."); len(tail) > 32 {
			b, err := hex.DecodeString(tail[32:])
			return string(b), err == nil
		}
	}
	return "", false
}

func runPeer(args []string) error {
	fs := flag.NewFlagSet("peer", flag.ExitOnError)
	rounds := fs.Int("rounds", 5, "how many rounds")
	_ = fs.Parse(args)
	if err := os.MkdirAll(peerDir, 0o755); err != nil {
		return err
	}
	for n := 1; n <= *rounds; n++ {
		var ask peerAsk
		if err := peerRead(n, "ask", &ask, 10*time.Minute); err != nil {
			return err
		}
		does := peerDid{Saved: map[string]string{}}
		seen := map[string]bool{}
		dir := filepath.Join(mate, ask.Dir)
		var mu sync.Mutex
		var all sync.WaitGroup
		var failed error
		save := func(name, why string, body []byte) { // beside the looks, which must not stop
			all.Go(func() {
				at := filepath.Join(dir, name)
				err := writeSynced(at+".tmp", body)
				there, _, none := sumFile(at)
				err = errors.Join(err, os.Rename(at+".tmp", at))
				mu.Lock()
				defer mu.Unlock()
				if none == nil {
					does.Over = append(does.Over, there)
				}
				does.Saved[name] = sum(body)
				failed = errors.Join(failed, err)
				fmt.Fprintf(os.Stderr, "%s round %d: saw %s, saved %s\n", time.Now().UTC().Format("15:04:05.000"), n, why, name)
			})
		}
		for saves, looks := 0, 0; ; looks++ {
			if looks%200 == 0 {
				if _, err := os.Stat(peerFile(n, "stop")); err == nil {
					break
				}
			}
			d, err := os.Open(dir)
			if err != nil {
				return err
			}
			names, _ := d.Readdirnames(-1) // the next look tells more
			_ = d.Close()
			for _, name := range names {
				was, between := formerName(name)
				if !between || seen[was] || strings.HasPrefix(was, "._") || saves >= ask.Most {
					continue
				}
				seen[was] = true
				save(was, name, content(uint64(700_000+1000*n+saves), 40_000+saves))
				for i, more := range ask.Also {
					if saves == 0 && !seen[more] {
						seen[more] = true
						save(more, name, content(uint64(700_100+1000*n+i), 41_000+i))
					}
				}
				saves++
			}
		}
		all.Wait()
		if failed != nil {
			return failed
		}
		if err := peerWrite(n, "does", does); err != nil {
			return err
		}
	}
	return nil
}

func peerFile(n int, what string) string {
	return filepath.Join(peerDir, fmt.Sprintf("%d.%s", n, what))
}

func peerWrite(n int, what string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	p := peerFile(n, what)
	return errors.Join(os.WriteFile(p+".new", b, 0o644), os.Rename(p+".new", p))
}

func peerRead(n int, what string, v any, limit time.Duration) error {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		if b, err := os.ReadFile(peerFile(n, what)); err == nil {
			return json.Unmarshal(b, v)
		}
	}
	return fmt.Errorf("no answer in %s", peerFile(n, what))
}

// peerRound compares the server with what both have saved: the peer's newest file is
// under its name, each file of want is there under its name or as a conflict copy, and
// no file has a name in between.
func (l *lab) peerRound(n int, want map[string][]byte) (lost []string, saved int) {
	var does peerDid
	must(errors.Join(peerWrite(n, "stop", true), peerRead(n, "does", &does, time.Minute)), "the peer")
	entries, err := os.ReadDir(filepath.Join(mate, l.dir))
	must(err, "the server's folder")
	at := map[string]string{} // name -> sum
	sums := map[string]bool{}
	for _, s := range does.Over {
		sums[s] = true // the peer saw this one, and saved over it
	}
	for _, e := range entries {
		got, _, err := sumFile(filepath.Join(mate, l.dir, e.Name()))
		if err != nil {
			lost = append(lost, e.Name()+": "+errText(err))
		}
		at[e.Name()], sums[got] = got, true
		if _, between := formerName(e.Name()); between {
			lost = append(lost, e.Name()+" has a technical name")
		}
	}
	for name, s := range does.Saved {
		if at[name] != s {
			lost = append(lost, "the teammate's "+name)
		}
	}
	for name, body := range want {
		if !sums[sum(body)] {
			lost = append(lost, "the own "+name)
		}
	}
	return lost, len(does.Saved)
}
