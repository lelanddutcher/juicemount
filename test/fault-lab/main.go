// fault-lab breaks one file at each step of a save, an upload, a rename and a
// replace, relaunches the app and reports what the user is left with.
//
//	go run ./test/fault-lab                 every fault, 4 slow flushes, 40 mid-upload kills
//	go run ./test/fault-lab -only rename    scenarios whose name contains "rename"
//	go run ./test/fault-lab -gate           exit 1 when one file stops a launch or bytes are lost
//
// It needs Linux or macOS and no other service: a plain folder stands for the
// NAS mount and a Go NFS client stands for the Mac. See README.md.
package main

import (
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/willscott/go-nfs-client/nfs/rpc"
)

func main() {
	if raw := os.Getenv("FAULT_LAB_APP"); raw != "" {
		os.Exit(runApp(raw))
	}
	// The client library sends a request again after this time, under the same
	// number. When both answers then arrive together it never reads another one
	// (rpc.Client.receive). macOS waits 40 s on this mount.
	rpc.DefaultReadTimeout = 2 * time.Minute
	only := flag.String("only", "", "run scenarios whose name contains this text")
	kills := flag.Int("kills", 20, "mid-upload kills, of new files and again of overwritten files")
	stalls := flag.Int("stalls", 2, "slow flushes of 5 s, and again of 15 s, during two saves")
	workers := flag.Int("workers", 4, "scenarios at once")
	keep := flag.String("keep", "", "keep each scenario's files in this folder")
	gate := flag.Bool("gate", false, "exit 1 on a refused launch, lost bytes, an unlisted held file or a save that must recover and did not")
	flag.Parse()

	base := *keep
	if base == "" {
		var err error
		if base, err = os.MkdirTemp("", "fault-lab-"); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
	all := scenarios()
	if straceMissing() {
		fmt.Fprintln(os.Stderr, "strace is not installed: no slow flushes")
		*stalls = 0
	}
	if *stalls > 0 {
		all = append(all, stuckUpload())
	}
	for i := 1; i <= *stalls; i++ {
		all = append(all, slowFlush(i, 5*time.Second), slowFlush(i, 15*time.Second))
	}
	var list []scenario
	for _, s := range all {
		if strings.Contains(s.name, *only) {
			list = append(list, s)
		}
	}
	singles := len(list)
	for i := 1; i <= *kills && strings.Contains("mid-upload kill", *only); i++ {
		list = append(list, midUpload(i), midOverwrite(i))
	}
	start := time.Now()
	results := make([]result, len(list))
	var wg sync.WaitGroup
	slots := make(chan struct{}, *workers)
	for i, s := range list {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer func() { <-slots; wg.Done() }()
			results[i] = runScenario(filepath.Join(base, fmt.Sprintf("%02d", i)), s)
		}()
	}
	wg.Wait()

	fmt.Println("| Fault | Launch refused | Bytes safe | File reads right | Recovers alone | Listed as held, with reason |")
	fmt.Println("|---|---|---|---|---|---|")
	refused, lost, unlisted, stuck, broken, resumed, killRefused := 0, 0, 0, 0, 0, 0, 0
	overwritten, falseConflicts := 0, 0
	for i, r := range results {
		if i < singles || r.Setup != nil || !r.Alone {
			fmt.Println(r.row())
		}
		switch {
		case r.Setup != nil:
			broken++
			continue
		case r.Planned:
			if r.Refused == "" {
				broken++
			}
			continue
		}
		if r.Refused != "" || r.RefusedAfterSettle {
			refused++
			if i >= singles {
				killRefused++
			}
		} else if r.Unlisted {
			unlisted++
		} else if !r.Bystander {
			broken++
		}
		if !r.Safe && !r.NothingToKeep {
			lost++
		}
		if r.Overwritten {
			overwritten++
		}
		if r.FalseConflict {
			falseConflicts++
		}
		if r.MustRecover && !r.Alone {
			stuck++
		}
		if i >= singles && r.Alone {
			resumed++
		}
	}
	fmt.Printf("\nScenarios: %d. Refused launches: %d. Lost bytes: %d. Held but not listed: %d. Should recover alone and did not: %d. Lab errors: %d.\n",
		singles, refused-killRefused, lost, unlisted, stuck, broken)
	fmt.Printf("Another client's file overwritten: %d. False conflict copies: %d.\n", overwritten, falseConflicts)
	if n := len(list) - singles; n > 0 {
		fmt.Printf("Mid-upload kills that landed alone with equal bytes: %d of %d (refused launches: %d).\n", resumed, n, killRefused)
	}
	fmt.Printf("Time: %.0f s.\n", time.Since(start).Seconds())
	if *keep == "" {
		_ = os.RemoveAll(base) // before a failing gate ends the process
	}
	if *gate && refused+lost+unlisted+stuck+broken+overwritten+falseConflicts > 0 {
		os.Exit(1)
	}
}

func runScenario(dir string, s scenario) result {
	for again := 1; ; again++ {
		// A busy machine can finish an upload before the lab kills it.
		if r := runOnce(fmt.Sprintf("%s-%d", dir, again), s); !errors.Is(r.Setup, errTooLate) || again == 5 {
			return r
		}
	}
}

func runOnce(dir string, s scenario) result {
	l := &lab{dir: dir}
	defer l.kill()
	if err := os.MkdirAll(l.path("nas"), 0o755); err != nil {
		return result{Step: s.name, Setup: err}
	}
	if err := os.WriteFile(l.path("nas", bystander), bystanderBody, 0o644); err != nil {
		return result{Step: s.name, Setup: err}
	}
	if err := s.run(l); err != nil {
		return result{Step: s.name, Setup: err}
	}
	return l.judge(s)
}

func countRows(db, state string) (n int, err error) {
	c, err := sql.Open("sqlite", db+"?_pragma=busy_timeout(10000)")
	if err != nil {
		return 0, err
	}
	defer c.Close()
	err = c.QueryRow(`SELECT count(*) FROM spool_entries WHERE drain_state=?`, state).Scan(&n)
	return n, err
}

func identityOf(p string) string {
	var st syscall.Stat_t
	_ = syscall.Stat(p, &st)
	return fmt.Sprintf("%d:%d", st.Dev, st.Ino)
}
