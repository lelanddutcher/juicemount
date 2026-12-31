// Command jm-tier0proof runs the Blueprint Tier-0 Go static proof checks.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/lelanddutcher/juicemount/internal/tier0proof"
)

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func main() {
	var (
		root          = flag.String("root", ".", "repository root")
		baseline      = flag.String("baseline", "scripts/tier0-proof-baseline.json", "baseline JSON path relative to root (empty disables)")
		writeBaseline = flag.Bool("write-baseline", false, "scan and rewrite the baseline file from current findings")
	)
	var strictFiles stringList
	flag.Var(&strictFiles, "strict-file", "file path (relative to root) to check strictly; repeatable")
	flag.Parse()

	rootAbs, err := filepath.Abs(*root)
	if err != nil {
		fail(err)
	}
	if *writeBaseline {
		p := *baseline
		if p == "" {
			fail(fmt.Errorf("--write-baseline requires --baseline"))
		}
		if !filepath.IsAbs(p) {
			p = filepath.Join(rootAbs, p)
		}
		n, err := tier0proof.WriteBaseline(rootAbs, p)
		if err != nil {
			fail(err)
		}
		fmt.Printf("tier0-proof: wrote baseline (%d findings) to %s\n", n, p)
		return
	}

	strict := map[string]bool{}
	for _, f := range strictFiles {
		strict[filepath.ToSlash(filepath.Clean(f))] = true
	}
	opts := tier0proof.Options{
		Root:         rootAbs,
		BaselinePath: *baseline,
		StrictFiles:  strict,
	}
	res, err := tier0proof.Run(opts)
	if err != nil {
		fail(err)
	}
	sort.Slice(res.Findings, func(i, j int) bool { return res.Findings[i].String() < res.Findings[j].String() })
	for _, f := range res.Findings {
		fmt.Println(f.String())
	}
	if len(res.Findings) > 0 {
		fmt.Fprintf(os.Stderr, "tier0-proof: FAIL: %d finding(s) (%d exempt by baseline, %d files scanned)\n",
			len(res.Findings), res.Exempt, res.Files)
		os.Exit(1)
	}
	fmt.Printf("tier0-proof: OK: %d files scanned, %d baseline-exempt finding(s)\n", res.Files, res.Exempt)
}

func fail(err error) {
	fmt.Fprintf(os.Stderr, "tier0-proof: %v\n", err)
	os.Exit(1)
}
