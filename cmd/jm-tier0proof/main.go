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
		pruneBaseline = flag.Bool("prune-baseline", false, "only remove stale entries/lower counts in the baseline (never adds new debt)")
		baselineBase  = flag.String("baseline-base", "", "git ref of the base branch: fail if the baseline added any key or raised any count")
		prBodyEnv     = flag.String("pr-body-env", "", "environment variable holding the PR body for Tier0-Baseline-Override")
	)
	var strictFiles stringList
	flag.Var(&strictFiles, "strict-file", "file path (relative to root) to check strictly; repeatable")
	flag.Parse()

	rootAbs, err := filepath.Abs(*root)
	if err != nil {
		fail(err)
	}
	baselinePath := *baseline
	if baselinePath != "" && !filepath.IsAbs(baselinePath) {
		baselinePath = filepath.Join(rootAbs, baselinePath)
	}
	if *writeBaseline || *pruneBaseline {
		if baselinePath == "" {
			fail(fmt.Errorf("--write-baseline/--prune-baseline requires --baseline"))
		}
		if *pruneBaseline {
			n, err := tier0proof.PruneBaseline(rootAbs, baselinePath)
			if err != nil {
				fail(err)
			}
			fmt.Printf("tier0-proof: pruned %d stale baseline entry/entries in %s\n", n, baselinePath)
			return
		}
		n, err := tier0proof.WriteBaseline(rootAbs, baselinePath)
		if err != nil {
			fail(err)
		}
		fmt.Printf("tier0-proof: wrote baseline (%d findings) to %s\n", n, baselinePath)
		return
	}
	if *baselineBase != "" && baselinePath != "" {
		rel, err := filepath.Rel(rootAbs, baselinePath)
		if err != nil {
			fail(err)
		}
		baseB, ok, err := tier0proof.LoadBaselineFromGit(rootAbs, rel, *baselineBase)
		if err != nil {
			fail(err)
		}
		if ok {
			headB, err := tier0proof.LoadBaseline(baselinePath)
			if err != nil {
				fail(err)
			}
			growth := tier0proof.CheckBaselineGrowth(baseB, headB)
			if len(growth) > 0 {
				for _, f := range growth {
					fmt.Println(f.String())
				}
				reason, ok := "", false
				if *prBodyEnv != "" {
					reason, ok = tier0proof.FindBaselineOverride(os.Getenv(*prBodyEnv))
				}
				if !ok && *baselineBase != "" {
					msgs, err := tier0proof.GitCommitMessages(rootAbs, *baselineBase+"..HEAD")
					if err != nil {
						fail(err)
					}
					reason, ok = tier0proof.FindBaselineOverride(msgs)
				}
				if !ok {
					fmt.Fprintf(os.Stderr, "tier0-proof: FAIL: baseline grew by %d finding(s) against %s; add Tier0-Baseline-Override: <reason> to PR body or commit message if intentional\n", len(growth), *baselineBase)
					os.Exit(1)
				}
				fmt.Printf("tier0-proof: baseline growth accepted by Tier0-Baseline-Override: %s\n", reason)
			}
		}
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
