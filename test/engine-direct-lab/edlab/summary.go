//go:build linux

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
)

// renameLimit is how much longer than the FUSE mount direct may take for a
// rename eight folders deep (case rename).
const renameLimit = 1.5

type cell struct {
	pass, runs int
	why        []string
	perRename  []float64
}

// summary prints one row for each case, profile and arm pair. A planted-fault
// run is listed apart: there FAIL is the wanted answer.
func summary(files []string) error {
	cells := map[string]*cell{}
	var order []string
	for _, name := range files {
		f, err := os.Open(name)
		if err != nil {
			return err
		}
		in := bufio.NewScanner(f)
		in.Buffer(nil, 4<<20)
		for in.Scan() {
			var r result
			if json.Unmarshal(in.Bytes(), &r) != nil || r.Case == "" {
				continue
			}
			row := r.Case + "|" + r.Profile
			if r.Long {
				row += " (long)"
			}
			if r.Broken {
				row += " (planted fault)"
			}
			if !slices.Contains(order, row) {
				order = append(order, row)
			}
			c := cells[row+"|"+r.Arm]
			if c == nil {
				c = &cell{}
				cells[row+"|"+r.Arm] = c
			}
			c.runs++
			if r.Pass {
				c.pass++
			}
			for _, k := range r.Checks {
				if !k.OK && len(c.why) < 6 {
					c.why = append(c.why, k.Name+" ("+k.Detail+")")
				}
			}
			if v, ok := r.Numbers["s_per_rename_runs"].([]any); ok {
				for _, x := range v {
					if f, ok := x.(float64); ok {
						c.perRename = append(c.perRename, f)
					}
				}
			}
		}
		_ = f.Close()
		if err := in.Err(); err != nil {
			return err
		}
	}
	slices.SortStableFunc(order, func(a, b string) int { return caseRank(a) - caseRank(b) })
	fmt.Println("| Case | Link | fuse | direct | What failed |\n|---|---|---|---|---|")
	for _, row := range order {
		fuse, direct := cells[row+"|fuse"], cells[row+"|direct"]
		name, link, _ := strings.Cut(row, "|")
		why := []string{}
		ratioFail := false
		if fuse != nil && direct != nil && len(fuse.perRename) > 0 && len(direct.perRename) > 0 {
			f, d := spread(fuse.perRename), spread(direct.perRename)
			ratio := d[1] / max(f[1], 1e-9)
			ratioFail = ratio > renameLimit
			why = append(why, fmt.Sprintf("seconds per rename, median (min–max) of %d and %d runs: fuse %.3f (%.3f–%.3f), direct %.3f (%.3f–%.3f): %.1f times, limit %.1f",
				len(fuse.perRename), len(direct.perRename), f[1], f[0], f[2], d[1], d[0], d[2], ratio, renameLimit))
		}
		for arm, c := range map[string]*cell{"fuse": fuse, "direct": direct} {
			if c != nil && len(c.why) > 0 {
				why = append(why, arm+": "+strings.Join(c.why, "; "))
			}
		}
		slices.Sort(why)
		fmt.Printf("| %s | %s | %s | %s | %s |\n", name, link, verdict(fuse, false), verdict(direct, ratioFail), clip(strings.Join(why, "<br>"), 900))
	}
	return nil
}

func clip(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n]) + "…"
	}
	return s
}

func spread(v []float64) [3]float64 {
	s := slices.Sorted(slices.Values(v))
	return [3]float64{s[0], s[len(s)/2], s[len(s)-1]}
}

func verdict(c *cell, slow bool) string {
	switch {
	case c == nil:
		return "not run"
	case slow || c.pass < c.runs:
		return fmt.Sprintf("FAIL (%d of %d passed%s)", c.pass, c.runs, map[bool]string{true: "; too slow"}[slow])
	}
	return fmt.Sprintf("pass (%d of %d)", c.pass, c.runs)
}

func caseRank(row string) int {
	name, _, _ := strings.Cut(row, "|")
	return slices.Index([]string{"rewrite", "kill", "busy", "flags", "pins", "replace", "rename", "spool", "freeze", "linkdown", "restart"}, name)
}
