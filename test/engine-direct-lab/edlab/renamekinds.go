//go:build linux

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// renameKinds are the renames of case renamekinds, in the order they run.
//
//	plain   a file to a free name in its folder (what case rename does)
//	over    a file over another file that is on the server
//	save    a new file, written a moment ago, over a file that is on the server
//	into    a file into another folder
//	folder  a folder that holds a file
var renameKinds = []string{"plain", "over", "save", "into", "folder"}

// caseRenameKinds times each kind of rename in a folder eight levels deep: 5
// runs of 4 renames for each kind. The numbers are what counts (s_plain,
// s_over, ...: the median of the runs, in seconds for one rename). It passes
// when no call fails and the server has every new name and the saved bytes.
func caseRenameKinds(l *lab, r *result) {
	runs, each := 5, 4
	if l.long {
		each = 20
	}
	if l.trace { // for a trace of the calls: two renames of each kind, apart
		runs, each = 2, 1
	}
	n := runs * each
	deep := l.dir + "/1/2/3/4/5/6/7/8"
	must(os.MkdirAll(filepath.Join(mate, deep, "other"), 0o755), "deep folder")
	old := []byte("the file that was there")
	parallel(16, n, func(i int) {
		for _, f := range []string{"plain-%03d", "over-%03d", "over-%03d.old", "save-%03d", "into-%03d", "folder-%03d/inside"} {
			p := filepath.Join(mate, deep, fmt.Sprintf(f, i))
			must(os.MkdirAll(filepath.Dir(p), 0o755), "folder to rename")
			must(os.WriteFile(p, old, 0o644), "file to rename")
		}
	})
	l.start(serverOpts{})
	parallel(16, n, func(i int) {
		for _, f := range []string{"plain-%03d", "over-%03d", "over-%03d.old", "save-%03d", "into-%03d", "folder-%03d/inside"} {
			l.visible(filepath.Join(deep, fmt.Sprintf(f, i)), int64(len(old)))
		}
	})
	for end := time.Now().Add(60 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		if st, err := os.Stat(filepath.Join(vol, deep, "other")); err == nil && st.IsDir() {
			break
		}
		if time.Now().After(end) {
			fail("the folder never showed through the server")
		}
	}
	at := func(format string, i int) string { return filepath.Join(vol, deep, fmt.Sprintf(format, i)) }
	want := expected{}
	for _, kind := range renameKinds {
		var per []float64
		for run := 0; run < runs; run++ {
			var spent time.Duration
			for i := run * each; i < (run+1)*each; i++ {
				from, to := "", ""
				switch kind {
				case "plain":
					from, to = at("plain-%03d", i), at("plain-%03d.new", i)
				case "over":
					from, to = at("over-%03d", i), at("over-%03d.old", i)
				case "save":
					from, to = at("save-%03d.saving", i), at("save-%03d", i)
					body := content(uint64(7000+i), 64<<10)
					if l.rec.do("save: write", func() error { return writeSynced(from, body) }) != nil {
						continue
					}
					want.set(filepath.Join(deep, fmt.Sprintf("save-%03d", i)), sum(body))
				case "into":
					from, to = at("into-%03d", i), filepath.Join(vol, deep, "other", fmt.Sprintf("into-%03d", i))
				case "folder":
					from, to = at("folder-%03d", i), at("folder-%03d.new", i)
				}
				begin := time.Now()
				err := l.rec.do("rename ("+kind+")", func() error { return os.Rename(from, to) })
				took := time.Since(begin)
				spent += took
				if l.trace {
					logf("%s %d: from %s, %.3f s %v", kind, i, begin.UTC().Format("15:04:05.000"), took.Seconds(), err)
					time.Sleep(l.settle)
				}
			}
			per = append(per, round(spent.Seconds()/float64(each)))
		}
		sorted := append([]float64(nil), per...)
		sort.Float64s(sorted)
		r.set("s_"+kind+"_runs", per)
		r.set("s_"+kind, sorted[len(sorted)/2])
	}
	r.set("renames_per_run", each)
	l.rec.noErrors(r)
	l.compare(r, "every save is on the server", want)
	missing := 0
	for i := 0; i < n; i++ {
		for _, f := range []string{"plain-%03d.new", "over-%03d.old", "save-%03d", "other/into-%03d", "folder-%03d.new/inside"} {
			if _, err := os.Stat(filepath.Join(mate, deep, fmt.Sprintf(f, i))); err != nil {
				missing++
			}
		}
		for _, f := range []string{"plain-%03d", "over-%03d", "save-%03d.saving", "into-%03d", "folder-%03d"} {
			if _, err := os.Stat(filepath.Join(mate, deep, fmt.Sprintf(f, i))); err == nil {
				missing++
			}
		}
	}
	r.check("every name is right on the server", missing == 0, "%d of %d wrong", missing, n*10)
	l.rec.report(r)
}

// mv renames one name and prints how long the call took: for a trace by hand.
func mv(args []string) {
	if len(args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: edlab mv FROM TO")
		os.Exit(2)
	}
	begin := time.Now()
	err := os.Rename(args[0], args[1])
	fmt.Printf("%s rename %s -> %s: %.3f s %v\n", begin.UTC().Format("15:04:05.000000"), args[0], args[1], time.Since(begin).Seconds(), err)
	if err != nil {
		os.Exit(1)
	}
}
