//go:build linux

package main

import (
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// thing is what a file or folder must be on the server at the end.
type thing struct {
	dir  bool
	mode os.FileMode // 0: any
	date time.Time   // zero: any
	body []byte
	// A restart can set a save over a file aside, with the rights and the date that it got:
	// only a close proves that it is whole, and the app lists it for the person. The server
	// has the bytes of one of the olds then, or no file when it never had one (gone).
	old  [][]byte
	gone bool
	was  bool // the server has it
}

type things map[string]*thing

// put gives name what the program set.
func (w things) put(name string, change func(t *thing)) {
	if w[name] == nil {
		w[name] = &thing{}
	}
	change(w[name])
}

// under returns name and everything below it.
func (w things) under(name string) (all []string) {
	for n := range w {
		if n == name || strings.HasPrefix(n, name+"/") {
			all = append(all, n)
		}
	}
	return all
}

// differ compares the server's folder with want.
type differ struct {
	missing, other, modes, dates, bytes []string
}

func (d differ) n() int {
	return len(d.missing) + len(d.other) + len(d.modes) + len(d.dates) + len(d.bytes)
}

func (d differ) String() string {
	var out []string
	for _, p := range []struct {
		what  string
		names []string
	}{{"missing", d.missing}, {"not asked for", d.other}, {"other rights", d.modes}, {"another date", d.dates}, {"other bytes", d.bytes}} {
		if len(p.names) > 0 {
			sort.Strings(p.names)
			out = append(out, fmt.Sprintf("%d %s: %s", len(p.names), p.what, strings.Join(p.names[:min(5, len(p.names))], ", ")))
		}
	}
	return strings.Join(out, "; ")
}

// tree lists the server's folder. Many looks run side by side: each one crosses the
// link, and a distant one takes a round trip for each name.
func (l *lab) tree() map[string]os.FileInfo {
	var mu sync.Mutex
	var all sync.WaitGroup
	seen, slots := map[string]os.FileInfo{}, make(chan struct{}, 48)
	var look func(dir string)
	look = func(dir string) {
		slots <- struct{}{}
		entries, _ := os.ReadDir(filepath.Join(mate, l.dir, dir)) // the next look tells more
		<-slots
		for _, e := range entries {
			name := path.Join(dir, e.Name())
			if e.IsDir() {
				all.Go(func() { look(name) })
			}
			all.Go(func() {
				slots <- struct{}{}
				fi, err := os.Lstat(filepath.Join(mate, l.dir, name))
				<-slots
				if err == nil {
					mu.Lock()
					seen[name] = fi
					mu.Unlock()
				}
			})
		}
	}
	look("")
	all.Wait()
	return seen
}

// lastChange is when the server last changed anything of seen.
func lastChange(seen map[string]os.FileInfo) (last time.Time) {
	for _, fi := range seen {
		if st, ok := fi.Sys().(*syscall.Stat_t); ok {
			if at := time.Unix(st.Ctim.Unix()); at.After(last) {
				last = at
			}
		}
	}
	return last
}

func (l *lab) compareThings(want things) (d differ, seen map[string]os.FileInfo) {
	seen = l.tree()
	var bodies []string
	for name, fi := range seen {
		w := want[name]
		switch {
		case w == nil:
			d.other = append(d.other, name)
			continue
		case fi.IsDir() != w.dir:
			d.missing = append(d.missing, name)
			continue
		case w.mode != 0 && w.old == nil && fi.Mode().Perm() != w.mode:
			d.modes = append(d.modes, fmt.Sprintf("%s has %o, not %o", name, fi.Mode().Perm(), w.mode))
		}
		if !w.date.IsZero() && w.old == nil && !fi.ModTime().Equal(w.date) {
			d.dates = append(d.dates, fmt.Sprintf("%s has %s, not %s", name, fi.ModTime().UTC().Format("2006-01-02T15:04:05.999"), w.date.UTC().Format("2006-01-02T15:04:05.999")))
		}
		if !w.dir {
			bodies = append(bodies, name)
		}
	}
	for name, w := range want {
		if seen[name] == nil && !w.gone {
			d.missing = append(d.missing, name)
		}
	}
	if d.n() > 0 {
		return d, seen // the bytes last: they are the slow part
	}
	var mu sync.Mutex
	var all sync.WaitGroup
	slots := make(chan struct{}, 16)
	for _, name := range bodies {
		all.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			got, _, err := sumFile(filepath.Join(mate, l.dir, name))
			if w := want[name]; err != nil || got != sum(w.body) && !slices.ContainsFunc(w.old, func(old []byte) bool { return got == sum(old) }) {
				mu.Lock()
				d.bytes = append(d.bytes, name)
				mu.Unlock()
			}
		})
	}
	all.Wait()
	return d, seen
}

// right waits until the server has want, for limit at most. last is when the server
// changed last: the look itself can take seconds.
func (l *lab) right(want things, limit time.Duration) (last time.Time, left differ) {
	for begin := time.Now(); ; {
		looked := time.Since(begin)
		var seen map[string]os.FileInfo
		if left, seen = l.compareThings(want); left.n() == 0 || looked > limit {
			return lastChange(seen), left
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// deed is one change of the teammate, At seconds after the link was cut.
type deed struct {
	At   float64     `json:"at"`
	What string      `json:"what"` // mkdir file chmod date rename remove
	Name string      `json:"name"`
	To   string      `json:"to,omitempty"`
	Mode os.FileMode `json:"mode,omitempty"`
	Date int64       `json:"date,omitempty"`
}

// runTeammate does what a case asks for through the volume. It runs in the client of
// the other arm, whose link is never cut.
func runTeammate(args []string) error {
	fs := flag.NewFlagSet("teammate", flag.ExitOnError)
	seconds := fs.Int("seconds", 600, "how long")
	_ = fs.Parse(args)
	if err := os.MkdirAll(peerDir, 0o755); err != nil {
		return err
	}
	for end := time.Now().Add(time.Duration(*seconds) * time.Second); time.Now().Before(end); {
		var deeds []deed
		if peerRead(0, "deeds", &deeds, 5*time.Second) != nil {
			continue
		}
		if err := os.Remove(peerFile(0, "deeds")); err != nil {
			return err
		}
		begin, errs := time.Now(), []string{}
		for _, d := range deeds {
			time.Sleep(time.Until(begin.Add(time.Duration(d.At * float64(time.Second)))))
			at := filepath.Join(mate, d.Name)
			var err error
			switch d.What {
			case "mkdir":
				err = os.Mkdir(at, 0o755)
			case "file":
				err = writeSynced(at, []byte("the teammate's "+path.Base(d.Name)))
			case "chmod":
				err = os.Chmod(at, d.Mode)
			case "date":
				err = os.Chtimes(at, time.Unix(d.Date, 0), time.Unix(d.Date, 0))
			case "rename":
				err = os.Rename(at, filepath.Join(mate, d.To))
			case "remove":
				err = os.RemoveAll(at)
			}
			if err != nil {
				errs = append(errs, err.Error())
			}
		}
		if err := peerWrite(0, "done", errs); err != nil {
			return err
		}
	}
	return nil
}

// caseOfflineFolders: an editor lays out a folder tree without a link: -files folders
// (200), five deep, some of them renamed or removed again. Rights and dates of files
// and folders that the server has are set too. The moment the link is back the editor
// saves a file. With -again the app ends in the middle and starts without a link. With
// -peer a teammate changes the same things during the cut (run `edlab teammate` in the
// client of the other arm).
//
// The server has the same tree, rights and dates 60 s after the link is back.
func caseOfflineFolders(l *lab, r *result) {
	count := 200
	if l.files > 0 {
		count = l.files
	}
	l.startApp(4000)
	here, there := filepath.Join(vol, l.dir), filepath.Join(mate, l.dir)
	want := things{}
	date := func(i int) time.Time { return time.Date(2019, 3, 4, 5, 6, i, 120_000_000, time.UTC) }
	folder := func(name string, mode os.FileMode) {
		want.put(name, func(t *thing) { t.dir, t.mode = true, mode })
	}
	file := func(name string, body []byte) {
		want.put(name, func(t *thing) { *t = thing{body: body, mode: 0o644} })
	}
	atTheServer := []string{"old", "old/closed", "trip"}
	if l.peer {
		atTheServer = append(atTheServer, "trip/renamed", "trip/deleted")
	}
	for _, dir := range atTheServer {
		must(os.Mkdir(filepath.Join(there, dir), 0o755), "a folder of the server")
		folder(dir, 0)
	}
	for i := range 8 {
		name, sub := fmt.Sprintf("old/f%d.mov", i), fmt.Sprintf("old/d%d", i)
		must(writeSynced(filepath.Join(there, name), content(uint64(i), 9000)), "a file of the server")
		must(os.Mkdir(filepath.Join(there, sub), 0o755), "a folder of the server")
		file(name, content(uint64(i), 9000))
		folder(sub, 0o755)
	}
	must(os.Chmod(filepath.Join(there, "old/closed"), 0o555), "a folder of the server")
	time.Sleep(3 * time.Second)
	for _, dir := range []string{"", "old", "trip"} { // the app knows them
		_, _ = os.ReadDir(filepath.Join(here, dir))
	}
	time.Sleep(time.Second)
	if l.peer {
		at := func(name string) string { return l.dir + "/" + name }
		theirs := time.Date(2021, 1, 2, 3, 4, 5, 0, time.UTC).Unix()
		deeds := []deed{{At: 11, What: "chmod", Name: at("old/f0.mov"), Mode: 0o600}, {At: 11, What: "date", Name: at("old/f1.mov"), Date: theirs},
			{At: 11, What: "chmod", Name: at("old/d0"), Mode: 0o700}, {At: 11, What: "date", Name: at("old/d1"), Date: theirs},
			{At: 11, What: "mkdir", Name: at("trip/both")}, {At: 11, What: "file", Name: at("trip/both/theirs.txt")}, {At: 11, What: "file", Name: at("trip/taken")},
			{At: 26, What: "chmod", Name: at("old/f2.mov"), Mode: 0o600}, {At: 26, What: "date", Name: at("old/f3.mov"), Date: theirs},
			{At: 26, What: "chmod", Name: at("old/d2"), Mode: 0o700}, {At: 26, What: "date", Name: at("old/d3"), Date: theirs}, {At: 26.5, What: "file", Name: at("trip/last")}}
		deeds = append(deeds, deed{At: 11, What: "rename", Name: at("trip/renamed"), To: at("trip/elsewhere")}, deed{At: 11, What: "remove", Name: at("trip/deleted")})
		must(os.MkdirAll(peerDir, 0o755), "the teammate's folder")
		must(errors.Join(os.RemoveAll(peerFile(0, "done")), peerWrite(0, "deeds", deeds)), "ask the teammate")
		for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			if _, err := os.Stat(peerFile(0, "deeds")); err != nil {
				break
			}
			if time.Now().After(end) {
				fail("no teammate: run `edlab teammate` in the client of the other arm")
			}
		}
	}

	l.link(false)
	begin := time.Now()
	l.untilOffline()
	if l.peer {
		time.Sleep(time.Until(begin.Add(16 * time.Second)))
	}
	var slowest time.Duration
	do := func(what string, f func() error) {
		start := time.Now()
		err := within(time.Minute, what, func() error { return l.rec.do(what, f) })
		if slowest = max(slowest, time.Since(start)); err != nil {
			r.check("offline: "+what, false, "%s", errText(err))
		}
	}
	at := func(name string) string { return filepath.Join(here, name) }
	mkdir := func(name string, mode os.FileMode) {
		do("mkdir "+name, func() error { return os.Mkdir(at(name), mode) })
		folder(name, mode)
	}
	for i := 0; i < count/5; i++ {
		name := "trip"
		for depth := range 5 {
			name += fmt.Sprintf("/day%d-%d", i, depth)
			mkdir(name, 0o755)
		}
	}
	made := time.Since(begin)
	if l.again {
		l.startAgainOffline()
	}
	mkdir("trip/private", 0o700)
	mkdir("trip/gone", 0o755)
	do("rmdir", func() error { return os.Remove(at("trip/gone")) })
	delete(want, "trip/gone")
	mkdir("trip/first", 0o755)
	mkdir("trip/first/in", 0o755)
	mkdir("trip/first/dated", 0o755)
	do("rename", func() error { return os.Rename(at("trip/first"), at("trip/second")) })
	for _, name := range want.under("trip/first") {
		want["trip/second"+strings.TrimPrefix(name, "trip/first")] = want[name]
		delete(want, name)
	}
	for i := range 3 { // `cp -Rp`: the folder, its files, then its date and rights
		dir := fmt.Sprintf("trip/copy%d", i)
		mkdir(dir, 0o755)
		for j := range 4 {
			name := fmt.Sprintf("%s/%d.mov", dir, j)
			do("save "+name, func() error { return writeSynced(at(name), content(uint64(10*i+j), 200_000)) })
			file(name, content(uint64(10*i+j), 200_000))
		}
		do("date "+dir, func() error { return os.Chtimes(at(dir), date(i), date(i)) })
		do("chmod "+dir, func() error { return os.Chmod(at(dir), 0o555) })
		want.put(dir, func(t *thing) { t.date, t.mode = date(i), 0o555 })
	}
	do("date", func() error { return os.Chtimes(at("trip/second/dated"), date(30), date(30)) })
	want.put("trip/second/dated", func(t *thing) { t.date = date(30) })
	// A folder that is closed on the server is opened, and gets a file.
	do("chmod old/closed", func() error { return os.Chmod(at("old/closed"), 0o755) })
	do("save old/closed/new.mov", func() error { return writeSynced(at("old/closed/new.mov"), content(77, 50_000)) })
	file("old/closed/new.mov", content(77, 50_000))
	want.put("old/closed", func(t *thing) { t.mode = 0o755 })
	for i := range 8 {
		for _, name := range []string{fmt.Sprintf("old/f%d.mov", i), fmt.Sprintf("old/d%d", i)} {
			do("chmod "+name, func() error { return os.Chmod(at(name), 0o750) })
			do("date "+name, func() error { return os.Chtimes(at(name), date(40+i), date(40+i)) })
			want.put(name, func(t *thing) { t.mode, t.date = 0o750, date(40+i) })
			fi, err := os.Stat(at(name))
			if err != nil || fi.Mode().Perm() != 0o750 || !fi.IsDir() && !fi.ModTime().Equal(date(40+i)) {
				r.check("this Mac shows its own rights and dates", false, "%s: %v, %v", name, fi, err)
			}
		}
	}
	taken := ""
	if l.peer {
		mkdir("trip/both", 0o755)
		do("save trip/both/ours.txt", func() error { return writeSynced(at("trip/both/ours.txt"), content(5, 3000)) })
		file("trip/both/ours.txt", content(5, 3000))
		want.put("trip/both/theirs.txt", func(t *thing) { t.body = []byte("the teammate's theirs.txt") })
		for _, dir := range []string{"trip/renamed", "trip/deleted"} { // a teammate renames or deletes them
			mkdir(dir+"/ours", 0o755)
			do("save "+dir+"/ours/note.txt", func() error { return writeSynced(at(dir+"/ours/note.txt"), content(6, 3000)) })
			file(dir+"/ours/note.txt", content(6, 3000))
			delete(want, "trip/renamed")
		}
		mkdir("trip/taken", 0o755)
		mkdir("trip/taken/in", 0o755)
		delete(want, "trip/taken/in")
		want["trip/taken"] = &thing{body: []byte("the teammate's taken")}
		want["trip/last"] = &thing{body: []byte("the teammate's last")}
		theirs := time.Date(2021, 1, 2, 3, 4, 5, 0, time.UTC)
		// The server has one clock for both: a later change of one keeps the other too.
		want.put("old/f2.mov", func(t *thing) { t.mode = 0o600 })
		want.put("old/d2", func(t *thing) { t.mode = 0o700 })
		want.put("old/f3.mov", func(t *thing) { t.date = theirs })
		want.put("old/d3", func(t *thing) { t.date = theirs })
		if time.Since(begin) > 24*time.Second {
			fail("the changes here took %v: the teammate's last ones are not later", time.Since(begin))
		}
		time.Sleep(time.Until(begin.Add(29 * time.Second)))
	}
	if left := 15*time.Second - time.Since(begin); left > 0 {
		time.Sleep(left)
	}
	l.cut = true // a new server has the old cut
	l.link(true)
	back := time.Now()
	// The first save after the trip, as soon as the app takes it.
	saved, savedErr := make(chan time.Duration, 1), error(nil)
	go func() {
		body := content(99, 300_000)
		savedErr = writeSynced(at("old/today.prproj"), body)
		for time.Since(back) < 3*time.Minute {
			if got, _, err := sumFile(filepath.Join(there, "old/today.prproj")); err == nil && got == sum(body) {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		at := time.Now()
		if fi, err := os.Lstat(filepath.Join(there, "old/today.prproj")); err == nil {
			at = lastChange(map[string]os.FileInfo{"": fi})
		}
		saved <- at.Sub(back)
	}()
	file("old/today.prproj", content(99, 300_000))
	limit := 60 * time.Second
	if count > 1000 {
		limit = 15 * time.Minute
	}
	r.set("folders", len(want))
	r.set("mkdirs_took_s", round(made.Seconds()))
	r.set("slowest_call_offline_s", round(slowest.Seconds()))
	first := <-saved
	r.set("first_save_on_server_s", round(first.Seconds()))
	r.check("the first save works", savedErr == nil, "%s", errText(savedErr))
	if l.peer { // our folder has a name of its own beside the teammate's file
		for end := time.Now().Add(time.Until(back.Add(limit))); taken == "" && time.Now().Before(end); time.Sleep(300 * time.Millisecond) {
			names, _ := filepath.Glob(filepath.Join(there, "trip/taken (conflict*"))
			for _, n := range names {
				taken = path.Base(n)
				folder("trip/"+taken, 0)
				folder("trip/"+taken+"/in", 0)
			}
		}
		r.check("the folder whose name a teammate's file took is beside it", taken != "", "%q", taken)
		// Our folder is in the folder that the teammate renamed, or in a new one with the former
		// name. Either way it is there for everybody.
		folder("trip/elsewhere", 0)
		where := ""
		for end := time.Now().Add(time.Until(back.Add(limit))); where == "" && time.Now().Before(end); time.Sleep(300 * time.Millisecond) {
			for _, dir := range []string{"trip/elsewhere", "trip/renamed"} {
				if _, err := os.Stat(filepath.Join(there, dir, "ours/note.txt")); err == nil {
					where = dir
				}
			}
		}
		r.check("what was made in a folder that a teammate renamed is on the server", where != "", "%q", where)
		logf("a folder made in one that a teammate renamed is in %q", where)
		for _, name := range want.under("trip/renamed") {
			if where == "trip/elsewhere" {
				want[where+strings.TrimPrefix(name, "trip/renamed")] = want[name]
				delete(want, name)
			}
		}
		if where == "trip/renamed" {
			folder(where, 0)
		}
		var errs []string
		must(peerRead(0, "done", &errs, time.Minute), "the teammate")
		r.check("the teammate's changes worked", len(errs) == 0, "%v", errs)
	}
	last, left := l.right(want, time.Until(back.Add(limit)))
	r.set("right_after_s", round(last.Sub(back).Seconds()))
	r.set("wrong_rights", len(left.modes))
	r.set("wrong_dates", len(left.dates))
	r.set("missing", len(left.missing))
	r.check(fmt.Sprintf("the server is right %.0f s after the link is back", limit.Seconds()), left.n() == 0 && last.Sub(back) <= limit, "%.1f s; %s", last.Sub(back).Seconds(), left)
	err := l.drained(l.drainLimit())
	r.check("nothing waits", err == nil, "%s", errText(err))
	bad := []string{} // what this Mac shows
	for name, w := range want {
		fi, err := os.Stat(at(name))
		if err != nil || w.mode != 0 && fi.Mode().Perm() != w.mode || !w.dir && !w.date.IsZero() && !fi.ModTime().Equal(w.date) {
			bad = append(bad, fmt.Sprintf("%s: %v %s", name, fi, errText(err)))
		}
	}
	r.check("this Mac shows the same", len(bad) == 0, "%d: %s", len(bad), strings.Join(bad[:min(4, len(bad))], "; "))
	r.check("each call offline takes less than 1 s", slowest < time.Second, "%.2f s", slowest.Seconds())
	l.rec.report(r)
}

// caseOfflineRandom: random changes of a tree, with a cut every few seconds, against a
// model: make, rename and remove folders, save files, set rights and dates. -rounds
// cuts; with -again the app ends in every second one, without an eject, and can set a save
// over a file of the server aside. A call that fails changed nothing. After each cut the server has what the model has, within 60 s.
func caseOfflineRandom(l *lab, r *result) {
	seed := uint64(time.Now().UnixNano())
	if l.files > 0 {
		seed = uint64(l.files) // -files: the seed of a run that is done again
	}
	r.set("seed", seed)
	rnd := rand.New(rand.NewPCG(seed, 1))
	l.startApp(4000)
	here := filepath.Join(vol, l.dir)
	want := things{}
	counts, refused, n := map[string]int{}, map[string]int{}, 0
	pick := func(dir bool) string {
		var names []string
		for name, w := range want {
			if w.dir == dir {
				names = append(names, name)
			}
		}
		if len(names) == 0 {
			return ""
		}
		sort.Strings(names)
		return names[rnd.IntN(len(names))]
	}
	ends := false                  // the app ends before the link is back
	touched := func(name string) { // an entry of the folder changed, and that moves its date
		if w := want[path.Dir(name)]; w != nil {
			w.date = time.Time{}
		}
	}
	step := func() {
		n++
		parent := pick(true)
		if rnd.IntN(4) == 0 {
			parent = ""
		}
		kind := []string{"mkdir", "mkdir", "mkdir", "save", "save", "chmod", "chmod", "date", "date", "rename", "remove", "resave"}[rnd.IntN(12)]
		var err error
		target, did := "", ""
		switch kind {
		case "mkdir":
			name, mode := path.Join(parent, fmt.Sprintf("d%d", n)), []os.FileMode{0o755, 0o700, 0o750}[rnd.IntN(3)]
			if strings.Count(name, "/") > 6 {
				return
			}
			did = fmt.Sprintf("mkdir %s %o", name, mode)
			if err = os.Mkdir(filepath.Join(here, name), mode); err == nil {
				want[name] = &thing{dir: true, mode: mode}
				touched(name)
			}
		case "save", "resave":
			name := path.Join(parent, fmt.Sprintf("f%d", n))
			if kind == "resave" {
				if name = pick(false); name == "" {
					return
				}
			}
			body := content(uint64(n), 1000+rnd.IntN(60_000))
			did = kind + " " + name
			if err = writeSynced(filepath.Join(here, name), body); err == nil {
				if w := want[name]; w != nil {
					if ends {
						w.old = append(w.old, w.body)
					}
					w.gone = !w.was && ends
					w.body, w.date = body, time.Time{}
					touched(name) // the upload replaces the file, also on the server
				} else {
					want[name] = &thing{body: body, mode: 0o644}
					touched(name)
				}
			} else if w, at := want[name], (*os.PathError)(nil); kind == "resave" && w.old == nil && !w.gone && !(errors.As(err, &at) && at.Op == "open") {
				// A part of it can be there. Not when the open fails: a name whose save was set
				// aside, or whose upload lacks its last step, is closed until the link is back.
				fail("a save over %s failed: %v", name, err)
			}
		case "chmod", "date":
			name := pick(rnd.IntN(2) == 0)
			if name == "" {
				return
			}
			if kind == "chmod" {
				mode := []os.FileMode{0o755, 0o700, 0o775, 0o744}[rnd.IntN(4)]
				did = fmt.Sprintf("chmod %s %o", name, mode)
				if err = os.Chmod(filepath.Join(here, name), mode); err == nil {
					want[name].mode = mode
				}
			} else {
				at := time.Unix(1_400_000_000+int64(n)*1000, 250_000_000)
				did = fmt.Sprintf("date %s %s", name, at.UTC().Format("2006-01-02T15:04:05.99"))
				if err = os.Chtimes(filepath.Join(here, name), at, at); err == nil {
					want[name].date = at
				}
			}
		case "rename":
			from := pick(rnd.IntN(3) > 0)
			to := path.Join(parent, fmt.Sprintf("r%d", n))
			if from == "" || to == from || strings.HasPrefix(to, from+"/") {
				return
			}
			target, did = from, "rename "+from+" "+to
			if err = os.Rename(filepath.Join(here, from), filepath.Join(here, to)); err == nil {
				for _, name := range want.under(from) {
					want[to+strings.TrimPrefix(name, from)] = want[name]
					delete(want, name)
				}
				touched(from)
				touched(to)
			}
		case "remove":
			name := pick(true)
			if name == "" || len(want.under(name)) > 1 {
				return
			}
			target, did = name, "remove "+name
			if err = os.Remove(filepath.Join(here, name)); err == nil {
				delete(want, name)
				touched(name)
			}
		}
		if err != nil {
			why := err
			for errors.Unwrap(why) != nil {
				why = errors.Unwrap(why)
			}
			if kind += ": " + why.Error(); l.offline() {
				kind += " (no link)"
			}
			if target != "" {
				kind += fmt.Sprintf(", the server has it: %v", want[target].was)
			}
			refused[kind]++
			return
		}
		counts[kind]++
		logf("%d %s", n, did)
	}
	steps := func(k int) {
		for range k {
			step()
		}
	}
	worst, aside := time.Duration(0), 0
	wrong := []string{}
	for round := 1; round <= l.rounds && len(wrong) < 3; round++ {
		ends = l.again && round%2 == 0
		logf("round %d", round)
		steps(15)
		time.Sleep(time.Duration(rnd.IntN(1500)) * time.Millisecond)
		l.link(false)
		if rnd.IntN(3) == 0 {
			steps(5) // before the app knows it
		}
		l.untilOffline()
		steps(40)
		if ends {
			l.startAgainOffline()
			ends = false
			steps(15)
		}
		l.cut = true
		l.link(true)
		if rnd.IntN(2) == 0 {
			steps(10) // while everything is on its way
		}
		back := time.Now()
		last, left := l.right(want, time.Minute)
		worst = max(worst, last.Sub(back))
		if left.n() > 0 {
			wrong = append(wrong, fmt.Sprintf("round %d: %s", round, left))
			logf("%s", wrong[len(wrong)-1])
			for name := range want { // the next round starts from what is there
				if _, err := os.Lstat(filepath.Join(mate, l.dir, name)); err != nil {
					delete(want, name)
				}
			}
		}
		for name, w := range want {
			if w.old != nil {
				got, _, err := sumFile(filepath.Join(mate, l.dir, name))
				for _, old := range w.old {
					if err == nil && got == sum(old) {
						w.body, w.mode, w.date = old, 0, time.Time{}
						aside++
						break
					}
				}
			}
			if w.gone {
				if _, err := os.Lstat(filepath.Join(mate, l.dir, name)); err != nil {
					delete(want, name)
					aside++
				}
			}
			w.old, w.gone, w.was = nil, false, true
		}
	}
	r.set("changes", counts)
	r.set("saves_over_files_set_aside_by_the_restart", aside)
	r.set("refused", refused)
	r.set("server_right_after_s", round(worst.Seconds()))
	r.check("the server has what the model has within 60 s of each cut", len(wrong) == 0, "%d of %d wrong; %s", len(wrong), l.rounds, strings.Join(wrong, " | "))
	err := l.drained(l.drainLimit())
	r.check("nothing waits at the end", err == nil, "%s", errText(err))
	listed := l.spoolStatus().Failed
	r.check("each save that was set aside is in the person's list", listed >= aside, "%d of %d", listed, aside)
}
