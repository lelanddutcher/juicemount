//go:build linux

package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// The power cut (run.sh power). The server's state is on a disk that logs
// every write. powerwrite copies, saves, renames, deletes and sets dates and
// notes in a journal, outside that disk, when each call began and when it
// returned. run.sh marks a moment in the disk's log, ends everything and
// builds the disk as a power cut at that moment leaves it: with the writes up
// to the last flush before the mark, and none after. powercheck starts the
// server on that disk, as after a start of the machine, and checks that every
// call that had returned before the mark is there.

// powerLine is one line of the journal.
type powerLine struct {
	T    int64  `json:"t"`              // UnixNano
	W    int    `json:"w"`              // the worker
	ID   int    `json:"id"`             // the call, per worker
	Ph   string `json:"ph"`             // B: begins, A: returned without an error, E: an error, C: a COMMIT in the middle
	Op   string `json:"op,omitempty"`   // file save mkdir rename remove date mode
	Path string `json:"path,omitempty"` // relative to the volume
	To   string `json:"to,omitempty"`   // rename, save: the new name
	SHA  string `json:"sha,omitempty"`
	Seed uint64 `json:"seed,omitempty"` // the bytes of a file or save: content(seed, size)
	Size int    `json:"size,omitempty"`
	NS   int64  `json:"ns,omitempty"`   // date
	Mode uint32 `json:"mode,omitempty"` // mode
	Dir  string `json:"dir,omitempty"`  // the first line: the run's folder
	Err  string `json:"err,omitempty"`
}

type powerJournal struct {
	mu sync.Mutex
	f  *os.File
}

func (j *powerJournal) put(l powerLine) {
	j.mu.Lock()
	defer j.mu.Unlock()
	l.T = time.Now().UnixNano()
	b, _ := json.Marshal(l)
	_, err := j.f.Write(append(b, '\n'))
	must(err, "journal")
}

// call notes one call: its begin, then its return.
func (j *powerJournal) call(l powerLine, do func() error) bool {
	l.Ph = "B"
	j.put(l)
	if err := do(); err != nil {
		j.put(powerLine{W: l.W, ID: l.ID, Ph: "E", Err: err.Error()})
		return false
	}
	j.put(powerLine{W: l.W, ID: l.ID, Ph: "A"})
	return true
}

// powerSize: most files do not end on the border of a block, as most real ones.
// Those that do and are large (inDoubt) are a class of their own.
func powerSize(w, i int) int {
	switch {
	case i%40 == 17:
		return 64 * mib
	case i%7 == 3:
		return (2+i%7)*mib + (i*7919)%4096
	default:
		return 4096 + (i*7919+w*104729)%(256<<10)
	}
}

// inDoubt: a COMMIT alone does not say that a file of this size is whole, because
// a client also sends one in the middle of a large copy (nfs/spool_ended.go). For
// such a file the server waits for a second sign: a date, a new name, or its own
// close after 5 s. Until then a power cut sets the file aside, with its bytes.
func inDoubt(size int) bool { return size >= mib && size%4096 == 0 }

const (
	doubtLasts = 7 * time.Second // the own close, and the pass that makes it
	noteLasts  = 2 * time.Second // dates share one flush a second
)

// powerAlone is one large copy with nothing else on the machine: no other call
// flushes the disk. After each 64 MiB the client sends a COMMIT, as macOS does by
// itself when it holds 256 blocks, and the copy goes on. It never ends.
func powerAlone(l *lab, j *powerJournal, end time.Time) {
	const step = 8 * mib
	line := powerLine{ID: 1, Op: "file", Path: l.dir + "/alone.mov", Seed: 777, Size: 8 << 30}
	j.call(line, func() error {
		f, err := os.Create(filepath.Join(vol, line.Path))
		if err != nil {
			return err
		}
		defer f.Close()
		for at := 0; at < line.Size && time.Now().Before(end); at += step {
			if _, err := f.Write(content(line.Seed+uint64(at/step), step)); err != nil {
				return err
			}
			if at%(8*step) == 7*step {
				if err := f.Sync(); err != nil {
					return err
				}
				j.put(powerLine{ID: 1, Ph: "C", Size: at + step})
			}
		}
		return fmt.Errorf("the copy came to its end")
	})
}

func casePowerWrite(l *lab, r *result) {
	if l.journal == "" {
		fail("powerwrite needs -journal")
	}
	f, err := os.OpenFile(l.journal, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o644)
	must(err, "journal")
	j := &powerJournal{f: f}
	l.start(serverOpts{})
	j.put(powerLine{Dir: l.dir})
	must(os.MkdirAll(filepath.Join(vol, l.dir), 0o755), "the run's folder")
	length := 10 * time.Minute
	if l.seconds > 0 {
		length = time.Duration(l.seconds) * time.Second
	}
	end := time.Now().Add(length)
	if l.then == "alone" {
		powerAlone(l, j, end)
		return
	}
	if l.then == "half" {
		powerHalf(l, j, end)
		return
	}
	if l.then != "" {
		// One writer, and a last call of one kind. After it the disk is quiet:
		// run.sh cuts at once.
		powerWorker(l, j, 0, end, l.then)
		if l.then == "date" {
			time.Sleep(noteLasts) // what a date is promised
		}
		j.put(powerLine{Ph: "Q"})
		time.Sleep(length)
		return
	}
	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			powerWorker(l, j, w, end, "")
		}(w)
	}
	wg.Wait()
	r.check("the writer was cut", false, "it ran %s to its end", length)
}

// powerWorker does what applications do, one call after the other, in its own
// folder. With last, it ends after 30 calls with one call of that kind.
func powerWorker(l *lab, j *powerJournal, w int, end time.Time, last string) {
	base := fmt.Sprintf("%s/w%d", l.dir, w)
	abs := func(rel string) string { return filepath.Join(vol, rel) }
	id := 0
	next := func(op, path string) powerLine { id++; return powerLine{W: w, ID: id, Op: op, Path: path} }
	if !j.call(next("mkdir", base), func() error { return os.Mkdir(abs(base), 0o755) }) {
		return
	}
	write := func(rel string, body []byte) error {
		f, err := os.Create(abs(rel))
		if err != nil {
			return err
		}
		if _, err := f.Write(body); err != nil {
			_ = f.Close()
			return err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return err
		}
		return f.Close()
	}
	var files, dirs []string // what exists, as far as this worker knows
	take := func(list *[]string, i int) string {
		k := i % len(*list)
		v := (*list)[k]
		*list = append((*list)[:k], (*list)[k+1:]...)
		return v
	}
	project := base + "/project.prproj"
	lastStep := map[string]int{"save": 5, "mkdir": 7, "rename": 8, "remove": 9, "date": 10, "mode": 11, "file": 0}
	for i := 0; time.Now().Before(end); i++ {
		step := i % 12
		if last != "" && i == 36 {
			step = lastStep[last]
			end = time.Time{} // this is the last call
		}
		switch {
		case step == 5:
			// A save as most programs do it: a new file, then its name.
			seed, size := uint64(900000+w*10000+i), 200<<10+i*512
			body := content(seed, size)
			tmp := project + ".saving"
			line := next("save", tmp)
			line.To, line.SHA, line.Seed, line.Size = project, sum(body), seed, size
			j.call(line, func() error {
				if err := write(tmp, body); err != nil {
					return err
				}
				return os.Rename(abs(tmp), abs(project))
			})
		case step == 7:
			dir := fmt.Sprintf("%s/d%04d", base, i)
			if j.call(next("mkdir", dir), func() error { return os.Mkdir(abs(dir), 0o755) }) {
				dirs = append(dirs, dir)
			}
		case step == 8 && len(files) > 2 && len(dirs) > 0:
			from := take(&files, i)
			to := fmt.Sprintf("%s/moved%04d.bin", dirs[i%len(dirs)], i)
			line := next("rename", from)
			line.To = to
			if j.call(line, func() error { return os.Rename(abs(from), abs(to)) }) {
				files = append(files, to)
			}
		case step == 9 && len(files) > 2:
			gone := take(&files, i*3)
			j.call(next("remove", gone), func() error { return os.Remove(abs(gone)) })
		case step == 10 && len(files) > 0:
			// A date of the past, to the nanosecond, as a copy that keeps dates sets it.
			rel := files[(i*5)%len(files)]
			if last != "" {
				rel = files[len(files)-1] // the newest: its save still waits
			}
			line := next("date", rel)
			line.NS = time.Date(2021, 3, 4, 5, 6, 7, 0, time.UTC).UnixNano() + int64(w*1000000+i)*1001
			j.call(line, func() error { t := time.Unix(0, line.NS); return os.Chtimes(abs(rel), t, t) })
		case step == 11 && len(files) > 0:
			rel := files[(i*11)%len(files)]
			if last != "" {
				rel = files[len(files)-1]
			}
			line := next("mode", rel)
			line.Mode = 0o640
			if i%2 == 1 {
				line.Mode = 0o600
			}
			j.call(line, func() error { return os.Chmod(abs(rel), os.FileMode(line.Mode)) })
		default:
			rel := fmt.Sprintf("%s/f%04d.bin", base, i)
			seed, size := uint64(w*100000+i), powerSize(w, i)
			body := content(seed, size)
			line := next("file", rel)
			line.SHA, line.Seed, line.Size = sum(body), seed, size
			if j.call(line, func() error { return write(rel, body) }) {
				files = append(files, rel)
			}
		}
	}
}

// powerNode is what the journal says about one name.
type powerNode struct {
	dir      bool
	sha      string
	ns       int64  // 0: no date was set
	mode     uint32 // 0: no mode was set
	how      string // the call that put the name there: file, save, rename, mkdir
	unsure   bool   // a call that had not returned at the cut touched the name
	shas     []string
	wasThere bool // unsure: it was there before that call
}

func casePowerCheck(l *lab, r *result) {
	if l.then == "half" {
		powerHalfCheck(l, r)
		return
	}
	f, err := os.Open(l.journal)
	must(err, "journal")
	defer f.Close()
	type key struct{ w, id int }
	begun := map[key]powerLine{}
	var order []key
	returned := map[key]int64{}
	failed, firstError, commits := 0, "", 0
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var line powerLine
		if json.Unmarshal(sc.Bytes(), &line) != nil {
			continue // the last line can be cut
		}
		k := key{line.W, line.ID}
		switch {
		case line.Dir != "":
			l.dir = line.Dir
		case line.Ph == "B":
			begun[k] = line
			order = append(order, k)
		case line.Ph == "A":
			returned[k] = line.T
		case line.Ph == "C" && line.T < l.cutNS:
			commits++
		case line.Ph == "E" && line.T < l.cutNS:
			failed++
			firstError = line.Err
		}
	}
	if l.cutNS == 0 || len(order) == 0 {
		fail("powercheck needs -cut and a journal with calls")
	}

	// What must be there: every call that had returned before the mark, in order.
	nodes := map[string]*powerNode{}
	told := map[string]int{}
	unsure := func(paths ...string) {
		for _, p := range paths {
			if p == "" {
				continue
			}
			n := nodes[p]
			if n == nil {
				n = &powerNode{}
				nodes[p] = n
			} else {
				n.wasThere = true
			}
			n.unsure = true
		}
	}
	since := map[string]time.Duration{}    // how long before the cut a file was told saved
	datedFor := map[string]time.Duration{} // the same for its date
	allSHAs := map[string][]string{}       // every content a name ever had, in the journal
	inFlight := map[string]powerLine{}     // the file or save that had not returned at the cut, by name
	for _, k := range order {
		b := begun[k]
		if b.SHA != "" {
			name := b.Path
			if b.Op == "save" {
				name = b.To
				allSHAs[b.Path] = append(allSHAs[b.Path], b.SHA)
			}
			allSHAs[name] = append(allSHAs[name], b.SHA)
		}
		if b.Op == "rename" {
			if n := nodes[b.Path]; n != nil {
				allSHAs[b.To] = append(allSHAs[b.To], n.sha)
			}
		}
		at, ok := returned[k]
		if !ok || at >= l.cutNS {
			unsure(b.Path, b.To) // in flight at the cut, or it began after it
			if b.Size > 0 {
				inFlight[b.Path] = b
			}
			continue
		}
		told[b.Op]++
		ago := time.Duration(l.cutNS - at)
		switch b.Op {
		case "file":
			if inDoubt(b.Size) {
				since[b.Path] = ago
			}
		case "rename":
			delete(since, b.Path) // a new name says that it is whole
		case "date":
			datedFor[b.Path] = ago
			if ago > noteLasts {
				delete(since, b.Path)
			}
		}
		switch b.Op {
		case "file":
			nodes[b.Path] = &powerNode{sha: b.SHA, how: "file"}
		case "save":
			delete(nodes, b.Path)
			nodes[b.To] = &powerNode{sha: b.SHA, how: "save"}
		case "mkdir":
			nodes[b.Path] = &powerNode{dir: true, how: "mkdir"}
		case "rename":
			if n := nodes[b.Path]; n != nil {
				moved := *n
				moved.how = "rename"
				nodes[b.To] = &moved
				delete(nodes, b.Path)
				nodes[b.Path+"\x00gone"] = &powerNode{how: "renamed away"}
			}
		case "remove":
			delete(nodes, b.Path)
			nodes[b.Path+"\x00gone"] = &powerNode{how: "removed"}
		case "date":
			if n := nodes[b.Path]; n != nil {
				n.ns = b.NS
			}
		case "mode":
			if n := nodes[b.Path]; n != nil {
				n.mode = b.Mode
			}
		}
	}

	begin := time.Now()
	l.start(serverOpts{})
	r.set("back_s", round(time.Since(begin).Seconds()))

	kept, checked := map[string]int{}, map[string]int{}
	var lost []string
	miss := func(what, rel string, args ...any) {
		lost = append(lost, what+" "+strings.TrimPrefix(rel, l.dir+"/")+" "+fmt.Sprint(args...))
	}
	names := make([]string, 0, len(nodes))
	for p := range nodes {
		names = append(names, p)
	}
	sort.Strings(names)
	want := expected{}
	dates, datesKept, modes, modesKept := 0, 0, 0, 0
	asideInDoubt, datesTooYoung := 0, 0
	modeOf := map[string]uint32{}
	for _, p := range names {
		n := nodes[p]
		if n.unsure {
			continue
		}
		checked[n.how]++
		if rel, gone := strings.CutSuffix(p, "\x00gone"); gone {
			if _, again := nodes[rel]; again {
				checked[n.how]--
				continue // the name was used again
			}
			if _, err := os.Lstat(filepath.Join(vol, rel)); err == nil {
				miss(n.how+", but there:", rel)
			} else {
				kept[n.how]++
			}
			continue
		}
		fi, err := os.Lstat(filepath.Join(vol, p))
		switch {
		case err != nil:
			miss(n.how+" is gone:", p, err)
			continue
		case n.dir != fi.IsDir():
			miss(n.how+" is another kind:", p)
			continue
		case n.dir:
			kept[n.how]++
			continue
		}
		got, _, err := sumFile(filepath.Join(vol, p))
		// Set aside, its name gives an error, or the size of its CREATE.
		hidden := func(p string) bool {
			fi, serr := os.Stat(filepath.Join(vol, p))
			return err != nil || serr == nil && fi.Size() == 0
		}
		if ago, doubt := since[p]; doubt && ago < doubtLasts && hidden(p) {
			asideInDoubt++ // the check of what was set aside, below, wants its bytes
			continue
		}
		if err != nil || got != n.sha {
			miss(n.how+" has other bytes:", p, err)
			continue
		}
		kept[n.how]++
		want.set(p, n.sha)
		if n.ns != 0 {
			dates++
			if fi.ModTime().UnixNano() == n.ns {
				datesKept++
			} else if datedFor[p] < noteLasts {
				datesTooYoung++
			} else {
				miss("date:", p, fi.ModTime().UTC().Format(time.RFC3339Nano))
			}
		}
		if n.mode != 0 {
			modeOf[p] = n.mode
		}
	}

	// Nothing invented: a file that is there holds bytes that a program wrote
	// under that name, whole. Only a file whose program had not returned at the
	// cut can be shorter: then it holds the first bytes of that program, as on
	// any disk after a power cut, or none.
	var odd []string
	seen, partial, unreadable, twice := 0, 0, 0, 0
	conflictName := regexp.MustCompile(` \(conflict [^)]*\)`)
	_ = filepath.Walk(filepath.Join(vol, l.dir), func(path string, fi os.FileInfo, err error) error {
		if err != nil || fi.IsDir() {
			return nil
		}
		seen++
		rel, _ := filepath.Rel(vol, path)
		got, _, err := sumFile(path)
		if own := conflictName.ReplaceAllString(rel, ""); own != rel && err == nil && contains(allSHAs[own], got) {
			// Its upload had ended, and the disk of the cut does not know it: the
			// same file twice. The base does the same; it is counted.
			twice++
			return nil
		}
		if _, flying := inFlight[rel]; err != nil && (flying || since[rel] > 0) {
			unreadable++ // set aside: its name answers so until the person decides
		} else if err != nil {
			odd = append(odd, rel+": "+err.Error())
		} else if !contains(allSHAs[rel], got) {
			b, flying := inFlight[rel]
			body, rerr := []byte(nil), error(nil)
			if flying && fi.Size() <= int64(b.Size) && b.Size <= 256*mib {
				body, rerr = readUncached(path)
			}
			if ago, doubt := since[rel]; flying && rerr != nil || doubt && ago < doubtLasts && fi.Size() == 0 {
				unreadable++ // set aside, and the list still has the size of its CREATE
			} else if !flying || fi.Size() > int64(b.Size) || !bytes.Equal(body, content(b.Seed, b.Size)[:len(body)]) {
				odd = append(odd, fmt.Sprintf("%s: %d bytes that no program wrote there", rel, fi.Size()))
			} else {
				partial++
			}
		}
		return nil
	})

	r.set("calls_in_the_journal", len(order))
	if l.then != "" {
		r.set("cut_at_once_after", l.then)
	}
	r.set("calls_told_done", told["file"]+told["save"]+told["mkdir"]+told["rename"]+told["remove"]+told["date"]+told["mode"])
	r.set("program_errors", failed)
	for how, label := range map[string]string{"file": "files", "save": "saves", "mkdir": "folders", "rename": "renamed",
		"renamed away": "old_names", "removed": "deleted"} {
		r.set(label+"_checked", checked[how])
		r.set(label+"_kept", kept[how])
	}
	r.set("dates_checked", dates)
	r.set("dates_kept", datesKept)
	r.set("dates_younger_than_2s_lost", datesTooYoung)
	r.set("told_and_set_aside_in_doubt", asideInDoubt)
	r.set("files_seen", seen)
	r.set("in_flight_files_shorter", partial)
	r.set("uploaded_twice_as_a_conflict_copy", twice)
	r.set("set_aside_in_its_folder", unreadable)
	r.set("lost", len(lost))
	detail := fmt.Sprintf("%d things lost or wrong of %d names", len(lost), len(names))
	if len(lost) > 0 {
		detail += ": " + strings.Join(lost[:min(6, len(lost))], "; ")
	}
	r.check("everything that was told saved is there", len(lost) == 0, "%s", detail)
	detail = fmt.Sprintf("%d files on the volume, %d odd", seen, len(odd))
	if len(odd) > 0 {
		detail += ": " + strings.Join(odd[:min(4, len(odd))], "; ")
	}
	r.check("no file with bytes that no program wrote", len(odd) == 0, "%s", detail)
	r.check("no program got an error before the cut", failed == 0, "%d calls failed %s", failed, firstError)
	l.uploads = 5 * time.Minute
	l.compare(r, "equal checksums on the server", want)
	// Half of a file must not be on the server under its name: there it counts as
	// finished, for every teammate and for good. In the folder of this Mac it may
	// be, while its program could still be there; after a power cut it cannot.
	half, there := []string{}, 0
	for rel, b := range inFlight {
		for _, name := range []string{rel, b.To} {
			fi, err := os.Lstat(filepath.Join(mate, name))
			if name == "" || err != nil || fi.IsDir() {
				continue
			}
			got, _, err := sumFile(filepath.Join(mate, name))
			if there++; err != nil || !contains(allSHAs[name], got) {
				half = append(half, fmt.Sprintf("%s: %d of %d bytes %v", strings.TrimPrefix(name, l.dir+"/"), fi.Size(), b.Size, err))
			}
		}
	}
	r.set("in_flight_files", len(inFlight))
	r.set("in_flight_files_whole_on_the_server", there-len(half))
	r.check("no half file on the server", len(half) == 0, "%d of %d files that were on their way: %s", len(half), len(inFlight),
		strings.Join(half[:min(4, len(half))], "; "))
	// Modes are read on the server, after the uploads. This client shows
	// rw-r--r-- for a file whose mode it set, with or without a cut: a fault of
	// its own, counted apart (modes_shown_here).
	var wrongModes []string
	shown := 0
	for p, mode := range modeOf {
		modes++
		if here, err := os.Lstat(filepath.Join(vol, p)); err == nil && uint32(here.Mode().Perm()) == mode {
			shown++
		}
		fi, err := os.Lstat(filepath.Join(mate, p))
		if err == nil && uint32(fi.Mode().Perm()) == mode {
			modesKept++
		} else if err != nil {
			wrongModes = append(wrongModes, strings.TrimPrefix(p, l.dir+"/")+" "+err.Error())
		} else {
			wrongModes = append(wrongModes, strings.TrimPrefix(p, l.dir+"/")+" "+fi.Mode().Perm().String())
		}
	}
	sort.Strings(wrongModes)
	r.set("modes_checked", modes)
	r.set("modes_kept", modesKept)
	r.set("modes_shown_here", shown)
	r.check("every mode that was set is on the server", len(wrongModes) == 0, "%d of %d wrong %s", len(wrongModes), modes, strings.Join(wrongModes[:min(4, len(wrongModes))], "; "))
	s := l.spoolStatus()
	r.set("set_aside", s.Failed)
	r.check("a save in doubt is named to the person", s.Failed >= asideInDoubt, "%d told and set aside, %d listed", asideInDoubt, s.Failed)
	if l.then == "alone" {
		r.check("the copy had begun", len(inFlight) == 1 && commits > 0, "%d files, %d COMMITs before the cut", len(inFlight), commits)
	}
}
