package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"
)

// Saves without a link over files that this Mac had read (README.md, "Offline saves").
// run.sh calls the parts one after the other. It can stop the app in between, and go
// on with another build of it.
//
//	offline-saves -part files     the old files, before the app starts
//	offline-saves -part save      the reads, the lost link, the saves
//	offline-saves -part save2     the saves after the app started again without a link
//	offline-saves -part phases    puts the records of an old build into every phase
//	offline-saves -part online    the link comes back; the table

const (
	ours   = "ours"   // the name has the save, and there is no copy beside it
	theirs = "theirs" // the name has the teammate's version, and the save is beside it
	after  = "after"  // the teammate changed the file after the save was in it: the name has that
)

const kernelNames = time.Minute // --entry-cache of the app's mount

type offlineCase struct{ name, what, want string }

var offlineCases = []offlineCase{
	{"read", "the file was read before", ours},
	{"unread", "the file was not read before", ours},
	{"twice", "two saves over it, offline", ours},
	{"compacted", "the server packs the blocks of the old file meanwhile", ours},
	{"team-inplace", "a teammate writes into it meanwhile", theirs},
	{"team-rename", "a teammate saves over it meanwhile", theirs},
	{"unread-team-rename", "the same; the file was not read before", theirs},
	{"team-samedate", "a teammate writes into it meanwhile, with the old length and date", theirs},
	{"team-unseen", "the same, just before the link is lost; this Mac did not hear of it", theirs},
}

// moreCases are for a build that makes the saves itself.
var moreCases = []offlineCase{
	{"big", "a file of two chunks with writes over writes, read before", ours},
	{"big-unseen", "the same; a teammate wrote into the second chunk, old length and date, unheard", theirs},
	{"unread-team-samedate", "not read before; a teammate writes into it meanwhile, with the old length and date", theirs},
}

// restartCases need a start of the app without a link. All but the first save come after it.
var restartCases = []offlineCase{
	{"twice-restart", "two saves offline, the app starts again between them", ours},
	{"restart-save", "read; the app starts again; then the first save", ours},
	{"unread-restart-save", "not read; the app starts again; then the first save", ours},
	{"restart-save-unseen", "read; an unheard change with the old length and date; the app starts again; then the first save", theirs},
	{"unread-restart-save-unseen", "the same; the file was not read", theirs},
	{"restart-save-team-samedate", "read; a teammate writes meanwhile, with the old length and date; the app starts again; then the first save", theirs},
	{"unread-restart-save-team-samedate", "the same; the file was not read", theirs},
}

// phaseCases are for a save that an old build made (0.5.0 to 0.5.2).
var phaseCases = []offlineCase{
	{"p-nojournal", "no journal", ours},
	{"p-queued", "queued", ours},
	{"p-queued-team", "queued; a teammate changed the file", theirs},
	{"p-queued-unseen", "queued; an unseen change with the old length and date", theirs},
	{"p-intent", "intent", ours},
	{"p-arming", "arming", ours},
	{"p-armed", "armed, not on the server", ours},
	{"p-armed-landed", "armed, on the server already", ours},
	{"p-committed", "committed", ours},
	{"p-committed-edited", "committed; a teammate edited it afterwards", after},
	{"p-settled", "settled", ours},
	{"p-waiting", "intent, waits for another Mac", ours},
	{"p-changed-writer", "intent, refused because of another Mac", ours},
	{"p-damaged", "the record is damaged", theirs},
}

type offlineRun struct {
	addr, exp, dir, truth, ctl, feed, db, redis, spool string
	cases                                              []offlineCase
	wait                                               time.Duration
	phased                                             bool
}

func offlineSaves(args []string) error {
	fs := flag.NewFlagSet("offline-saves", flag.ExitOnError)
	var r offlineRun
	fs.StringVar(&r.addr, "a", "127.0.0.1:21049", "")
	fs.StringVar(&r.exp, "a-export", "", "")
	fs.StringVar(&r.dir, "dir", "lab", "")
	fs.StringVar(&r.truth, "truth", "/mnt/t", "")
	fs.StringVar(&r.ctl, "offline", "http://127.0.0.1:21051/offline", "")
	fs.StringVar(&r.feed, "feed-ctl", "http://127.0.0.1:6381/feed", "")
	fs.StringVar(&r.db, "db", "/var/jm/a/metadata.db", "")
	fs.StringVar(&r.spool, "spool", "http://127.0.0.1:21050/spool", "")
	fs.StringVar(&r.redis, "redis", "", "")
	fs.DurationVar(&r.wait, "wait", 15*time.Second, "how long an upload may take")
	part := fs.String("part", "", "files, save, save2, phases or online")
	restart := fs.Bool("restart", false, "also the cases of a save after a start without a link")
	fs.BoolVar(&r.phased, "phases", false, "also the cases of an old record")
	_ = fs.Parse(args)
	r.cases = slices.Clone(offlineCases)
	if r.phased {
		for i := range r.cases {
			if r.cases[i].name == "compacted" { // an old record has no change time, which alone tells this from a change
				r.cases[i].want = theirs
			}
		}
		r.cases = append(r.cases, phaseCases...)
	} else {
		r.cases = append(r.cases, moreCases...)
		if *restart {
			r.cases = append(r.cases, restartCases...)
		}
	}
	switch *part {
	case "save2":
		return r.save2()
	case "files":
		return r.files()
	case "save":
		return r.save()
	case "phases":
		return r.phases()
	case "online":
		return r.online()
	}
	return fmt.Errorf("unknown part %q", *part)
}

func (c offlineCase) file() string { return c.name + ".txt" }
func (c offlineCase) is(part string) bool {
	return strings.Contains(c.name, part)
}

func oldText(n string) string  { return "old  text of " + n + "\n" }
func teamText(n string) string { return "TEAM text of " + n + "\n" } // as long as the old one
func ourText(n string) string  { return "OUR SAVE, made offline, of " + n + "\n" }

// refused is the note that the old build did not take the save of a case.
func (r *offlineRun) refused(c offlineCase) string {
	return filepath.Join(filepath.Dir(r.db), c.name+".refused")
}

func (r *offlineRun) at(name string) string { return filepath.Join(r.truth, r.dir, name) }

// files makes the old files before the app starts. 0.5.2 learns the blocks of a file
// only while no file is made in its folder.
func (r *offlineRun) files() error {
	for _, c := range r.cases {
		if c.is("big") {
			if err := r.bigFile(c); err != nil {
				return err
			}
			continue
		}
		f, err := os.Create(r.at(c.file()))
		if err != nil {
			return err
		}
		text := oldText(c.file())
		for i := range 4 { // four slices, which only a compaction joins
			if _, err := f.WriteString(text[len(text)*i/4 : len(text)*(i+1)/4]); err != nil {
				return err
			}
			if err := f.Sync(); err != nil {
				return err
			}
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	return nil
}

func (r *offlineRun) save() error {
	c, err := dial(r.addr, r.exp, r.dir)
	if err != nil {
		return err
	}
	defer c.v.Close()
	for _, f := range r.cases {
		for end := time.Now().Add(20 * time.Second); ; time.Sleep(200 * time.Millisecond) {
			if _, err = c.lookup(f.file()); err == nil {
				break
			} else if time.Now().After(end) {
				return fmt.Errorf("%s: %w", f.file(), err)
			}
		}
	}
	for range 5 { // the app learns the block lists on the way
		for _, f := range r.cases {
			if !f.is("unread") {
				if err := c.read(f.file()); err != nil {
					return fmt.Errorf("read %s: %w", f.file(), err)
				}
				if f.is("big") {
					if err := c.readAt(f.file(), chunk+8192); err != nil {
						return fmt.Errorf("read %s: %w", f.file(), err)
					}
				}
			}
		}
		time.Sleep(2 * time.Second)
	}
	if _, err := get(r.feed + "?on=0&mute=1"); err != nil { // the link is gone, and the app does not know it yet
		return err
	}
	if err := r.teammate("unseen"); err != nil {
		return err
	}
	if _, err := get(r.ctl + "?on=1"); err != nil {
		return err
	}
	if _, err := get(r.feed + "?on=0"); err != nil { // the app knows; its feed need not end for this lab
		return err
	}
	for _, f := range r.cases {
		if f.is("twice") {
			if err := saveOver(c, f.file(), "a first save, longer than the last one, of "+f.file()+"\n"); err != nil {
				return fmt.Errorf("first save of %s: %w", f.file(), err)
			}
		}
		if f.is("restart") {
			continue // save2
		}
		if err := saveOver(c, f.file(), ourText(f.file())); err != nil && r.phased && f.is("unread") {
			if err := os.WriteFile(r.refused(f), []byte(err.Error()), 0o644); err != nil { // 0.5.2 takes no such save at all
				return err
			}
		} else if err != nil {
			return fmt.Errorf("save of %s: %w", f.file(), err)
		}
	}
	return errors.Join(r.teammate("team"), r.compact())
}

// save2 is the saves after the app started again without a link.
func (r *offlineRun) save2() error {
	c, err := dial(r.addr, r.exp, r.dir)
	if err != nil {
		return err
	}
	defer c.v.Close()
	for _, f := range r.cases {
		if !f.is("restart") {
			continue
		}
		if err := saveOver(c, f.file(), ourText(f.file())); err != nil {
			return fmt.Errorf("save of %s after the start: %w", f.file(), err)
		}
	}
	return nil
}

func saveOver(c *client, name, text string) error {
	if err := c.put(name+".tmp", []byte(text), time.Time{}); err != nil {
		return err
	}
	return c.rename(name+".tmp", name)
}

// teammate changes the files of the cases whose name has part.
func (r *offlineRun) teammate(part string) error {
	for _, c := range r.cases {
		p := r.at(c.file())
		if !c.is(part) || part == "team" && c.is("unseen") {
			continue
		}
		old, err := os.Stat(p)
		if err != nil {
			return err
		}
		if c.is("team-rename") {
			if err = os.WriteFile(p+".team", []byte(teamText(c.file())), 0o644); err == nil {
				err = os.Rename(p+".team", p)
			}
		} else {
			var f *os.File
			if f, err = os.OpenFile(p, os.O_WRONLY, 0); err == nil {
				at := int64(0)
				if c.is("big") {
					at = chunk + 1<<20
				}
				_, err = f.WriteAt([]byte(teamText(c.file())), at)
				err = errors.Join(err, f.Close())
			}
		}
		if err == nil && (c.is("samedate") || c.is("unseen")) {
			err = os.Chtimes(p, old.ModTime(), old.ModTime())
		}
		if err != nil {
			return fmt.Errorf("teammate, %s: %w", c.file(), err)
		}
	}
	return nil
}

// compact writes the same bytes of an old file to other blocks.
func (r *offlineRun) compact() error {
	if out, err := exec.Command("juicefs", "compact", r.at("compacted.txt")).CombinedOutput(); err != nil { //nolint:gosec // the lab's own path
		return fmt.Errorf("compact: %w: %s", err, out)
	}
	opts, err := redis.ParseURL(r.redis)
	if err != nil {
		return err
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()
	var st unix.Stat_t
	if err := unix.Stat(r.at("compacted.txt"), &st); err != nil {
		return err
	}
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		n, err := rdb.LLen(context.Background(), fmt.Sprintf("c%d_0", st.Ino)).Result()
		if err == nil && n == 1 {
			return nil
		}
		if time.Now().After(end) {
			return fmt.Errorf("the old file still has %d slices: %w", n, err)
		}
	}
}

// phases changes the queued records of an old build to what it had written later. The
// first steps on the server are done as that build did them.
func (r *offlineRun) phases() error {
	db, err := sql.Open("sqlite", r.db)
	if err != nil {
		return err
	}
	defer db.Close()
	for _, c := range r.cases {
		if !c.is("p-") {
			continue
		}
		if err := r.phase(db, c); err != nil {
			return fmt.Errorf("%s: %w", c.name, err)
		}
	}
	return nil
}

func (r *offlineRun) phase(db *sql.DB, c offlineCase) error {
	name := r.dir + "/" + c.file()
	var id int64
	var sum, raw []byte
	var local, state string
	if err := db.QueryRow(`SELECT r.id, r.sha256, r.spool_file, r.drain_state, p.payload FROM spool_entries r
 JOIN spool_replacement_publications p ON p.spool_id=r.id WHERE r.nfs_path=? AND r.retired_by=0`, name).Scan(&id, &sum, &local, &state, &raw); err != nil {
		return fmt.Errorf("the old build kept no record: %w", err)
	}
	var p map[string]any
	if err := json.Unmarshal(raw, &p); err != nil || p["phase"] != "queued" || state != "ready" {
		return fmt.Errorf("the record is %v %v: %w", state, p["phase"], err)
	}
	stage := r.at(".juicemount-streaming-drain-replacement-" + p["operation_id"].(string))
	put := func(phase string) error {
		p["phase"] = phase
		if raw, err := json.Marshal(p); err != nil {
			return err
		} else if _, err = db.Exec(`UPDATE spool_replacement_publications SET phase=?, payload=? WHERE spool_id=?`, phase, raw, id); err != nil {
			return err
		}
		return nil
	}
	upload := func(land bool, receipt string) (ino uint64, _ error) {
		b, err := os.ReadFile(local)
		if err != nil {
			return 0, err
		}
		if err := os.WriteFile(stage, b, 0o644); err != nil {
			return 0, err
		}
		if fi, err := os.Stat(local); err != nil || os.Chtimes(stage, fi.ModTime(), fi.ModTime()) != nil {
			return 0, fmt.Errorf("date: %w", err)
		}
		var st unix.Stat_t
		if err := unix.Stat(stage, &st); err != nil {
			return 0, err
		}
		if land {
			if err := os.Rename(stage, r.at(c.file())); err != nil {
				return 0, err
			}
		}
		record, _ := json.Marshal(map[string]any{"phase": receipt, "image_sha256": hex.EncodeToString(sum),
			"stage": map[string]any{"inode": st.Ino, "length": st.Size}})
		p["record"] = string(record)
		return st.Ino, nil
	}
	var err error
	switch c.name {
	case "p-queued", "p-queued-team", "p-queued-unseen":
	case "p-nojournal":
		_, err = db.Exec(`UPDATE spool_entries SET replacement_publication_required=0 WHERE id=?;
 DELETE FROM spool_replacement_publications WHERE spool_id=?`, id, id)
	case "p-damaged":
		_, err = db.Exec(`UPDATE spool_entries SET replacement_witness=x'7b7d' WHERE id=?`, id)
	case "p-intent":
		err = errors.Join(os.WriteFile(stage, []byte("a part"), 0o644), put("intent"))
	case "p-waiting", "p-changed-writer":
		if err = put("intent"); err == nil {
			_, err = db.Exec(`INSERT INTO spool_replacement_dispositions(spool_id,operation_id,witness_sha256,journal_revision,journal_payload,state,observed_principal,observed_epoch,updated_at)
 VALUES(?,?,?,2,?,?,'mac-b',7,0)`, id, p["operation_id"], p["witness_sha256"], raw, map[bool]string{true: "waiting_writer", false: "writer_changed"}[c.name == "p-waiting"])
		}
		if err == nil && c.name == "p-waiting" {
			_, err = db.Exec(`UPDATE spool_entries SET wait_project=? WHERE id=?`, r.dir, id)
		}
	case "p-arming", "p-armed":
		if _, err = upload(false, "prepared"); err == nil {
			err = put(strings.TrimPrefix(c.name, "p-"))
		}
	case "p-armed-landed":
		if _, err = upload(true, "prepared"); err == nil {
			err = put("armed")
		}
	case "p-committed", "p-committed-edited":
		if _, err = upload(true, "committed"); err == nil {
			err = put("committed")
		}
		if err == nil && c.is("edited") {
			err = os.WriteFile(r.at(c.file()), []byte(teamText(c.file())), 0o644)
		}
	case "p-settled":
		var ino uint64
		if ino, err = upload(true, "committed"); err != nil {
			break
		}
		if err = put("settled"); err == nil {
			_, err = db.Exec(`UPDATE spool_entries SET drain_state='done' WHERE id=?; UPDATE entries SET local_only=0, inode=? WHERE path=?`, id, int64(ino), name)
		}
	default:
		err = errors.New("no such phase")
	}
	return err
}

// answer is what became of one save.
type answer struct {
	offlineCase
	ok     bool
	took   time.Duration
	name   string // what the teammate reads at the name
	copies []string
}

func (r *offlineRun) look(c offlineCase) (a answer) {
	a.offlineCase = c
	b, err := os.ReadFile(r.at(c.file()))
	if c.is("big") && len(b) == bigLen { // which version it is, in a few words
		if bytes.Contains(b[chunk:], []byte(teamText(c.file()))) {
			b = []byte(teamText(c.file()))
		} else {
			b = []byte(oldText(c.file()))
		}
	}
	if a.name = strings.TrimSpace(string(b)); err != nil {
		a.name = err.Error()
	}
	names, _ := filepath.Glob(r.at(c.name + " (conflict *"))
	kept := false
	for _, n := range names {
		if b, err := os.ReadFile(n); err == nil {
			a.copies = append(a.copies, filepath.Base(n))
			kept = kept || string(b) == ourText(c.file())
		}
	}
	switch c.want {
	case ours:
		a.ok = string(b) == ourText(c.file()) && len(names) == 0
	case after:
		a.ok = string(b) == teamText(c.file())
	default:
		other := teamText(c.file())
		if !c.is("team") && !c.is("unseen") {
			other = oldText(c.file())
		}
		a.ok = string(b) == other && kept
	}
	return a
}

func (r *offlineRun) online() error {
	c, err := dial(r.addr, r.exp, r.dir)
	if err != nil {
		return err
	}
	defer c.v.Close()
	if _, err := get(r.feed + "?on=1"); err != nil {
		return err
	}
	if _, err := get(r.ctl + "?on=0"); err != nil {
		return err
	}
	r.cases = slices.DeleteFunc(r.cases, func(f offlineCase) bool {
		why, err := os.ReadFile(r.refused(f))
		if err == nil {
			fmt.Fprintf(os.Stderr, "%s: the old build refused the save: %s\n", f.what, why)
		}
		return err == nil
	})
	start := time.Now()
	got := make([]answer, len(r.cases))
	// The kernel of this client knows a file for a minute after a teammate replaced it, and
	// the upload waits for that before it puts the save beside the new one.
	for left := true; left && time.Since(start) < kernelNames+r.wait; time.Sleep(200 * time.Millisecond) {
		left = false
		for i, f := range r.cases {
			if !got[i].ok {
				if got[i] = r.look(f); got[i].ok {
					got[i].took = time.Since(start)
				}
				left = left || !got[i].ok && (f.is("team-rename") || time.Since(start) < r.wait)
			}
		}
	}
	time.Sleep(3 * time.Second) // nothing changes any more
	failed := 0
	verdict := func(ok bool) string {
		if ok {
			return "ok"
		}
		failed++
		return "**FAILS**"
	}
	fmt.Printf("| case | after | the teammate reads | copies | this Mac | result |\n|---|---|---|---|---|---|\n")
	for i, f := range r.cases {
		now := r.look(f)
		took := "never"
		if got[i].ok {
			took = fmt.Sprintf("%.1f s", got[i].took.Seconds())
		}
		mac, here := r.here(c, now)
		fmt.Printf("| %s | %s | %s | %d | %s | %s |\n", f.what, took, now.name, len(now.copies), mac, verdict(got[i].ok && now.ok && here))
	}
	for _, name := range []string{"read.txt", "twice.txt"} {
		text := "THE NEXT SAVE, online, of " + name + "\n"
		err := saveOver(c, name, text)
		var b []byte
		for end := time.Now().Add(r.wait); err == nil && string(b) != text && time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
			b, _ = os.ReadFile(r.at(name))
		}
		fmt.Printf("| the next save over %s, online: %v | | %s | | | %s |\n", name, err, bytes.TrimSpace(b), verdict(string(b) == text))
	}
	if failed > 0 {
		waiting, _ := get(r.spool)
		fmt.Fprintln(os.Stderr, waiting)
		return fmt.Errorf("%d rows fail", failed)
	}
	return nil
}

// here says whether this Mac shows what the teammate has, under every name.
func (r *offlineRun) here(c *client, now answer) (string, bool) {
	var last string
	for range 25 {
		last = "the same"
		for _, name := range append([]string{now.file()}, now.copies...) {
			there, _ := os.ReadFile(r.at(name))
			there = there[:min(len(there), 64<<10)] // what one READ brings
			if b, err := c.bytes(name); err != nil {
				last = fmt.Sprintf("%s: %v", name, err)
			} else if !bytes.Equal(b, there) {
				last = fmt.Sprintf("%s: %s", name, bytes.TrimSpace(b))
			}
		}
		if last == "the same" {
			return last, true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return last, false
}

// bytes reads a small file.
func (c *client) bytes(name string) ([]byte, error) {
	fh, err := c.lookup(name)
	if err != nil {
		return nil, err
	}
	r, err := c.call(&struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{header(nfsc.NFSProc3Read), fh, 0, 64 << 10})
	if err != nil {
		return nil, err
	}
	if has, err := xdr.ReadUint32(r); err != nil {
		return nil, err
	} else if has == 1 {
		var a nfsc.Fattr
		if err := xdr.Read(r, &a); err != nil {
			return nil, err
		}
	}
	if _, err := io.CopyN(io.Discard, r, 8); err != nil { // the count and the end of the file
		return nil, err
	}
	return xdr.ReadOpaque(r)
}

const (
	chunk  = 64 << 20
	bigLen = chunk + 3<<20
)

// bigFile makes a file of two chunks whose lists have writes over writes.
func (r *offlineRun) bigFile(c offlineCase) error {
	f, err := os.Create(r.at(c.file()))
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(bytes.Repeat([]byte("old "), bigLen/4)); err != nil {
		return err
	}
	for i, off := range []int64{5, 1 << 20, chunk - 7, chunk + 4096, chunk + 4000} { // also over the border of the chunks
		if err := f.Sync(); err != nil {
			return err
		}
		if _, err := f.WriteAt(bytes.Repeat([]byte{byte('a' + i)}, 9000), off); err != nil {
			return err
		}
	}
	return f.Sync()
}

func (c *client) readAt(name string, off uint64) error {
	fh, err := c.lookup(name)
	if err != nil {
		return err
	}
	_, err = c.call(&struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{header(nfsc.NFSProc3Read), fh, off, 64 << 10})
	return err
}
