package manager

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/voltrash"
)

// The daily look for overwritten blocks.
//
// `juicemount-manager blocks check` finds stored blocks that were written
// over (blockversions.go), but only when somebody runs it, and after 8 days
// the right content has left. So the Manager looks by itself once a day and
// the Overview's Data safety card says what it found. It changes nothing.
//
// Each look reads the names of all versions in the bucket: the object store
// has no list of what is new, and any block can be written over at any time.

const (
	// blockLookStartWait: no look in the first minutes after a start, when
	// everything else starts too.
	blockLookStartWait = 10 * time.Minute
	// blockLookRetry: the wait after a look that failed, was cut off by a
	// restart, or could not be done.
	blockLookRetry = time.Hour
	// blockLookHour: looks run in the first night (the Manager's local time)
	// that is at least blockLookMinGap after the last one. The weekly compact
	// starts at 03:00.
	blockLookHour   = 1
	blockLookMinGap = 12 * time.Hour
	// blockLookAfterRestore: the look that shows what a restore did.
	blockLookAfterRestore = 2 * time.Minute
	// blockLookOld: without a finished look for so long, the card warns.
	blockLookOld = 3 * 24 * time.Hour
	blockLookMax = 20 * time.Hour
	// blockLookFiles: how many files the card names. The slices of at most
	// blockLookSlices blocks are looked up.
	blockLookFiles  = 20
	blockLookSlices = 20000
	// restoredBlocksKeep: a version that a restore replaced has left long
	// before that, so the note about the restore is of no use any more.
	restoredBlocksKeep = 60 * 24 * time.Hour
)

const (
	blockLookNone    = "none"        // no look has finished yet
	blockLookDone    = "done"        // the last look finished
	blockLookFailed  = "failed"      // the last look failed; an older result is kept
	blockLookOff     = "off"         // the bucket keeps no old versions: nothing to look at
	blockLookNoSetup = "unavailable" // no address or key of the object store
)

const restoreGuideURL = "https://github.com/lelanddutcher/juicemount/blob/main/server/RESTORE.md#bring-back-overwritten-blocks"

// blockLookResult is what one finished look found. Times are unix ms.
type blockLookResult struct {
	At     int64 `json:"at"`
	TookMs int64 `json:"took_ms"`
	blockCounts
	Overwritten int   `json:"overwritten"`
	First       int64 `json:"first,omitempty"` // the first and the last overwriting
	Last        int64 `json:"last,omitempty"`
	// KeepDays: days until the object store removes a replaced block, 0 =
	// never, -1 = could not be read.
	KeepDays int `json:"keep_days,omitempty"`
	// Files that use the blocks: some names, and how many there are.
	// FilesNote says why there are no names.
	Files     []string `json:"files,omitempty"`
	FileCount int      `json:"file_count,omitempty"`
	FilesNote string   `json:"files_note,omitempty"`
}

// blockLookState is kept in block-look.json beside the state file, so a
// restart neither forgets the result nor looks again at once.
type blockLookState struct {
	Started int64            `json:"started,omitempty"`
	Ended   int64            `json:"ended,omitempty"` // 0 while it runs, and after a restart cut it off
	Off     bool             `json:"off,omitempty"`
	Error   string           `json:"error,omitempty"`
	Result  *blockLookResult `json:"result,omitempty"`
}

// BlockLookSection is SafetySection.BlockLook.
type BlockLookSection struct {
	Status      string `json:"status"`
	Running     bool   `json:"running,omitempty"`
	LastLookAt  int64  `json:"last_look_at,omitempty"` // the last one that finished
	TookMs      int64  `json:"took_ms,omitempty"`
	Blocks      int    `json:"blocks,omitempty"`
	Overwritten int    `json:"overwritten,omitempty"`
	NextAt      int64  `json:"next_at,omitempty"`
	Detail      string `json:"detail,omitempty"`

	notes []SafetyWarning
}

type blockLooker struct {
	store     blockStore
	prefix    string // <volume>/chunks/
	metaURL   string // "" = files are not named
	stateFile string // "" = nothing is kept
	restored  string // see restoredBlocksFile
	now       func() time.Time
	started   time.Time
	wait      time.Duration // no look before started + wait

	mu      sync.Mutex
	st      blockLookState
	running bool
}

// newBlockLooker returns the looker for the volume of the Manager's
// environment. managerState is the Manager's state file.
func newBlockLooker(bucketURL, volName, ak, sk, metaURL, managerState string, now func() time.Time) *blockLooker {
	l := &blockLooker{
		store: blockStore{bucketURL: bucketURL, ak: ak, sk: sk, client: &http.Client{Timeout: 2 * time.Minute,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}},
		prefix: strings.Trim(volName, "/") + "/chunks/", metaURL: metaURL, restored: restoredBlocksFile(managerState), now: now, started: now(), wait: blockLookStartWait,
	}
	if d, err := time.ParseDuration(os.Getenv("JM_BLOCK_LOOK_WAIT")); err == nil && d > 0 { // for test/client-keys-lab
		l.wait = d
	}
	if managerState != "" {
		l.stateFile = filepath.Join(filepath.Dir(managerState), "block-look.json")
		if b, err := os.ReadFile(l.stateFile); err == nil {
			if err := json.Unmarshal(b, &l.st); err != nil {
				log.Printf("manager: %s is not readable (%v); the next look writes it new", l.stateFile, err)
				l.st = blockLookState{}
			}
		}
	}
	return l
}

func (l *blockLooker) configured() bool {
	return l.store.bucketURL != "" && l.prefix != "/chunks/" && l.store.ak != "" && l.store.sk != ""
}

// next is when the next look is due.
func (l *blockLooker) next() time.Time {
	at := l.started.Add(l.wait)
	last := time.UnixMilli(max(l.st.Started, l.st.Ended)).In(l.now().Location())
	if l.st.Started == 0 || last.After(l.now().Add(time.Hour)) { // never, or the clock was wrong then
		return at
	}
	due := last.Add(blockLookRetry)
	if l.st.Ended != 0 && l.st.Error == "" && !l.st.Off {
		from := last.Add(blockLookMinGap)
		due = time.Date(from.Year(), from.Month(), from.Day(), blockLookHour, 0, 0, 0, from.Location())
		if due.Before(from) {
			due = time.Date(from.Year(), from.Month(), from.Day()+1, blockLookHour, 0, 0, 0, from.Location())
		}
	}
	// After a restore the card must not go on for a day.
	if l.restored != "" && l.st.Result != nil && l.st.Result.Overwritten > 0 {
		if st, err := os.Stat(l.restored); err == nil && st.ModTime().After(last) {
			if soon := st.ModTime().Add(min(l.wait, blockLookAfterRestore)); soon.Before(due) {
				due = soon
			}
		}
	}
	if due.Before(at) {
		return at
	}
	return due
}

// run looks once a day until ctx ends.
func (l *blockLooker) run(ctx context.Context) {
	if !l.configured() {
		return
	}
	tick := time.NewTicker(min(l.wait, time.Minute))
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		l.mu.Lock()
		due := !l.now().Before(l.next())
		l.mu.Unlock()
		if due {
			l.look(ctx)
		}
	}
}

// look does one look, unless one runs already, and keeps the result.
func (l *blockLooker) look(ctx context.Context) {
	l.mu.Lock()
	if l.running {
		l.mu.Unlock()
		return
	}
	l.running = true
	l.st.Started, l.st.Ended = l.now().UnixMilli(), 0
	l.saveLocked()
	l.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, blockLookMax)
	defer cancel()
	r, err := l.find(ctx)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.running = false
	if errors.Is(err, context.Canceled) {
		return // the Manager stops
	}
	l.st.Ended, l.st.Error, l.st.Off = l.now().UnixMilli(), "", errors.Is(err, errNoBlockVersions)
	switch {
	case l.st.Off:
	case err != nil:
		l.st.Error = err.Error()
		log.Printf("manager: the look for overwritten blocks failed: %v", err)
	default:
		r.At, r.TookMs = l.st.Ended, l.st.Ended-l.st.Started
		l.st.Result = r
		log.Printf("manager: looked at %d stored blocks in %s: %d overwritten", r.Blocks, time.Duration(r.TookMs)*time.Millisecond, r.Overwritten)
	}
	l.saveLocked()
}

func (l *blockLooker) saveLocked() {
	if l.stateFile == "" {
		return
	}
	b, err := json.Marshal(l.st)
	if err == nil {
		err = writeFileAtomic0600(l.stateFile, b)
	}
	if err != nil {
		log.Printf("manager: could not save %s: %v", l.stateFile, err)
	}
}

var errNoBlockVersions = errors.New("the bucket keeps no old versions")

func (l *blockLooker) find(ctx context.Context) (*blockLookResult, error) {
	on, err := bucketVersioned(ctx, l.store.client, l.store.bucketURL, l.store.ak, l.store.sk)
	if err != nil {
		return nil, err
	}
	if !on {
		return nil, errNoBlockVersions
	}
	r := &blockLookResult{}
	ids := map[uint64]bool{}
	// The object store is as long idle as it was busy with the last page.
	rest := func(took time.Duration) {
		select {
		case <-ctx.Done():
		case <-time.After(took):
		}
	}
	r.blockCounts, err = l.store.scan(ctx, l.prefix, readRestoredBlocks(l.restored), rest, func(h blockHistory) error {
		if h.back || len(h.changes) == 0 {
			return nil
		}
		r.Overwritten++
		first, last := h.changes[0].Modified.UnixMilli(), h.changes[len(h.changes)-1].Modified.UnixMilli()
		if r.First == 0 || first < r.First {
			r.First = first
		}
		r.Last = max(r.Last, last)
		num, _, _ := strings.Cut(h.Key[strings.LastIndex(h.Key, "/")+1:], "_")
		if id, err := strconv.ParseUint(num, 10, 64); err == nil && len(ids) < blockLookSlices {
			ids[id] = true
		}
		return nil
	})
	if err != nil || r.Overwritten == 0 {
		return r, err
	}
	if r.KeepDays, err = l.store.keepDays(ctx, l.prefix); err != nil {
		r.KeepDays = -1
	}
	r.Files, r.FileCount, err = l.files(ctx, ids)
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case err != nil:
		r.FilesNote = "The files could not be looked up (" + err.Error() + ")."
	case r.FileCount == 0:
		r.FilesNote = "No file uses these blocks now."
	}
	return r, nil
}

func (l *blockLooker) files(ctx context.Context, ids map[uint64]bool) ([]string, int, error) {
	if l.metaURL == "" {
		return nil, 0, errors.New("the Manager has no address of the metadata")
	}
	v, err := voltrash.OpenView(l.metaURL)
	if err != nil {
		return nil, 0, err
	}
	defer v.Close()
	return v.FilesOf(ctx, ids, blockLookFiles)
}

// section is what the Overview shows.
func (l *blockLooker) section() BlockLookSection {
	if !l.configured() {
		return BlockLookSection{Status: blockLookNoSetup}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	s := BlockLookSection{Status: blockLookNone, Running: l.running, Detail: l.st.Error, NextAt: l.next().UnixMilli()}
	r := l.st.Result
	if r != nil {
		s.Status, s.LastLookAt, s.TookMs, s.Blocks, s.Overwritten = blockLookDone, r.At, r.TookMs, r.Blocks, r.Overwritten
	}
	switch {
	case l.st.Off:
		s.Status = blockLookOff
	case l.st.Error != "":
		s.Status = blockLookFailed
	}
	if r != nil && r.Overwritten > 0 {
		s.notes = append(s.notes, overwrittenWarning(r, now))
	}
	old := r != nil && now.Sub(time.UnixMilli(r.At)) > blockLookOld
	switch {
	case s.Status == blockLookFailed:
		w := SafetyWarning{Code: "block_look_failed", Level: safetyInfo, Message: "The last look for overwritten blocks failed: " + l.st.Error + ". The Manager tries again every hour."}
		if old || r == nil {
			w.Level = safetyWarn
		}
		if r != nil {
			w.Message += " The last one that finished was " + humanAge(now.Sub(time.UnixMilli(r.At))) + " ago."
		}
		s.notes = append(s.notes, w)
	case old && s.Status == blockLookDone && !l.running:
		s.notes = append(s.notes, SafetyWarning{Code: "block_look_old", Level: safetyWarn, Message: "The last look for overwritten blocks finished " +
			humanAge(now.Sub(time.UnixMilli(r.At))) + " ago. The Manager looks once a day, but not in the first 10 minutes after it starts. If it restarts again and again, look at its log."})
	}
	return s
}

func overwrittenWarning(r *blockLookResult, now time.Time) SafetyWarning {
	w := SafetyWarning{Code: "blocks_overwritten", Level: safetyCritical, Items: r.Files, Link: restoreGuideURL, LinkText: "Bring back overwritten blocks (server/RESTORE.md)"}
	minute := func(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04") }
	what, them := fmt.Sprintf("%d stored blocks were written over", r.Overwritten), "them"
	if r.Overwritten == 1 {
		what, them = "1 stored block was written over", "it"
	}
	when := " on " + minute(r.First) + " UTC"
	if minute(r.First) != minute(r.Last) {
		when = " between " + minute(r.First) + " and " + minute(r.Last) + " UTC"
	}
	until := "The content from before is kept, but it could not be read for how long."
	if r.KeepDays == 0 {
		until = "The content from before can be brought back at any time."
	} else if r.KeepDays > 0 {
		first, last := keptUntil(time.UnixMilli(r.First), r.KeepDays), keptUntil(time.UnixMilli(r.Last), r.KeepDays)
		until = "The content from before can be brought back until " + first
		if first != last {
			until += " (for the last ones until " + last + ")"
		}
		until += ". After that it is gone for good."
		if last < now.UTC().Format("2006-01-02") {
			until = "The content from before could be brought back until " + last + ". Look again with the command in the guide."
		}
	}
	w.Message = what + when + ". A file that uses " + them + " can read wrong. " + until +
		" The Manager changes nothing by itself. What to do: in Principals, revoke the computer that did it; in Maintenance, set Compact to Off; then follow the guide."
	switch {
	case r.FilesNote != "":
		w.Message += " " + r.FilesNote
	case r.FileCount > len(r.Files):
		w.Message += fmt.Sprintf(" %d files use %s. The first %d:", r.FileCount, them, len(r.Files))
	default:
		w.Message += " Files that use " + them + ":"
	}
	return w
}

// addBlockLook adds the look to the card. On an encrypted volume a block that
// is sent again looks like one that was written over.
func (s *SafetySection) addBlockLook(b BlockLookSection, encrypted bool) {
	s.BlockLook = &b
	for _, n := range b.notes {
		if encrypted && n.Code == "blocks_overwritten" {
			n.Level = safetyWarn
			n.Message = "This volume is encrypted, so a block that was sent twice after a lost connection looks the same as one that was written over, and is right. Open the files before you do anything. " + n.Message
		}
		s.Warnings = append(s.Warnings, n)
	}
}

// What `blocks restore` put back.
//
// Once the first content of a restored block has left, the block looks like
// one that was written over at the time of the restore. So the command writes
// down which version it made, one "<block> <version>" a line, and the look
// (and `blocks check`) counts everything up to that version as settled.

func restoredBlocksFile(managerState string) string {
	if managerState == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(managerState), "blocks-restored.txt")
}

func addRestoredBlock(file, key, version string) error {
	switch {
	case file == "":
		return errors.New("the Manager has no state folder (JM_STATE_FILE)")
	case version == "":
		return errors.New("the object store did not name the new version")
	}
	f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(key + " " + version + "\n") // one write: whole lines also from two commands
	return errors.Join(err, f.Close())
}

// readRestoredBlocks returns block name -> the version of its last restore.
func readRestoredBlocks(file string) map[string]string {
	out := map[string]string{}
	if file == "" {
		return out
	}
	f, err := os.Open(file)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			log.Printf("manager: could not read %s: %v", file, err)
		}
		return out
	}
	defer f.Close()
	if st, err := f.Stat(); err == nil && time.Since(st.ModTime()) > restoredBlocksKeep {
		os.Remove(file)
		return out
	}
	lines := bufio.NewScanner(f)
	for lines.Scan() {
		if key, version, ok := strings.Cut(lines.Text(), " "); ok && version != "" {
			out[key] = version
		}
	}
	if err := lines.Err(); err != nil {
		log.Printf("manager: could not read all of %s: %v", file, err)
	}
	return out
}
