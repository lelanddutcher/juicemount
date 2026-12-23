package nfs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/vfs"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

func TestControlTagConstantsMatchJuiceFS(t *testing.T) {
	if jfsControlTagged != vfs.JMControlTagged || jfsControlTagMark != vfs.JMControlTagMark || jfsControlTagHead != vfs.JMControlTagHead {
		t.Fatal("the message id constants differ from the bundled juicefs")
	}
}

// macControl plays a control file on macOS: juicefs keeps one buffer for this
// process and drops it at the FLUSH of the last close. childHolds makes a
// child share the descriptor over the next closes: the FLUSH is then the
// child's, and the buffer stays.
type macControl struct {
	mu         sync.Mutex
	ids        bool // patch 0044: a write at 0 empties the buffer, answers repeat ids
	buf        []byte
	childHolds int
	// answer makes the answer to a message (without its id).
	answer func(cmd uint32, body []byte) []byte
	// garble, when set, changes what the buffer gets for a message.
	garble func(cmd uint32, reply []byte) []byte
	seen   []uint32
}

type macControlFD struct {
	c   *macControl
	pos int64
}

func (c *macControl) client(t *testing.T) *jfsControl {
	ctl := newJFSControl(t.TempDir())
	ctl.replyTimeout = 2 * time.Second
	ctl.testOpen = func() (controlFile, uint64, error) { return &macControlFD{c: c}, 1, nil }
	return ctl
}

func (f *macControlFD) Write(p []byte) (int, error) {
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	if f.c.ids && f.pos == 0 {
		f.c.buf = nil
	}
	f.pos += int64(len(p))
	cmd, body := binary.BigEndian.Uint32(p), p[8:]
	f.c.buf = append(f.c.buf, p...)
	var reply []byte
	switch tagged := cmd&jfsControlTagged != 0; {
	case tagged && f.c.ids:
		var a []byte
		if cmd &^= jfsControlTagged; cmd != 0 {
			f.c.seen = append(f.c.seen, cmd)
			a = f.c.answer(cmd, body[8:])
		}
		reply = append([]byte{jfsControlTagMark}, body[:8]...)
		reply = append(binary.BigEndian.AppendUint32(reply, uint32(len(a))), a...)
	case tagged:
		reply = []byte{byte(syscall.EINVAL)}
	case cmd == jfsMsgReserveInodes && binary.BigEndian.Uint32(body) == 0:
		reply = append([]byte{byte(syscall.EINVAL)}, make([]byte, 12)...)
	default:
		f.c.seen = append(f.c.seen, cmd)
		reply = f.c.answer(cmd, body)
	}
	if f.c.garble != nil && cmd != 0 && cmd&jfsControlTagged == 0 {
		reply = f.c.garble(cmd, reply)
	}
	f.c.buf = append(f.c.buf, reply...)
	return len(p), nil
}

func (f *macControlFD) ReadAt(p []byte, off int64) (int, error) {
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	if off >= int64(len(f.c.buf)) {
		return 0, io.EOF
	}
	return copy(p, f.c.buf[off:]), nil
}

func (f *macControlFD) Read(p []byte) (int, error) {
	n, err := f.ReadAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *macControlFD) Close() error {
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	if f.c.childHolds > 0 {
		f.c.childHolds--
		return nil
	}
	f.c.buf = nil
	return nil
}

// Each message of the app, sent right after an exchange whose descriptor a
// child shared, gets its own answer: from the bundled juicefs and from one
// before patch 0044.
func TestControlAnswerIsTheOneToTheMessage(t *testing.T) {
	const rounds = 400
	for _, ids := range []bool{true, false} {
		t.Run(fmt.Sprintf("ids=%v", ids), func(t *testing.T) {
			next, n := uint64(1000), 0
			fake := &macControl{ids: ids}
			fake.answer = func(cmd uint32, body []byte) []byte {
				switch cmd {
				case jfsMsgReserveInodes:
					k := binary.BigEndian.Uint32(body)
					r := binary.BigEndian.AppendUint64([]byte{0}, next)
					next += uint64(k)
					return binary.BigEndian.AppendUint32(r, k)
				case jfsMsgMkdirInode:
					return []byte{byte(n % 2 * int(syscall.EEXIST))}
				case jfsMsgReleaseInodes:
					return binary.BigEndian.AppendUint32([]byte{0}, binary.BigEndian.Uint32(body[8:]))
				case jfsMsgCreateFiles:
					return binary.BigEndian.AppendUint64([]byte{jfsCreateFilesReplyMarker, 0, 0, 1, 0}, binary.BigEndian.Uint64(body[10:]))
				case jfsMsgPinCache: // SETCAP: the cap asked for
					return append(append([]byte{0}, body[1:9]...), make([]byte, 16)...)
				case jfsMsgLinkPolicy:
					if len(body) < 12 {
						return []byte{byte(syscall.EINVAL)}
					}
					return append([]byte{0}, body[1:]...)
				case jfsMsgRefreshInode: // the length names the file
					return append([]byte{0, jfsRefreshKernelAccepted}, append(append([]byte(nil), body[1:9]...), make([]byte, 8)...)...)
				}
				return []byte{byte(syscall.EINVAL)}
			}
			ctl := fake.client(t)
			pins := &JFSBlockPinner{c: ctl}
			for _, k := range []struct {
				name string
				ask  func(i int) error
			}{
				{"reserve", func(i int) error {
					want := next
					first, count, err := ctl.reserveInodes(uint32(1 + i%5))
					if err != nil || first != want || count != uint32(1+i%5) {
						return fmt.Errorf("%d from %d, want %d: %v", count, first, want, err)
					}
					return nil
				}},
				{"mkdir", func(i int) error {
					n = i
					err := ctl.mkdirInode(1, "d", 0o755, uint64(i))
					if (i%2 == 0) != (err == nil) || err != nil && !errors.Is(err, syscall.EEXIST) {
						return fmt.Errorf("folder %d: %v", i, err)
					}
					return nil
				}},
				{"release", func(i int) error {
					if got, err := ctl.releaseInodes(5, uint32(1+i%7), time.Second); err != nil || got != uint32(1+i%7) {
						return fmt.Errorf("%d released: %v", got, err)
					}
					return nil
				}},
				{"create files", func(i int) error {
					got, err := ctl.createFiles([]jfsNewFile{{parent: 1, preIno: uint64(i + 1), name: "f", data: []byte("x")}})
					if err != nil || got[0].err != nil || got[0].ino != uint64(i+1) {
						return fmt.Errorf("file %d: %+v, %v", i+1, got, err)
					}
					return nil
				}},
				{"pin", func(i int) error {
					if got, _, _, err := pins.SetCapacity(int64(i + 1)); err != nil || got != int64(i+1) {
						return fmt.Errorf("capacity %d: %v", got, err)
					}
					return nil
				}},
				{"link policy", func(i int) error {
					p := jfsLinkPolicy{GetTimeout: time.Duration(i+1) * time.Second, PutTimeout: time.Second, HasPrefetchWorkers: true}
					if got, err := linkPolicyOver(ctl, &p); err != nil || got != p {
						return fmt.Errorf("%+v: %v", got, err)
					}
					return nil
				}},
				{"refresh", func(i int) error {
					if _, length, _, err := ctl.refreshInode(uint64(i+1), time.Second); err != nil || length != uint64(i+1) {
						return fmt.Errorf("length %d for file %d: %v", length, i+1, err)
					}
					return nil
				}},
			} {
				wrong := 0
				for i := 0; i < rounds; i++ {
					fake.mu.Lock()
					fake.childHolds = i % 3 // also over two closes in a row
					fake.mu.Unlock()
					if err := k.ask(i); err != nil {
						if wrong++; wrong == 1 {
							t.Errorf("%s, exchange %d: %v", k.name, i, err)
						}
					}
				}
				if wrong > 0 {
					t.Errorf("%s: %d of %d answers wrong", k.name, wrong, rounds)
				}
			}
		})
	}
}

// An answer that does not fit its message is "unknown" for every message:
// never "done", "refused", "not supported" or a number.
func TestControlAnswerThatDoesNotFitIsUnknown(t *testing.T) {
	odd := map[string][]byte{
		"nothing but zeros":        make([]byte, 64),
		"not supported":            {byte(syscall.ENOTSUP)},
		"unknown message":          {byte(syscall.EINVAL)},
		"the name exists":          {byte(syscall.EEXIST)},
		"a create-files answer":    append([]byte{jfsCreateFilesReplyMarker, 0, 0, 1, 0}, u64(77)...),
		"an answer to another one": append(append([]byte{jfsControlTagMark}, u64(1)...), 0, 0, 0, 1, 0),
	}
	for name, bytesInstead := range odd {
		t.Run(name, func(t *testing.T) {
			fake := &macControl{ids: true, answer: func(uint32, []byte) []byte { return []byte{0} },
				garble: func(uint32, []byte) []byte { return bytesInstead }}
			ctl := fake.client(t)
			pins := &JFSBlockPinner{c: ctl}
			check := func(kind string, err error) {
				t.Helper()
				var unknown *errControlUnknown
				if !errors.As(err, &unknown) {
					t.Errorf("%s: %v, want an unknown outcome", kind, err)
				}
				var errno syscall.Errno
				if errors.As(err, &errno) || errors.Is(err, errControlUnsupported) || errors.Is(err, pin.ErrBlockPinUnsupported) {
					t.Errorf("%s: %v reads as an answer of juicefs", kind, err)
				}
			}
			_, _, err := ctl.reserveInodes(8)
			check("reserve", err)
			check("mkdir", ctl.mkdirInode(1, "d", 0o755, 7))
			_, err = ctl.releaseInodes(5, 1, time.Second)
			check("release", err)
			_, err = ctl.createFiles([]jfsNewFile{{parent: 1, preIno: 7, name: "f"}})
			check("create files", err)
			var refused *errCreateFilesRefused
			if errors.As(err, &refused) {
				t.Error("create files: read as nothing written")
			}
			check("pin start", pins.Start(5, 1))
			check("pin cancel", pins.Cancel(5))
			_, err = linkPolicyOver(ctl, nil)
			check("link policy", err)
			_, _, _, err = ctl.refreshInode(5, time.Second)
			check("refresh", err)
			// The next good answer counts again.
			fake.garble = nil
			if err := ctl.mkdirInode(1, "d", 0o755, 7); err != nil {
				t.Errorf("after the odd answers: %v", err)
			}
		})
	}
}

// Without ids an answer cannot show that it is ours, but a marker or a count
// can show that it is not.
func TestControlOddAnswersWithoutIDs(t *testing.T) {
	var reply []byte
	ctl := newJFSControl(t.TempDir())
	ctl.testLocked = func([]byte, int) ([]byte, error) { return reply, nil }
	var unknown *errControlUnknown
	var refused *errCreateFilesRefused
	one := []jfsNewFile{{parent: 1, preIno: 7, name: "f"}}
	for _, r := range [][]byte{{0}, {byte(syscall.ENOTSUP)}, {17}, {jfsCreateFilesReplyMarker, 0, 0, 2, 0}} {
		reply = r
		if _, err := ctl.createFiles(one); !errors.As(err, &unknown) || errors.As(err, &refused) {
			t.Errorf("create files answered %x: %v, want unknown", r, err)
		}
	}
	reply = []byte{byte(syscall.EINVAL)}
	if _, err := ctl.createFiles(one); !errors.As(err, &refused) || !errors.Is(err, errControlUnsupported) {
		t.Errorf("a juicefs without the message: %v", err)
	}
	for _, r := range [][2]uint64{{100, 9}, {0, 8}, {1, 8}, {1 << 63, 8}, {1<<63 - 4, 8}} {
		reply = binary.BigEndian.AppendUint32(append([]byte{0}, u64(r[0])...), uint32(r[1]))
		if first, n, err := ctl.reserveInodes(8); !errors.As(err, &unknown) || first != 0 || n != 0 {
			t.Errorf("%d numbers from %d: %d, %d, %v", r[1], r[0], first, n, err)
		}
	}
	reply = []byte{0, 0, 0, 0, 9}
	if _, err := ctl.releaseInodes(5, 8, time.Second); !errors.As(err, &unknown) {
		t.Errorf("9 of 8 numbers given back: %v", err)
	}
}

// brokenControlFD fails each write or each read with an errno of the kernel.
type brokenControlFD struct{ write, read error }

func (f brokenControlFD) Write(p []byte) (int, error)       { return len(p), f.write }
func (f brokenControlFD) Read([]byte) (int, error)          { return 0, f.read }
func (f brokenControlFD) ReadAt([]byte, int64) (int, error) { return 0, f.read }
func (f brokenControlFD) Close() error                      { return nil }

// An errno of the kernel for the control file is not an answer of juicefs.
func TestControlFileErrorsAreNotAnswers(t *testing.T) {
	for _, eno := range []syscall.Errno{syscall.ENOENT, syscall.EINVAL, syscall.ENOTSUP, syscall.ENOSYS, syscall.ESRCH, syscall.EEXIST} {
		ctl := newJFSControl(t.TempDir())
		ctl.testOpen = func() (controlFile, uint64, error) {
			return nil, 0, &os.PathError{Op: "open", Path: ".control", Err: eno}
		}
		pins := &JFSBlockPinner{c: ctl}
		_, _, rerr := ctl.reserveInodes(1)
		_, _, _, ferr := ctl.refreshInode(5, time.Second)
		_, lerr := linkPolicyOver(ctl, nil)
		for kind, err := range map[string]error{"reserve": rerr, "mkdir": ctl.mkdirInode(1, "d", 0o755, 9), "refresh": ferr,
			"pin cancel": pins.Cancel(5), "link policy": lerr} {
			var notSent *errControlNotSent
			if !errors.As(err, &notSent) || errors.Is(err, eno) || errors.Is(err, errControlUnsupported) {
				t.Errorf("%s with an open that gives %v: %v", kind, eno, err)
			}
		}
		for _, f := range []brokenControlFD{{write: eno}, {read: eno}} {
			ctl.testOpen = func() (controlFile, uint64, error) { return f, 1, nil }
			for _, tagged := range []bool{true, false} {
				// The message left, wholly or in part.
				ctl.wire = jfsControlWire{known: true, tagged: true, dev: 1}
				if !tagged {
					ctl.wire.known = false // the first question fails: nothing left
				}
				err := ctl.mkdirInode(1, "d", 0o755, 9)
				var unknown *errControlUnknown
				if errors.As(err, &unknown) != tagged || !controlUnanswered(err) || errors.Is(err, eno) {
					t.Errorf("a control file with %+v: %v", f, err)
				}
			}
		}
	}
}

// lateControlFD answers the read that comes after the first few.
type lateControlFD struct {
	brokenControlFD
	early int
}

func (f *lateControlFD) Read(p []byte) (int, error) {
	if f.early--; f.early >= 0 {
		return 0, io.EOF
	}
	return copy(p, "a"), nil
}

// An answer that is a moment late is read soon: the pauses start short. The
// best of many tries, so that a busy machine does not count.
func TestControlLateAnswerIsReadSoon(t *testing.T) {
	best := time.Hour
	for i := 0; i < 50; i++ {
		start := time.Now()
		r, err := readControl(&lateControlFD{early: 4}, 1, func([]byte) int { return 1 }, start.Add(time.Minute))
		if err != nil || string(r) != "a" {
			t.Fatalf("read %q, %v", r, err)
		}
		best = min(best, time.Since(start))
	}
	if best > 8*time.Millisecond { // 1.5 ms of pauses; 15 ms when they start at 1 ms
		t.Fatalf("four early reads cost %v", best)
	}
}

// A range that juicefs gave before is not used again.
func TestDirInodePoolRefusesARangeItHad(t *testing.T) {
	var first, released atomic.Uint64 // the pool refills in the background
	first.Store(5000)
	ctl := newJFSControl(t.TempDir())
	ctl.testLocked = func(msg []byte, _ int) ([]byte, error) {
		if binary.BigEndian.Uint32(msg) == jfsMsgReleaseInodes {
			released.Add(1)
			return []byte{0, 0, 0, 0, 1}, nil
		}
		return binary.BigEndian.AppendUint32(append([]byte{0}, u64(first.Load())...), dirInodeBatch), nil
	}
	p := newDirInodePool(ctl)
	taken := map[uint64]bool{}
	for i := 0; i < dirInodeBatch; i++ {
		ino, ok := p.take(5 * time.Second)
		if !ok || taken[ino] {
			t.Fatalf("number %d: %d, %v (given before: %v)", i, ino, ok, taken[ino])
		}
		taken[ino] = true
	}
	for _, again := range []uint64{5000, 5000 + dirInodeBatch - 1, 5000 - dirInodeBatch + 1} {
		first.Store(again)
		p.mu.Lock()
		p.retryAt = time.Time{}
		p.mu.Unlock()
		if ino, ok := p.take(time.Second); ok {
			t.Fatalf("took %d of a range that starts at %d", ino, again)
		}
	}
	if released.Load() != 0 {
		t.Error("gave numbers back that an earlier range holds")
	}
	first.Store(9000)
	p.mu.Lock()
	p.retryAt = time.Time{}
	p.mu.Unlock()
	if ino, ok := p.take(5 * time.Second); !ok || ino != 9000 {
		t.Fatalf("a new range: %d, %v", ino, ok)
	}
}

// The false conflict copy: juicefs creates the file, and the app cannot read
// the answer. The upload ends as done, with one file and one number, and the
// direct way stays on.
func TestDrainDirectBadAnswerMakesNoConflictCopy(t *testing.T) {
	for name, bad := range map[string][]byte{
		"an old number":   append([]byte{0}, make([]byte, 12)...),
		"an old no":       {byte(syscall.ENOTSUP)},
		"the wrong count": {jfsCreateFilesReplyMarker, 0, 0, 9, 0},
	} {
		t.Run(name, func(t *testing.T) {
			fixConflictClock(t)
			spool, d := newTestDrainer(t, DrainerConfig{})
			fake := withFakeCreateFiles(t, d)
			// The file is created with a number of the server, as juicefs
			// does with the one the row recorded.
			var made uint64
			fake.after = func(_ int, f jfsNewFile, c *jfsCreated) { made = c.ino }
			ctl := newJFSControl(d.fuseRoot)
			ctl.testLocked = func(msg []byte, _ int) ([]byte, error) { return bad, nil }
			real := fake.send
			calls := 0
			d.direct.send = func(files []jfsNewFile) ([]jfsCreated, error) {
				calls++
				if calls > 1 {
					return real(files)
				}
				if _, err := real(files); err != nil {
					return nil, err
				}
				return ctl.createFiles(files)
			}
			payload := patternedPayload(7000, 3)
			e := writeSpoolEntry(t, spool, "/proj/clip-11.txt", payload)
			drainOnce(t, d)
			for i := 0; i < 20 && mustRow(t, spool, e.ID()).DrainState != metadata.DrainDone; i++ {
				time.Sleep(50 * time.Millisecond)
				drainOnce(t, d)
			}
			row := mustRow(t, spool, e.ID())
			dest := filepath.Join(d.fuseRoot, "proj/clip-11.txt")
			entries, _ := os.ReadDir(filepath.Dir(dest))
			got, _ := os.ReadFile(dest)
			if row.DrainState != metadata.DrainDone || len(entries) != 1 || !bytes.Equal(got, payload) {
				t.Errorf("row %s (%s), %d names in the folder", row.DrainState, row.LastError, len(entries))
			}
			var st syscall.Stat_t
			if err := syscall.Stat(dest, &st); err != nil || st.Ino != made {
				t.Errorf("the name has file %d, juicefs made %d (%v)", st.Ino, made, err)
			}
			if !d.direct.available() {
				t.Error("one bad answer turned the direct way off")
			}
		})
	}
}

// The direct way comes back after juicefs said that it has no such message.
func TestDrainDirectAsksAgainAfterAMinute(t *testing.T) {
	p := newDirectPublisher(newJFSControl(t.TempDir()))
	answer := error(&errCreateFilesRefused{errControlUnsupported})
	p.send = func(files []jfsNewFile) ([]jfsCreated, error) { return make([]jfsCreated, len(files)), answer }
	if res := p.publish(jfsNewFile{name: "f"}); !res.whole || p.available() {
		t.Fatalf("%+v, available %v", res, p.available())
	}
	if left := time.Until(time.Unix(0, p.offUntil.Load())); left > directOffFor {
		t.Fatalf("off for %s", left)
	}
	p.offUntil.Store(time.Now().Add(-time.Second).UnixNano())
	answer = nil
	if res := p.publish(jfsNewFile{name: "f"}); res.err != nil || !p.available() || p.offLogged.Load() {
		t.Fatalf("%+v, available %v", res, p.available())
	}
	answer = &errControlUnknown{errControlNotOurs}
	if res := p.publish(jfsNewFile{name: "f"}); res.refused || res.whole || !p.available() {
		t.Fatalf("an unknown outcome: %+v, available %v", res, p.available())
	}
}

// The first send had no number and got no answer, and it commits while the
// second one is on its way (review of #206, F5): juicefs says "exists", and the file is
// our own. Other bytes there are another client's, and an empty file can be.
func TestDrainDirectMeetsItsOwnFirstSend(t *testing.T) {
	payload := patternedPayload(7000, 3)
	other := append([]byte("x"), payload[1:]...)
	for name, tc := range map[string]struct {
		save, there []byte
		copies      int
	}{
		"our bytes":     {payload, payload, 0},
		"other bytes":   {payload, other, 1},
		"an empty file": {nil, nil, 1},
	} {
		t.Run(name, func(t *testing.T) {
			fixConflictClock(t)
			spool, d := newTestDrainer(t, DrainerConfig{})
			fake := withFakeCreateFiles(t, d)
			d.dirInodes = nil
			const path = "/proj/own.xmp"
			dest := filepath.Join(d.fuseRoot, path)
			e := writeSpoolEntry(t, spool, path, tc.save)
			want := time.Unix(1700000000, 0)
			if err := os.Chtimes(e.SpoolFilePath(), want, want); err != nil {
				t.Fatal(err)
			}
			fake.before = func([]jfsNewFile) error { return &errControlUnknown{errControlNotOurs} }
			drainOnce(t, d)
			fake.before = func([]jfsNewFile) error {
				fake.before = nil
				return os.WriteFile(dest, tc.there, 0o644)
			}
			time.Sleep(50 * time.Millisecond)
			drainOnce(t, d)
			row := mustRow(t, spool, e.ID())
			entries, _ := os.ReadDir(filepath.Dir(dest))
			if len(entries) != 1+tc.copies || (row.DrainState == metadata.DrainDone) != (tc.copies == 0) {
				t.Errorf("row %s (%s), %d names in the folder, want %d", row.DrainState, row.LastError, len(entries), 1+tc.copies)
			}
			if got, _ := os.ReadFile(dest); !bytes.Equal(got, tc.there) {
				t.Error("the file at the name changed")
			}
			if fi, err := os.Stat(dest); tc.copies == 0 && (err != nil || !fi.ModTime().Equal(want)) {
				t.Errorf("the adopted file has not the time of the save (%v)", err)
			}
		})
	}
}

// The first message got no answer; the second could not be sent at all. That
// says nothing about the first: the file it made is ours, and the stage path
// must not meet it.
func TestDrainDirectNotSentAfterAnUnknownOutcome(t *testing.T) {
	fixConflictClock(t)
	spool, d := newTestDrainer(t, DrainerConfig{})
	fake := withFakeCreateFiles(t, d)
	const name = "/proj/late3.xmp"
	dest := filepath.Join(d.fuseRoot, name)
	payload := patternedPayload(5000, 17)
	e := writeSpoolEntry(t, spool, name, payload)
	hidden, ino := reservedInodeFile(t, d, filepath.Dir(dest), payload)
	fake.before = func([]jfsNewFile) error { return &errControlUnknown{errors.New("no answer in time")} }
	drainOnce(t, d)
	fake.before = func([]jfsNewFile) error { // the first one commits only now
		if err := os.Rename(hidden, dest); err != nil {
			t.Error(err)
		}
		return &errCreateFilesRefused{errControlOldBuffer}
	}
	time.Sleep(50 * time.Millisecond)
	drainOnce(t, d)
	row := mustRow(t, spool, e.ID())
	entries, _ := os.ReadDir(filepath.Dir(dest))
	var st syscall.Stat_t
	if err := syscall.Stat(dest, &st); err != nil || row.DrainState != metadata.DrainDone || len(entries) != 1 || st.Ino != ino {
		t.Fatalf("row %s (%s), %d names, file %d, want done with file %d (%v)", row.DrainState, row.LastError, len(entries), st.Ino, ino, err)
	}
}

// A real conflict whose copy was made, but whose answer was lost: one copy.
func TestDrainDirectConflictCopyWithAnUnknownAnswer(t *testing.T) {
	fixConflictClock(t)
	spool, d := newTestDrainer(t, DrainerConfig{})
	fake := withFakeCreateFiles(t, d)
	d.dirInodes = nil
	const name = "/proj/both.xmp"
	dest := filepath.Join(d.fuseRoot, name)
	payload := patternedPayload(5000, 17)
	e := writeSpoolEntry(t, spool, name, payload)
	fake.before = func([]jfsNewFile) error { // another client takes the name now
		fake.before = nil
		return os.WriteFile(dest, []byte("theirs"), 0o644)
	}
	real, calls := d.direct.send, 0
	d.direct.send = func(files []jfsNewFile) ([]jfsCreated, error) {
		out, err := real(files)
		if calls++; calls == 2 {
			return nil, &errControlUnknown{errControlNotOurs}
		}
		return out, err
	}
	drainOnce(t, d)
	row := mustRow(t, spool, e.ID())
	entries, _ := os.ReadDir(filepath.Dir(dest))
	if len(entries) != 2 || row.DrainState != metadata.DrainFailed {
		t.Fatalf("row %s (%s), %d names, want failed with the file and one copy", row.DrainState, row.LastError, len(entries))
	}
}

// A juicefs without ids says "made" for a folder that it did not make: the
// folder waits, and the next attempt makes it. With ids the answer is proof
// and no look is needed.
func TestSpooledMkdirLooksWhenTheAnswerProvesNothing(t *testing.T) {
	jfs, fuseRoot, spool, drainer, fake := newSpooledMkdirFixture(t)
	if err := jfs.MkdirAll("w/empty", 0o755); err != nil {
		t.Fatal(err)
	}
	ctl := drainer.dirInodes.ctl
	ctl.noIDs.Store(true)
	lie := true
	ctl.testExchange = func(msg []byte, n int) ([]byte, error) {
		if binary.BigEndian.Uint32(msg) == jfsMsgMkdirInode && lie {
			lie = false
			return []byte{0}, nil
		}
		return fake.exchange(msg, n)
	}
	drainer.materializePendingDirs()
	if _, waits := spool.pendingDir("w/empty"); !waits {
		t.Fatal("the folder counts as made, and it is not on the volume")
	}
	for i := 0; i < 50; i++ {
		if _, waits := spool.pendingDir("w/empty"); !waits {
			break
		}
		time.Sleep(20 * time.Millisecond)
		drainer.materializePendingDirs()
	}
	if fi, err := os.Stat(filepath.Join(fuseRoot, "w/empty")); err != nil || !fi.IsDir() {
		t.Fatalf("the folder was never made: %v", err)
	}
	if ctl.noIDs.Store(false); ctl.answersWithoutID() {
		t.Error("a juicefs with ids still costs a look")
	}
}

// "Does juicefs still hold our numbers?" without an answer keeps them.
func TestDirInodePoolKeepsItsNumbersWithoutAnAnswer(t *testing.T) {
	ctl := newJFSControl(t.TempDir())
	var err error
	ctl.testLocked = func([]byte, int) ([]byte, error) { return []byte{0, 0, 0, 0, 0}, err }
	p := &dirInodePool{ctl: ctl, ranges: []inodeRange{{next: 100, end: 200}}}
	for _, err = range []error{&errControlUnknown{errControlNotOurs}, &errControlNotSent{errControlOldBuffer}} {
		if !p.stillHeld() {
			t.Errorf("%v: taken for a restart of juicefs", err)
		}
	}
	if err = nil; p.stillHeld() {
		t.Error("0 released: juicefs restarted")
	}
}

// juicefs says "exists", and the kernel still answers "no such file" for the
// name (macOS: for up to 5 s after a lookup). The drain waits, and sees that
// the file is its own.
func TestDrainDirectWaitsForANameTheKernelHides(t *testing.T) {
	fixConflictClock(t)
	spool, d := newTestDrainer(t, DrainerConfig{})
	fake := withFakeCreateFiles(t, d)
	const name = "/proj/hidden.xmp"
	dest := filepath.Join(d.fuseRoot, name)
	payload := patternedPayload(5000, 17)
	e := writeSpoolEntry(t, spool, name, payload)
	hidden, ino := reservedInodeFile(t, d, filepath.Dir(dest), payload)
	real := d.direct.send
	d.direct.send = func(files []jfsNewFile) ([]jfsCreated, error) {
		if files[0].name != filepath.Base(name) {
			return real(files) // a conflict copy
		}
		time.AfterFunc(300*time.Millisecond, func() { _ = os.Rename(hidden, dest) })
		return []jfsCreated{{err: syscall.EEXIST}}, nil
	}
	drainOnce(t, d)
	row := mustRow(t, spool, e.ID())
	var st syscall.Stat_t
	if err := syscall.Stat(dest, &st); err != nil || row.DrainState != metadata.DrainDone || fake.count() != 0 || st.Ino != ino {
		t.Fatalf("row %s (%s), %d other messages, file %d, want done with file %d (%v)", row.DrainState, row.LastError, fake.count(), st.Ino, ino, err)
	}
}

// A refresh that finds no control file: the juicefs that had old bytes is
// gone, and a READ goes on. A refresh without an answer holds the READ back.
func TestContentRefreshWithoutAnAnswer(t *testing.T) {
	missing := &errControlNotSent{&os.PathError{Op: "open", Path: ".control", Err: syscall.ENOENT}}
	for _, tc := range []struct {
		err  error
		goes bool
	}{{missing, true}, {&errControlNotSent{errControlOldBuffer}, false}, {&errControlUnknown{errControlNotOurs}, false}} {
		c := newContentRefresher(func(uint64, string) error { return tc.err })
		c.begin("f", 7, "/x/f")
		if err := c.wait(7, 200*time.Millisecond); (err == nil) != tc.goes {
			t.Errorf("%v: the READ got %v", tc.err, err)
		}
		if c.unsupported.Load() {
			t.Errorf("%v turned the refresh off for good", tc.err)
		}
	}
}
