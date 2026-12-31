package nfs

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// volumeRedis stands for the volume's Redis. It answers the reads of the
// mirror's feeds from the folder that stands for the volume, so it always holds
// the truth, and passes on the events the tests and the app send.
type volumeRedis struct {
	t    *testing.T
	root string
	ln   net.Listener
	mu   sync.Mutex
	subs map[net.Conn]bool
	// broken: names whose file has no attributes, as in a damaged volume.
	broken string
	// late, when set, sees each reply that is ready to go; it can wait.
	late func(cmd, key string)
	// noEcho: what the server publishes does not come back to it. (A late
	// echo of a delete or rename can hold up the next upload of the name.)
	noEcho bool
	// slices: a change of a file's bytes changes its slices, as in JuiceFS.
	slices bool
	// wrong: what it says when it is asked for a name in a folder: "error", or "nothing".
	wrong string
	// lists are the block lists of every file, nil: no answer about them.
	lists []string
}

func startVolumeRedis(t *testing.T, root string) *volumeRedis {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	m := &volumeRedis{t: t, root: root, ln: ln, subs: map[net.Conn]bool{}}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go m.serve(c)
		}
	}()
	return m
}

func bulk(s string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }

func bulks(all ...string) string {
	out := fmt.Sprintf("*%d\r\n", len(all))
	for _, s := range all {
		out += bulk(s)
	}
	return out
}

func (m *volumeRedis) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		args, err := readRESPArray(r)
		if err != nil || len(args) == 0 {
			m.mu.Lock()
			delete(m.subs, c)
			m.mu.Unlock()
			return
		}
		cmd, reply := strings.ToUpper(args[0]), "+OK\r\n"
		switch cmd {
		case "HELLO":
			reply = "-ERR unknown command\r\n"
		case "TIME":
			now := time.Now()
			reply = bulks(strconv.FormatInt(now.Unix(), 10), strconv.FormatInt(int64(now.Nanosecond()/1000), 10))
		case "PING":
			if m.subscribed(c) {
				reply = bulks("pong", "")
			} else {
				reply = "+PONG\r\n"
			}
		case "CONFIG":
			reply = bulks("notify-keyspace-events", "KEA")
		case "SUBSCRIBE", "PSUBSCRIBE":
			reply = ""
			for i, ch := range args[1:] {
				reply += "*3\r\n" + bulk(strings.ToLower(cmd)) + bulk(ch) + fmt.Sprintf(":%d\r\n", i+1)
			}
			m.mu.Lock()
			m.subs[c] = cmd == "PSUBSCRIBE"
			m.mu.Unlock()
		case "PUBLISH":
			m.mu.Lock()
			drop := m.noEcho
			m.mu.Unlock()
			if !drop {
				m.send(false, bulks("message", args[1], args[2]))
			}
			reply = ":1\r\n"
		case "LRANGE":
			m.mu.Lock()
			lists := m.lists
			m.mu.Unlock()
			if reply = "-LOADING no answer\r\n"; lists != nil {
				reply = bulks(lists...)
			}
		case "LLEN":
			reply = ":0\r\n"
		case "LINDEX":
			reply = "$-1\r\n"
			m.mu.Lock()
			slices := m.slices
			m.mu.Unlock()
			for _, f := range m.files() {
				if slices && "c"+strconv.FormatUint(f.ino, 10)+"_0" == args[1] {
					if b, err := os.ReadFile(f.path); err == nil {
						reply = bulk(fmt.Sprintf("%x", sha256.Sum256(b)))
					}
				}
			}
		case "HGETALL":
			var out []string
			for _, f := range m.files() {
				if args[1] == fmt.Sprint("x", f.ino) { // a file has the one attribute that a test gives it
					value := make([]byte, 100)
					if n, err := unix.Getxattr(f.path, "user.tag", value); err == nil {
						out = append(out, "user.tag", string(value[:n]))
					}
				}
				if "d"+f.parent == args[1] {
					val := make([]byte, 9)
					val[0] = f.kind()
					binary.BigEndian.PutUint64(val[1:], f.ino)
					out = append(out, f.name, string(val))
				}
			}
			reply = bulks(out...)
		case "HSCAN": // the whole folder in one answer
			m.mu.Lock()
			wrong := m.wrong
			m.mu.Unlock()
			var out []string
			if wrong == "error" {
				reply = "-ERR out of order\r\n"
				break
			}
			for _, f := range m.files() {
				if wrong == "" && "d"+f.parent == args[1] {
					out = append(out, f.name, string(binary.BigEndian.AppendUint64([]byte{f.kind()}, f.ino)))
				}
			}
			reply = "*2\r\n" + bulk("0") + bulks(out...)
		case "HGET":
			m.mu.Lock()
			wrong := m.wrong
			m.mu.Unlock()
			reply = "$-1\r\n"
			if wrong == "error" {
				reply = "-ERR out of order\r\n"
			}
			for _, f := range m.files() {
				if wrong == "" && "d"+f.parent == args[1] && f.name == args[2] {
					reply = bulk(string(binary.BigEndian.AppendUint64([]byte{f.kind()}, f.ino)))
				}
			}
		case "HMGET":
			byName := map[string]string{}
			for _, f := range m.files() {
				if "d"+f.parent == args[1] {
					val := make([]byte, 9)
					val[0] = f.kind()
					binary.BigEndian.PutUint64(val[1:], f.ino)
					byName[f.name] = string(val)
				}
			}
			reply = fmt.Sprintf("*%d\r\n", len(args)-2)
			for _, name := range args[2:] {
				if val, ok := byName[name]; ok {
					reply += bulk(val)
				} else {
					reply += "$-1\r\n"
				}
			}
		case "GET":
			m.mu.Lock()
			broken := m.broken
			m.mu.Unlock()
			reply = "$-1\r\n"
			for _, f := range m.files() {
				if "i"+strconv.FormatUint(f.ino, 10) == args[1] && f.name != broken {
					reply = bulk(f.attr())
				}
			}
		case "MGET":
			byKey := map[string]string{}
			for _, f := range m.files() {
				byKey["i"+strconv.FormatUint(f.ino, 10)] = f.attr()
			}
			reply = fmt.Sprintf("*%d\r\n", len(args)-1)
			for _, key := range args[1:] {
				if attr, ok := byKey[key]; ok {
					reply += bulk(attr)
				} else {
					reply += "$-1\r\n"
				}
			}
		case "EVAL": // the full SCAN
			out := []string{"0"}
			for _, f := range m.files() {
				out = append(out, fmt.Sprintf("v2:%d:1:%d:%d:%d:%d:%s:%s", f.kind(), f.ModTime().Unix(), f.ModTime().Nanosecond(), f.Size(), f.ino, f.parent, f.name))
			}
			reply = bulks(out...)
		}
		m.mu.Lock()
		late := m.late
		m.mu.Unlock()
		if late != nil {
			late(cmd, strings.Join(args[1:], " ")+" ")
		}
		m.mu.Lock()
		_, _ = io.WriteString(c, reply)
		m.mu.Unlock()
	}
}

// teammate sends an event of another client. (One that the app publishes itself
// is its own, and changes no row.)
func (m *volumeRedis) teammate(evt metadata.MetadataEvent) {
	b, err := json.Marshal(evt)
	if err != nil {
		m.t.Error(err)
	}
	m.send(false, bulks("message", metadata.SubscribeChannel, string(b)))
}

func (m *volumeRedis) subscribed(c net.Conn) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.subs[c]
	return ok
}

func (m *volumeRedis) send(pattern bool, msg string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for c, p := range m.subs {
		if p == pattern {
			_, _ = io.WriteString(c, msg)
		}
	}
}

type volumeFile struct {
	fs.FileInfo
	name, parent, path string
	ino                uint64
}

func inodeOf(info os.FileInfo) uint64 { return info.Sys().(*syscall.Stat_t).Ino }

// ctimeOf reads the change time; Linux and macOS name the field differently.
func ctimeOf(info os.FileInfo) syscall.Timespec {
	st := reflect.ValueOf(info.Sys()).Elem()
	f := st.FieldByName("Ctim")
	if !f.IsValid() {
		f = st.FieldByName("Ctimespec")
	}
	return f.Interface().(syscall.Timespec)
}

func (f volumeFile) kind() byte {
	if f.IsDir() {
		return 2
	}
	return 1
}

// attr is JuiceFS's Attr.Marshal, as far as the feeds read it.
func (f volumeFile) attr() string {
	b, ctime := make([]byte, 71), ctimeOf(f.FileInfo)
	mode := uint16(f.Mode().Perm())
	b[1], b[2] = f.kind()<<4|byte(mode>>8), byte(mode) // the file type is in the upper bits
	if st, ok := f.Sys().(*syscall.Stat_t); ok {
		binary.BigEndian.PutUint32(b[3:], st.Uid)
		binary.BigEndian.PutUint32(b[47:], uint32(st.Nlink)) //nolint:unconvert // int types differ on Darwin
	}
	binary.BigEndian.PutUint64(b[23:], uint64(f.ModTime().Unix()))
	binary.BigEndian.PutUint32(b[31:], uint32(f.ModTime().Nanosecond()))
	binary.BigEndian.PutUint64(b[35:], uint64(ctime.Sec))
	binary.BigEndian.PutUint32(b[43:], uint32(ctime.Nsec))
	binary.BigEndian.PutUint64(b[51:], uint64(f.Size()))
	parent, _ := strconv.ParseUint(f.parent, 10, 64)
	binary.BigEndian.PutUint64(b[63:], parent)
	return string(b)
}

func (m *volumeRedis) files() (all []volumeFile) {
	inodes := map[string]string{m.root: "1"} // JuiceFS's root inode
	_ = filepath.WalkDir(m.root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == m.root {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil // removed meanwhile
		}
		f := volumeFile{info, d.Name(), inodes[filepath.Dir(p)], p, inodeOf(info)}
		inodes[p] = strconv.FormatUint(f.ino, 10)
		all = append(all, f)
		return nil
	})
	return all
}

// changed sends the key event Redis sends when a client changes the file
// ("i") or the members of the folder ("d") name.
func (m *volumeRedis) changed(kind, name string) {
	ino := uint64(1)
	if name != "/" && name != "." {
		info, err := os.Stat(filepath.Join(m.root, name))
		if err != nil {
			m.t.Error(err)
			return
		}
		ino = inodeOf(info)
	}
	m.send(true, bulks("pmessage", "__keyspace@1__:"+kind+"*", fmt.Sprintf("__keyspace@1__:%s%d", kind, ino), "set"))
}

// peerApp is a saveApp whose mirror follows the volume through the real feeds.
type peerApp struct {
	*saveApp
	redis *volumeRedis
	rc    *metadata.RedisClient
}

func startPeerApp(t *testing.T) *peerApp {
	t.Helper()
	return startPeerAppIn(t, t.TempDir())
}

// startPeerAppIn starts the app over the state in dir: a second run in the same
// dir is a restart.
func startPeerAppIn(t *testing.T, dir string) *peerApp {
	t.Helper()
	a := startSaveApp(t, dir)
	nas := filepath.Join(dir, "nas")
	p := &peerApp{saveApp: a, redis: startVolumeRedis(t, nas)}
	rc, err := metadata.NewRedisClient("redis://"+p.redis.ln.Addr().String()+"/1", a.store)
	if err != nil {
		t.Fatal(err)
	}
	p.rc = rc
	rc.SetPathConfig(nas, nas)
	rc.SetSpoolGuard(a.spool.KeepsName) // as internal/serve/runtime.go
	a.srv.Handler().SetRedisClient(rc)
	rc.Start()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		p.redis.mu.Lock()
		n := len(p.redis.subs)
		p.redis.mu.Unlock()
		if n == 2 && rc.LastSyncTime().After(time.Time{}) {
			return p
		}
		if time.Now().After(end) {
			t.Fatalf("the feeds did not start: %d subscriptions", n)
		}
	}
}

func (p *peerApp) stop() {
	p.rc.Stop()
	p.saveApp.stop()
}

func (p *peerApp) volume(name string) string { return filepath.Join(p.dir, "nas", name) }

// append writes line at off, in place when the file is on the volume.
func (c *saveClient) append(name string, off int64, line []byte) error {
	var f *nfsc.File
	if err := again(func() (err error) { f, err = c.v.Open(name); return err }); err != nil {
		return fmt.Errorf("open %s: %w", name, err)
	}
	if err := again(func() error {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			return err
		}
		_, err := f.Write(line)
		return err
	}); err != nil {
		return fmt.Errorf("write %s at %d: %w", name, off, err)
	}
	return again(f.Close)
}

func (c *saveClient) sizeOf(name string) int64 {
	var attr *nfsc.Fattr
	if err := again(func() (err error) { attr, err = c.v.Getattr(name); return err }); err != nil {
		return -1 // not there yet; the callers say what they want
	}
	return int64(attr.Filesize)
}

var oneLine = []byte("one more line\n")

// inPlaceFile saves name with 1,500,000 bytes, waits for its upload and appends
// one line in place.
func (p *peerApp) inPlaceFile(c *saveClient, name string) (body []byte) {
	p.t.Helper()
	body = patternedPayload(1500000, 5)
	if err := c.save(name, body); err != nil {
		p.t.Error(err)
		return nil
	}
	p.uploaded(name)
	p.redis.changed("d", path.Dir(name))
	if err := c.append(name, int64(len(body)), oneLine); err != nil {
		p.t.Error(err)
		return nil
	}
	p.redis.changed("i", name)
	if n := c.sizeOf(name); n != 1500014 {
		p.t.Errorf("%s after our append: %d bytes, want 1500014", name, n)
	}
	return append(body, oneLine...)
}

// expect waits until name shows want bytes, appends one line at the end the
// server reports, as an app does, and compares every byte on the volume.
func (p *peerApp) expect(t *testing.T, c *saveClient, name string, want []byte) {
	t.Helper()
	var size int64
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		row := p.store.LookupByPath(name[1:])
		if size = c.sizeOf(name); size == int64(len(want)) && row != nil && row.Size == size {
			break
		}
	}
	if size != int64(len(want)) {
		t.Errorf("%s: the server says %d bytes 20 s after the other client's save of %d", name, size, len(want))
	}
	if err := c.append(name, size, oneLine); err != nil {
		t.Errorf("append: %v", err)
	}
	want = append(bytes.Clone(want), oneLine...)
	got, err := os.ReadFile(p.volume(name))
	if err != nil || !bytes.Equal(got, want) {
		t.Errorf("%s after our append: the volume holds %d bytes, %v; want %d", name, len(got), err, len(want))
	}
	if err == nil && len(got) == len(want) {
		c.look("after our append", name, want, true)
	}
}

// Our app added to a file in place; then another client saves a shorter
// version. The server must show the new size, and our next append must land
// at its end. It once showed our size for ten minutes, and the append left 1.5
// million zeros in the file.
func TestPeerShorterVersionAfterInPlaceWrite(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	theirs := patternedPayload(700, 9)
	t.Run("versions", func(t *testing.T) {
		n := 0
		for _, peer := range []string{"juicemount", "plain client"} {
			for _, how := range []string{"in place", "new file"} {
				for _, date := range []string{"newer", "same", "behind"} {
					n++
					name := fmt.Sprintf("/case%d.mov", n)
					t.Run(peer+"/"+how+"/"+date+" date", func(t *testing.T) {
						t.Parallel()
						c := p.dial()
						if p.inPlaceFile(c, name) == nil {
							t.FailNow()
						}
						before, err := os.Stat(p.volume(name))
						if err != nil {
							t.Fatal(err)
						}
						at := before.ModTime()
						switch date {
						case "newer":
							at = at.Add(3 * time.Second)
						case "behind":
							at = at.Add(-time.Hour)
						}
						target := p.volume(name)
						if how == "new file" {
							target += ".theirs"
						}
						if err := os.WriteFile(target, theirs, 0o644); err != nil { // cuts the old file first
							t.Fatal(err)
						}
						if err := os.Chtimes(target, at, at); err != nil {
							t.Fatal(err)
						}
						evt := metadata.MetadataEvent{Op: "create", Path: name[1:], Size: 700, Mtime: at.Unix()}
						if how == "new file" {
							if err := os.Rename(target, p.volume(name)); err != nil {
								t.Fatal(err)
							}
							evt.Op, evt.OldPath = "rename", name[1:]+".theirs"
						}
						after, err := os.Stat(p.volume(name))
						if err != nil {
							t.Fatal(err)
						}
						if same := inodeOf(after) == inodeOf(before); same != (how == "in place") {
							t.Fatalf("inode kept: %v", same)
						}
						if peer == "juicemount" {
							evt.Inode = inodeOf(after)
							p.redis.teammate(evt)
						}
						if how == "new file" {
							p.redis.changed("d", "/")
						}
						p.redis.changed("i", name)
						p.expect(t, c, name, theirs)
					})
				}
			}
		}
	})
}

// A folder is renamed, and another client makes a new file at the old name of
// a file we wrote. It must not get our file's size.
func TestPeerFileAtTheOldNameOfARenamedFolder(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	theirs := patternedPayload(700, 9)
	t.Run("renames", func(t *testing.T) {
		for i, how := range []string{"by us", "by us before the upload", "by a teammate", "by a plain client"} {
			t.Run(how, func(t *testing.T) {
				t.Parallel()
				c := p.dial()
				d, e := fmt.Sprintf("/d%d", i), fmt.Sprintf("/e%d", i)
				if err := again(func() error { _, err := c.v.Mkdir(d, 0o755); return err }); err != nil && !os.IsExist(err) {
					t.Fatal(err)
				}
				var ours []byte
				if how == "by us before the upload" {
					ours = patternedPayload(1500000, 5)
					if err := c.save(d+"/f.mov", ours); err != nil {
						t.Fatal(err)
					}
				} else if ours = p.inPlaceFile(c, d+"/f.mov"); ours == nil {
					t.FailNow()
				}
				if strings.HasPrefix(how, "by us") {
					if err := c.rename(d, e); err != nil {
						t.Fatal(err)
					}
					p.uploaded(e+"/f.mov", d+"/f.mov")
				} else {
					if err := os.Rename(p.volume(d), p.volume(e)); err != nil {
						t.Fatal(err)
					}
					if how == "by a teammate" {
						info, err := os.Stat(p.volume(e))
						if err != nil {
							t.Fatal(err)
						}
						p.redis.teammate(metadata.MetadataEvent{Op: "rename", OldPath: d[1:], Path: e[1:],
							IsDir: true, Inode: inodeOf(info), Mtime: info.ModTime().Unix()})
					}
					p.redis.changed("d", "/")
					p.redis.changed("d", e)
				}
				if err := os.Mkdir(p.volume(d), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p.volume(d+"/f.mov"), theirs, 0o644); err != nil {
					t.Fatal(err)
				}
				p.redis.changed("d", "/")
				p.redis.changed("d", d)
				for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
					row, _ := os.Stat(p.volume(d + "/f.mov"))
					if at := p.store.LookupByPath(d[1:] + "/f.mov"); at != nil && at.Inode == inodeOf(row) {
						break
					}
				}
				p.expect(t, c, d+"/f.mov", theirs)
				p.expect(t, c, e+"/f.mov", ours)
			})
		}
	})
}

// A feed reads our file from Redis, our app adds to the file, and only then the
// feed's older answer arrives. The size must never step back, or the app
// would write its next line over the last one.
func TestLateRowOfOurOwnWriteDoesNotShrinkTheFile(t *testing.T) {
	for _, feed := range []struct{ name, cmd string }{{"attribute push", "MGET"}, {"folder", "MGET"}, {"full scan", "EVAL"}, {"our own events", ""}} {
		t.Run(feed.name, func(t *testing.T) {
			p := startPeerApp(t)
			defer p.stop()
			c := p.dial()
			const name = "/grow.mov"
			body := p.inPlaceFile(c, name)
			if body == nil {
				t.FailNow()
			}
			// Wait for the keyspace coalescer (200–400 ms LAN debounce) to settle setup events.
			untilTrue(t, "initial sync caught up", func() bool { return !p.rc.LastSyncTime().IsZero() })
			time.Sleep(450 * time.Millisecond)
			info, err := os.Stat(p.volume(name))
			if err != nil {
				t.Fatal(err)
			}
			held, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			p.redis.mu.Lock()
			p.redis.late = func(cmd, keys string) {
				if cmd == feed.cmd && (cmd == "EVAL" || strings.Contains(keys, fmt.Sprintf("i%d ", inodeOf(info)))) {
					once.Do(func() { close(held); <-release })
				}
			}
			p.redis.mu.Unlock()
			// Something the feed wants to report, so that it does not skip the row.
			at := info.ModTime().Add(time.Millisecond)
			if err := os.Chtimes(p.volume(name), at, at); err != nil {
				t.Fatal(err)
			}
			switch feed.name {
			case "attribute push":
				p.redis.changed("i", name)
			case "folder":
				p.redis.changed("d", "/")
			case "full scan":
				go func() { _ = p.rc.SyncOnce() }()
			}
			if feed.cmd != "" {
				select {
				case <-held:
				case <-time.After(20 * time.Second):
					t.Fatal("the feed did not read the file")
				}
			}
			old := int64(len(body))
			if err := c.append(name, old, oneLine); err != nil {
				t.Fatal(err)
			}
			body = append(body, oneLine...)
			close(release)
			if feed.cmd == "" {
				for _, evt := range []metadata.MetadataEvent{
					{Op: "create", Path: name[1:], Size: old, Mtime: at.Unix(), Inode: inodeOf(info)},
					{Op: "rename", Path: name[1:], OldPath: "grow.tmp", Size: old, Mtime: at.Unix(), Inode: inodeOf(info)},
				} {
					if err := p.rc.PublishEvent(context.Background(), evt); err != nil {
						t.Fatal(err)
					}
				}
			}
			smallest := int64(1 << 40)
			for end := time.Now().Add(400 * time.Millisecond); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
				smallest = min(smallest, c.sizeOf(name))
			}
			if smallest != int64(len(body)) {
				t.Errorf("the size stepped back to %d, want %d at all times", smallest, len(body))
			}
			p.redis.changed("i", name)
			p.expect(t, c, name, body)
		})
	}
}

// A feed reads a file, a program of this Mac dates it (cp -p, touch), and only then
// the feed's answer arrives. The program must never see the former date again.
func TestLateRowDoesNotUndoADate(t *testing.T) {
	t.Setenv("JM_PEER_REFRESH_INTERVAL", "0") // no change of a teammate is held back
	for _, feed := range []struct{ name, cmd string }{{"attribute push", "MGET"}, {"folder", "MGET"}, {"full scan", "EVAL"}} {
		t.Run(feed.name, func(t *testing.T) {
			p := startPeerApp(t)
			defer p.stop()
			c := p.dial()
			const name = "/copy.mov"
			(&oldHandleCase{T: t, p: p, c: c, name: "/other.mov"}).uploadedFile()
			(&oldHandleCase{T: t, p: p, c: c, name: name}).uploadedFile()
			untilTrue(t, "initial sync caught up", func() bool { return !p.rc.LastSyncTime().IsZero() })
			time.Sleep(450 * time.Millisecond)
			info, err := os.Stat(p.volume(name))
			if err != nil {
				t.Fatal(err)
			}
			held, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			var reads atomic.Int64
			p.redis.mu.Lock()
			p.redis.late = func(cmd, keys string) {
				if cmd == feed.cmd && (cmd == "EVAL" || strings.Contains(keys, fmt.Sprintf("i%d ", inodeOf(info)))) {
					// In a busy folder each read finds that the folder changed. The
					// last one lands all the same.
					if n := reads.Add(1); feed.name == "folder" && n <= 3 {
						if err := p.dial().setAttr(c.handleOf(t, "/other.mov"), dateAttr(n*1e9)); err != nil {
							t.Error(err)
						}
						return
					}
					once.Do(func() { close(held); <-release })
				}
			}
			p.redis.mu.Unlock()
			// Something the feed wants to report, so that it does not skip the row.
			at := info.ModTime().Add(time.Millisecond)
			if err := os.Chtimes(p.volume(name), at, at); err != nil {
				t.Fatal(err)
			}
			switch feed.name {
			case "attribute push":
				p.redis.changed("i", name)
			case "folder":
				p.redis.changed("d", "/")
			case "full scan":
				go func() { _ = p.rc.SyncOnce() }()
			}
			select {
			case <-held:
			case <-time.After(20 * time.Second):
				t.Fatal("the feed did not read the file")
			}
			want := time.Date(2019, 3, 4, 5, 6, 7, 89012345, time.UTC).UnixNano()
			if err := c.setAttr(c.handleOf(t, name), dateAttr(want)); err != nil {
				t.Fatal(err)
			}
			close(release)
			for end := time.Now().Add(400 * time.Millisecond); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
				if got, err := c.date(name); err != nil || got != want {
					t.Fatalf("the date stepped back to %v, %v", time.Unix(0, got), err)
				}
			}
			// A teammate's date still arrives.
			later := time.Now().Truncate(time.Second)
			if err := os.Chtimes(p.volume(name), later, later); err != nil {
				t.Fatal(err)
			}
			p.redis.changed("i", name)
			for end := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
				if got, err := c.date(name); err == nil && got/1e9 == later.Unix() {
					break
				} else if time.Now().After(end) {
					t.Fatalf("a teammate's date did not arrive: %v, %v", time.Unix(0, got), err)
				}
			}
		})
	}
}

// The row of another client's new file can land before Redis has been read
// (a teammate's rename event). Our mark is of the old file: it must not count.
func TestInPlaceMarkIsOfOneFile(t *testing.T) {
	h := &JuiceMountHandler{store: &metadata.Store{}, writeSizes: map[string]int64{}}
	h.setInPlaceSize("f.mov", 1500014, 42)
	for _, tc := range []struct {
		ino        uint64
		size, want int64
	}{{42, 1500000, 1500014}, {42, 1600000, 1600000}, {43, 700, 700}} {
		if got := h.markedSize("f.mov", &metadata.Entry{Inode: tc.ino, Size: tc.size}); got != tc.want {
			t.Errorf("inode %d with %d bytes shows %d, want %d", tc.ino, tc.size, got, tc.want)
		}
	}
	h.onFreshSize("f.mov", 1500014, true) // our own bytes, read back: a late event can still follow
	if _, ok := h.writeSizes["f.mov"]; !ok {
		t.Error("our own size, read back, ended the mark")
	}
	h.onFreshSize("f.mov", 700, true)
	if _, ok := h.writeSizes["f.mov"]; ok {
		t.Error("another client's shorter version left the mark")
	}
	h.trackWriteSize("f.mov", 100) // a save in the spool
	h.onFreshSize("f.mov", 0, true)
	if h.writeSizes["f.mov"] != 100 {
		t.Error("a feed ended the mark of a save that waits for its upload")
	}
}
