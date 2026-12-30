package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// followRig is an app with the folder "in" of the server, whose Redis answers from
// the folder on the disk. A teammate changes that folder directly.
type followRig struct {
	t     *testing.T
	jfs   *juiceFS
	spool *SpoolStore
	d     *Drainer
	root  string
	rc    *metadata.RedisClient
}

func newFollowRig(t *testing.T, folders ...string) *followRig {
	t.Helper()
	jfs, spool, d, root, k := startStaleVolume(t)
	r := &followRig{t: t, jfs: jfs, spool: spool, d: d, root: root}
	r.rc, _ = jfs.handler.redisClient.Load(), k
	for _, dir := range folders {
		r.mkdir(dir)
		r.list(dir)
	}
	return r
}

func (r *followRig) at(name string) string { return filepath.Join(r.root, name) }

func (r *followRig) mkdir(dir string) {
	r.t.Helper()
	if err := os.Mkdir(r.at(dir), 0o755); err != nil {
		r.t.Fatal(err)
	}
}

// list puts a folder of the server in this Mac's list, as the feed does.
func (r *followRig) list(dir string) {
	r.t.Helper()
	if err := r.jfs.handler.store.Insert(metadata.MakeEntry(dir, true, 0, time.Now(), inodeOfPath(r.t, r.at(dir)))); err != nil {
		r.t.Fatal(err)
	}
}

func (r *followRig) save(name string, body []byte) {
	r.t.Helper()
	simulateNFSCreateThenWrite(r.t, r.jfs, name, body, 1<<20)
	r.spool.sweepOnce(0)
}

// teammate renames on the server; this Mac has not heard of it.
func (r *followRig) teammate(from, to string) {
	r.t.Helper()
	if err := os.Rename(r.at(from), r.at(to)); err != nil {
		r.t.Fatal(err)
	}
}

// upload lets the uploads run until none is left.
func (r *followRig) upload() {
	r.t.Helper()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		drainAllForTest(r.t, r.d)
		rows, err := r.spool.Meta().ListAll()
		if err != nil {
			r.t.Fatal(err)
		}
		left := ""
		for _, row := range rows {
			if row.DrainState != metadata.DrainDone {
				left += fmt.Sprintf(" %s (%s, %q)", row.NFSPath, row.DrainState, row.LastError)
			}
		}
		if left == "" {
			return
		}
		if time.Now().After(end) {
			r.t.Fatalf("not uploaded after 20 s:%s", left)
		}
	}
}

func (r *followRig) has(name string, want []byte) {
	r.t.Helper()
	if got, err := os.ReadFile(r.at(name)); err != nil || !bytes.Equal(got, want) {
		r.t.Errorf("%s on the server: %d bytes, %v, want the save's %d", name, len(got), err, len(want))
	}
}

func (r *followRig) hasNot(name string) {
	r.t.Helper()
	if _, err := os.Lstat(r.at(name)); !os.IsNotExist(err) {
		r.t.Errorf("%s is on the server (%v)", name, err)
	}
}

// A teammate renames the folder while a save waits for its upload.
func TestASaveFollowsItsRenamedFolder(t *testing.T) {
	for _, size := range []int{smallFile, largeFile} {
		r := newFollowRig(t, "in")
		body := patternedPayload(size, 3)
		r.save("in/f", body)
		r.teammate("in", "out")
		r.upload()
		r.has("out/f", body)
		r.hasNot("in")
	}
}

// ---- the whole app, with the feed ----------------------------------------------------

// followApp is an app whose list follows a folder that stands for the server.
type followApp struct {
	*peerApp
	c *saveClient
}

// onFollowApps runs the test on both engines.
func onFollowApps(t *testing.T, run func(t *testing.T, a *followApp)) {
	t.Helper()
	onFollowApp(t, 0, run)
	onFollowApp(t, 1, run)
}

// onFollowApp runs the test on one engine: on the mount when cell is even. In a table of
// cases cell is the sum of the indices, so every row and every column meets both engines,
// in half the time.
func onFollowApp(t *testing.T, cell int, run func(t *testing.T, a *followApp)) {
	t.Helper()
	quiet := metadata.StandInQuiet
	metadata.StandInQuiet = 200 * time.Millisecond
	defer func() { metadata.StandInQuiet = quiet }()
	recheck := drainOfflineRecheck
	drainOfflineRecheck = 100 * time.Millisecond
	defer func() { drainOfflineRecheck = recheck }()
	direct := cell%2 == 1
	t.Run(map[bool]string{false: "mount", true: "direct"}[direct], func(t *testing.T) {
		onFolderHelper.Store(direct)
		defer onFolderHelper.Store(false)
		wasDrop := dropCachedBytes
		dropCachedBytes = func(*JuiceMountHandler, uint64, string) error { return nil }
		defer func() { dropCachedBytes = wasDrop }()
		p := startPeerApp(t)
		a := &followApp{peerApp: p, c: p.dial()}
		defer func() { a.stop() }()
		defer pin.SetOffline(false)
		run(t, a)
	})
}

// restart ends the app and starts it over the same state.
func (a *followApp) restart() {
	a.t.Helper()
	a.stop()
	// The app has its connection to Redis before the uploads start. This one gets it later.
	was := pin.IsUserOffline()
	pin.SetOffline(true)
	a.peerApp = startPeerAppIn(a.t, a.dir)
	a.c = a.dial()
	if !was {
		a.goesOn()
	}
}

// folders makes folders on the server, and waits until the app lists them.
func (a *followApp) folders(dirs ...string) {
	a.t.Helper()
	for _, dir := range dirs {
		if err := os.Mkdir(a.volume(dir), 0o755); err != nil {
			a.t.Fatal(err)
		}
		a.heard("create", "", dir)
		untilTrue(a.t, dir+" is listed", func() bool { return a.store.LookupByPath(dir) != nil })
	}
}

func (a *followApp) put(name string, body []byte) {
	a.t.Helper()
	if err := a.c.save("/"+name, body); err != nil {
		a.t.Fatalf("%s: %v", name, err)
	}
	a.spool.sweepOnce(0) // the app would wait two seconds for more of it
	a.drainer.wakeNonBlocking()
}

// heard sends what the teammate's app says about a folder.
func (a *followApp) heard(op, from, to string) {
	a.t.Helper()
	info, err := os.Stat(a.volume(to))
	if err != nil {
		a.t.Error(err)
		return
	}
	a.redis.teammate(metadata.MetadataEvent{Op: op, OldPath: from, Path: to, Inode: inodeOf(info), IsDir: true, Mtime: info.ModTime().Unix()})
	a.redis.changed("d", filepath.Dir(to))
}

func (a *followApp) rename(from, to string) {
	if err := os.Rename(a.volume(from), a.volume(to)); err != nil {
		a.t.Error(err)
	}
}

// serverIs waits for the uploads and holds what the server has against want: a folder ends
// with "/".
func (a *followApp) serverIs(want map[string][]byte) {
	a.t.Helper()
	untilTrue(a.t, "nothing waits any more", func() bool {
		var n int
		err := a.store.DB().QueryRow(`SELECT (SELECT count(*) FROM spool_entries WHERE drain_state<>'done')+(SELECT count(*) FROM spool_completion_holds)+(SELECT count(*) FROM pending_dirs)`).Scan(&n)
		return err == nil && n == 0
	})
	got := map[string]string{}
	root := a.volume("")
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == root {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		if d.IsDir() {
			got[rel+"/"] = ""
			return nil
		}
		body, err := os.ReadFile(p)
		got[rel] = string(body)
		return err
	})
	if err != nil {
		a.t.Fatal(err)
	}
	for name, body := range want {
		if is, there := got[name]; !there || is != string(body) {
			a.t.Errorf("the server has %d bytes at %s (there: %v), want %d", len(is), name, there, len(body))
		}
		delete(got, name)
	}
	for name := range got {
		a.t.Errorf("the server has %s too", name)
	}
}

// listsSame waits until this Mac shows exactly the names of the server.
func (a *followApp) listsSame() {
	a.t.Helper()
	var differ string
	same := func() bool {
		shown, server := map[string]bool{}, map[string]bool{}
		for dirs := []string{"."}; len(dirs) > 0; dirs = dirs[1:] {
			kids, err := a.store.ListChildrenForReadDir(dirs[0])
			if err != nil {
				a.t.Fatal(err)
			}
			for _, e := range kids {
				shown[e.Path] = true
				if e.IsDir {
					dirs = append(dirs, e.Path)
				}
			}
		}
		root := a.volume("")
		_ = filepath.WalkDir(root, func(p string, _ fs.DirEntry, err error) error {
			if rel, _ := filepath.Rel(root, p); err == nil && p != root {
				server[rel] = true
			}
			return nil
		})
		differ = fmt.Sprint("this Mac shows ", slices.Sorted(maps.Keys(shown)), ", the server has ", slices.Sorted(maps.Keys(server)))
		return maps.Equal(shown, server)
	}
	for end := time.Now().Add(15 * time.Second); !same(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			a.t.Error(differ)
			return
		}
	}
}

// The order of the rename, the news about it and the upload does not matter, nor a restart
// of the app or a time without a link, nor how far above the save the renamed folder is.
func TestACopyGoesOnInTheRenamedFolder(t *testing.T) {
	small, large, over, old := patternedPayload(smallFile, 1), patternedPayload(largeFile, 2), patternedPayload(900, 3), patternedPayload(700, 4)
	orders := map[string]func(a *followApp, from, to string){
		"the news first": func(a *followApp, from, to string) {
			a.heard("rename", from, to)
			untilTrue(a.t, "the new name is listed", func() bool { return a.store.LookupByPath(to) != nil })
		},
		"the upload first": func(*followApp, string, string) {},
		"a restart":        func(a *followApp, _, _ string) { a.restart() },
		"the news, then a restart": func(a *followApp, from, to string) {
			a.heard("rename", from, to)
			untilTrue(a.t, "the new name is listed", func() bool { return a.store.LookupByPath(to) != nil })
			a.restart()
		},
	}
	for o, order := range slices.Sorted(maps.Keys(orders)) {
		then := orders[order]
		for d, depth := range []string{"the folder", "the folder above", "two folders"} {
			t.Run(order+"/"+depth, func(t *testing.T) {
				onFollowApp(t, o+d, func(t *testing.T, a *followApp) {
					a.folders("mid", "mid/in")
					a.put("mid/in/over", old)
					a.uploaded("/mid/in/over")
					pin.SetOffline(true) // nothing is uploaded meanwhile
					a.put("mid/in/small", small)
					a.put("mid/in/large", large)
					a.put("mid/in/over.tmp", over)
					if err := a.c.rename("/mid/in/over.tmp", "/mid/in/over"); err != nil {
						t.Fatal(err)
					}
					in := "mid/out"
					switch depth {
					case "the folder":
						a.rename("mid/in", in)
						then(a, "mid/in", in)
					case "the folder above":
						in = "moved/in"
						a.rename("mid", "moved")
						then(a, "mid", "moved")
					case "two folders":
						in = "moved/out"
						a.rename("mid", "moved")
						a.rename("moved/in", in)
						then(a, "mid", "moved")
						if a.store.LookupByPath("moved") != nil {
							a.heard("rename", "moved/in", in)
						}
					}
					a.goesOn()
					want := map[string][]byte{filepath.Dir(in) + "/": nil, in + "/": nil, in + "/small": small, in + "/large": large, in + "/over": over}
					a.serverIs(want)
					a.redis.changed("d", in)
					a.redis.changed("d", "/")
					a.redis.changed("d", filepath.Dir(in))
					a.listsSame()
				})
			})
		}
	}
}

// The teammate's rename comes in the middle of an upload, before each of its steps.
func TestAFolderIsRenamedDuringAnUpload(t *testing.T) {
	for i, step := range []string{"begin", "send", "sent", "dated", "named"} {
		for j, size := range []int{smallFile, largeFile} {
			// Another folder gets the old name, also with a file that has the name of the save.
			for k, then := range []string{"nothing", "new folder", "new file"} {
				again := then != "nothing"
				t.Run(fmt.Sprintf("%s/%d bytes/%s", step, size, then), func(t *testing.T) {
					onFollowApp(t, i+j+k, func(t *testing.T, a *followApp) {
						body := patternedPayload(size, 3)
						a.folders("in")
						var once sync.Once
						testUploadStep = func(at string, _ *metadata.SpoolRow) {
							if at == step {
								once.Do(func() {
									a.rename("in", "out")
									if again {
										if err := os.Mkdir(a.volume("in"), 0o755); err != nil {
											t.Error(err)
										}
									}
									if then == "new file" {
										if err := os.WriteFile(a.volume("in/f"), []byte("theirs"), 0o644); err != nil {
											t.Error(err)
										}
									}
								})
							}
						}
						a.put("in/f", body)
						want := map[string][]byte{"out/": nil, "out/f": body}
						if again {
							want["in/"] = nil
						}
						if then == "new file" {
							want["in/f"] = []byte("theirs")
						}
						a.serverIs(want)
						a.drainer.Stop(5 * time.Second)
						testUploadStep = nil
						a.heard("rename", "in", "out")
						if again {
							a.heard("create", "", "in")
							a.redis.changed("d", "in")
						}
						a.listsSame()
					})
				})
			}
		}
	}
}

// news tells the app of the rename, and waits until it lists the new name.
func (a *followApp) news(from, to string) {
	a.t.Helper()
	a.heard("rename", from, to)
	untilTrue(a.t, "the new name is listed", func() bool { return a.store.LookupByPath(to) != nil })
}

func (a *followApp) goesOn() {
	pin.SetOffline(false)
	a.spool.SignalReady()
	a.drainer.wakeNonBlocking() // it looks for the link each two seconds
}

// The folder was deleted: it comes back with the save in it, as before. The same when a
// new folder has its name.
func TestASaveInADeletedFolderStays(t *testing.T) {
	for _, again := range []bool{false, true} {
		t.Run(fmt.Sprintf("new folder %v", again), func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				small, large := patternedPayload(smallFile, 1), patternedPayload(largeFile, 2)
				a.folders("in")
				pin.SetOffline(true)
				a.put("in/small", small)
				a.put("in/large", large)
				if again {
					if err := os.Mkdir(a.volume("new"), 0o755); err != nil { // another number for sure
						t.Fatal(err)
					}
				}
				if err := os.Remove(a.volume("in")); err != nil {
					t.Fatal(err)
				}
				if again {
					a.rename("new", "in")
				}
				a.goesOn()
				a.serverIs(map[string][]byte{"in/": nil, "in/small": small, "in/large": large})
			})
		})
	}
}

// The teammate made a file with the same name in the renamed folder: both stay. A save
// over a file that the folder took along replaces it, and no other one.
func TestATeammatesFileInTheRenamedFolderStays(t *testing.T) {
	for i, size := range []int{smallFile, largeFile} {
		for j, news := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d bytes/news %v", size, news), func(t *testing.T) {
				onFollowApp(t, i+j, func(t *testing.T, a *followApp) {
					mine, theirs := patternedPayload(size, 1), patternedPayload(size, 2)
					a.folders("in")
					pin.SetOffline(true)
					a.put("in/f.mov", mine)
					a.rename("in", "out")
					if err := os.WriteFile(a.volume("out/f.mov"), theirs, 0o644); err != nil {
						t.Fatal(err)
					}
					if news {
						a.news("in", "out")
						a.redis.changed("d", "out")
						untilTrue(t, "the teammate's file is listed", func() bool { return a.store.LookupByPath("out/f.mov") != nil })
					}
					a.goesOn()
					var copies []string
					untilTrue(t, "both are there", func() bool {
						copies, _ = filepath.Glob(a.volume("out/f (conflict*).mov"))
						return len(copies) == 1
					})
					rel, _ := filepath.Rel(a.volume(""), copies[0])
					a.serverIs(map[string][]byte{"out/": nil, "out/f.mov": theirs, rel: mine})
					a.redis.changed("d", "out")
					a.listsSame()
				})
			})
		}
	}
}

// A copy of a whole tree: the new folders and links in it go along.
func TestNewFoldersFollowTheRenamedFolder(t *testing.T) {
	for _, news := range []bool{false, true} {
		t.Run(fmt.Sprintf("news %v", news), func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				one, two := patternedPayload(smallFile, 1), patternedPayload(smallFile, 2)
				a.folders("in")
				pin.SetOffline(true)
				fs := &juiceFS{handler: a.srv.Handler()}
				for _, dir := range []string{"in/sub", "in/sub/deep"} {
					if err := fs.MkdirAll(dir, 0o755); err != nil {
						t.Fatal(err)
					}
				}
				a.put("in/sub/one", one)
				a.put("in/sub/deep/two", two)
				if err := fs.Symlink("sub/one", "in/link"); err != nil {
					t.Fatal(err)
				}
				a.rename("in", "out")
				if news {
					a.news("in", "out")
				}
				a.goesOn()
				untilTrue(t, "the link is made", func() bool { n, err := a.spool.Meta().CountPendingSymlinks(); return err == nil && n == 0 })
				a.serverIs(map[string][]byte{"out/": nil, "out/sub/": nil, "out/sub/one": one, "out/sub/deep/": nil, "out/sub/deep/two": two, "out/link": one})
				a.redis.changed("d", "/")
				a.redis.changed("d", "out")
				a.redis.changed("d", "out/sub")
				a.listsSame()
			})
		})
	}
}

// A program that goes on with the old name: its next file is in the renamed folder, and it
// finds the files that went there already.
func TestAProgramGoesOnWithTheOldName(t *testing.T) {
	onFollowApp(t, 0, func(t *testing.T, a *followApp) {
		metadata.StandInQuiet = 4 * time.Second
		one, two := patternedPayload(smallFile, 1), patternedPayload(largeFile, 2)
		a.folders("in")
		pin.SetOffline(true)
		a.put("in/one", one)
		a.rename("in", "out")
		a.news("in", "out")
		a.goesOn()
		a.uploaded("/in/one", "/out/one")
		untilTrue(t, "the file is in the renamed folder here too", func() bool { return a.store.LookupByPath("out/one") != nil })
		time.Sleep(2 * time.Second) // old names are looked at each second
		if _, _, err := a.c.v.Lookup("/in/one"); err != nil {
			t.Errorf("the program does not find its file by the old name: %v", err)
		}
		a.put("in/two", two)
		if err := os.WriteFile(a.volume("out/theirs"), one, 0o644); err != nil {
			t.Fatal(err)
		}
		a.serverIs(map[string][]byte{"out/": nil, "out/one": one, "out/two": two, "out/theirs": one})
		a.redis.changed("d", "out")
		a.listsSame()
		if _, _, err := a.c.v.Lookup("/in/one"); err == nil {
			t.Error("the old name still leads somewhere")
		}
	})
}

// The app dies while a save follows its folder: before the save has its new path, and after.
func TestTheAppDiesWhileASaveFollows(t *testing.T) {
	for i, step := range []string{"held", "moved"} {
		for j, size := range []int{smallFile, largeFile} {
			for k, sent := range []bool{false, true} { // every byte is on the server already
				t.Run(fmt.Sprintf("%s/%d bytes/sent %v", step, size, sent), func(t *testing.T) {
					onFollowApp(t, i+j+k, func(t *testing.T, a *followApp) {
						body := patternedPayload(size, 5)
						a.folders("in")
						var once sync.Once
						died := make(chan struct{})
						followHook = func(at, _, _ string) {
							if at == step {
								once.Do(func() { close(died); runtime.Goexit() })
							}
						}
						defer func() { followHook, testUploadStep = nil, nil }()
						rename := func() { a.rename("in", "out") }
						if sent {
							var r sync.Once
							testUploadStep = func(at string, _ *metadata.SpoolRow) {
								if at == "dated" || at == "begin" && size <= directMaxBytes {
									r.Do(rename)
								}
							}
							a.put("in/f", body)
						} else {
							pin.SetOffline(true)
							a.put("in/f", body)
							rename()
							a.goesOn()
						}
						select {
						case <-died:
						case <-time.After(20 * time.Second):
							t.Fatal("the save did not follow")
						}
						a.restart()
						a.serverIs(map[string][]byte{"out/": nil, "out/f": body})
						a.redis.changed("d", "out")
						a.redis.changed("d", "/")
						a.listsSame()
					})
				})
			}
		}
	}
}

// Two renames, one after the other, and one back to the old name.
func TestAFolderIsRenamedAgain(t *testing.T) {
	for _, end := range []string{"last", "in"} {
		t.Run(end, func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				body := patternedPayload(largeFile, 5)
				a.folders("in")
				var n atomic.Int32
				followHook = func(at, _, _ string) {
					if at == "moved" && n.Add(1) == 1 {
						a.rename("out", end)
					}
				}
				defer func() { followHook = nil }()
				pin.SetOffline(true)
				a.put("in/f", body)
				a.rename("in", "out")
				a.goesOn()
				a.serverIs(map[string][]byte{end + "/": nil, end + "/f": body})
			})
		})
	}
}

// A file that is larger than the room for waiting files goes to the server in parts while it
// is written. The folder is renamed before the first part or after some of them. The program
// goes on, also with its next file, by the only name that it knows.
func TestTheFolderIsRenamedDuringALargeSave(t *testing.T) {
	for first, news := range map[int]bool{1 << 20: false, testHalf: true} {
		t.Run(fmt.Sprintf("after %d MiB/news %v", first>>20, news), func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				deadline, patience := capacityWaitDeadline, roomPatience
				capacityWaitDeadline, roomPatience = time.Minute, 500*time.Millisecond
				defer func() { capacityWaitDeadline, roomPatience = deadline, patience }()
				a.spool.capCeiling.Store(testRoom)
				large, next := patternedPayload(testLarge, 1), patternedPayload(smallFile, 2)
				a.folders("in")
				f, err := a.c.v.OpenFile("/in/large", 0o644)
				if err != nil {
					t.Fatal(err)
				}
				write := func(part []byte) {
					for len(part) > 0 {
						n := min(len(part), 1<<16)
						if err := again(func() error { _, err := f.Write(part[:n]); return err }); err != nil {
							t.Fatal(err)
						}
						part = part[n:]
					}
				}
				write(large[:first])
				a.rename("in", "out")
				if news {
					a.heard("rename", "in", "out")
					untilTrue(t, "the new name is listed", func() bool { return a.store.LookupByPath("out") != nil })
				}
				write(large[first : testLarge-1<<20])
				// The first part is on the server only. The program reads it again.
				head := make([]byte, 1<<16)
				if err := again(func() error {
					r, err := a.c.v.Open("/in/large")
					if err != nil {
						return err
					}
					_, err = io.ReadFull(r, head)
					return err
				}); err != nil || !bytes.Equal(head, large[:len(head)]) {
					t.Errorf("the program cannot read the first part again: %v", err)
				}
				// The last part comes slowly, and old names are looked at each second.
				for at := testLarge - 1<<20; at < testLarge; at += 1 << 16 {
					time.Sleep(150 * time.Millisecond)
					write(large[at : at+1<<16])
				}
				if err := a.c.save("/in/next", next); err != nil {
					t.Errorf("the next file of the program: %v", err)
				}
				if err := again(f.Close); err != nil {
					t.Fatal(err)
				}
				a.serverIs(map[string][]byte{"out/": nil, "out/large": large, "out/next": next})
				a.redis.changed("d", "out")
				a.redis.changed("d", "/")
				a.listsSame()
			})
		})
	}
}

// The server does not say where the folder is: the upload waits, and that costs it no
// attempt. When the server has no name for the folder for a long time, the save goes by the
// old name: it must not wait for good.
func TestNoAnswerWhereTheFolderIs(t *testing.T) {
	limit := folderNonsenseFor
	folderNonsenseFor = 250 * time.Millisecond
	defer func() { folderNonsenseFor = limit }()
	for _, wrong := range []string{"error", "nothing"} {
		t.Run(wrong, func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				says := func(what string) { a.redis.mu.Lock(); a.redis.wrong = what; a.redis.mu.Unlock() }
				small, large := patternedPayload(smallFile, 1), patternedPayload(largeFile, 2)
				a.folders("in")
				pin.SetOffline(true)
				a.put("in/small", small)
				a.put("in/large", large)
				a.rename("in", "out")
				says(wrong)
				a.goesOn()
				if wrong == "error" {
					time.Sleep(time.Second) // 4x folderNonsenseFor: in half of that an upload by the old name would have started
					var waits, attempts int
					if err := a.store.DB().QueryRow(`SELECT count(*), max(drain_attempts) FROM spool_entries WHERE drain_state<>'done'`).Scan(&waits, &attempts); err != nil || waits != 2 || attempts > 1 {
						t.Errorf("%d saves wait after %d attempts (%v), want 2 after none", waits, attempts, err)
					}
					if _, err := os.Stat(a.volume("in")); err == nil {
						t.Error("the old folder is on the server again")
					}
					says("")
					a.serverIs(map[string][]byte{"out/": nil, "out/small": small, "out/large": large})
					return
				}
				a.serverIs(map[string][]byte{"out/": nil, "in/": nil, "in/small": small, "in/large": large})
			})
		})
	}
}

// This Mac made a file with the same name in the renamed folder too: both stay.
func TestAnotherSaveOfThisMacWaitsInTheRenamedFolder(t *testing.T) {
	for _, size := range []int{smallFile, largeFile} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				first, second := patternedPayload(size, 1), patternedPayload(size, 2)
				a.folders("in")
				pin.SetOffline(true)
				a.put("in/f.mov", first)
				a.rename("in", "out")
				a.news("in", "out")
				a.put("out/f.mov", second)
				a.goesOn()
				var copies []string
				untilTrue(t, "both are there", func() bool {
					copies, _ = filepath.Glob(a.volume("out/f (conflict*).mov"))
					return len(copies) == 1
				})
				rel, _ := filepath.Rel(a.volume(""), copies[0])
				a.serverIs(map[string][]byte{"out/": nil, "out/f.mov": second, rel: first})
			})
		})
	}
}

// A small new file goes to the server in one message, with the number of its folder. The
// rename comes before that number is read, and while the message is on its way. Another
// folder can have the old name by then.
func TestAFolderIsRenamedBeforeASmallFileIsSent(t *testing.T) {
	for _, when := range []string{"before", "on its way"} {
		for _, again := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/new folder %v", when, again), func(t *testing.T) {
				r := newFollowRig(t, "in")
				fake := withFakeCreateFiles(t, r.d)
				body := patternedPayload(smallFile, 3)
				r.save("in/f", body)
				var once sync.Once
				rename := func() {
					once.Do(func() {
						r.teammate("in", "out")
						if again {
							r.mkdir("in")
						}
					})
				}
				if when == "before" {
					testUploadStep = func(at string, _ *metadata.SpoolRow) {
						if at == "direct" {
							rename()
						}
					}
					defer func() { testUploadStep = nil }()
				} else {
					fake.before = func([]jfsNewFile) error { rename(); return nil }
				}
				r.upload()
				r.has("out/f", body)
				r.hasNot("in/f")
				if !again {
					r.hasNot("in")
				}
				if fake.count() == 0 {
					t.Error("no message was sent")
				}
			})
		}
	}
}

// A copy into a folder that nobody renames asks the server nothing more than before.
func TestACopyIntoAFolderThatStaysAsksNothing(t *testing.T) {
	r := newFollowRig(t, "in")
	for i := range 20 {
		r.save(fmt.Sprintf("in/small%d", i), patternedPayload(smallFile, byte(i)))
	}
	r.save("in/large", patternedPayload(largeFile, 1))
	r.upload()
	r.has("in/large", patternedPayload(largeFile, 1))
	if n := len(r.d.places.last); n != 0 {
		t.Errorf("the server was asked where %d folders are", n)
	}
}

// The teammate made a new folder with the old name and a file with the name of the save in
// it, and this Mac lists all of that before the upload. Afterwards it shows both files,
// without any further news.
func TestTheListAfterASwappedFolder(t *testing.T) {
	for _, size := range []int{smallFile, largeFile} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				mine, theirs := patternedPayload(size, 1), patternedPayload(size, 2)
				a.folders("in")
				pin.SetOffline(true)
				a.put("in/f", mine)
				a.rename("in", "out")
				a.news("in", "out")
				if err := os.Mkdir(a.volume("in"), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(a.volume("in/f"), theirs, 0o644); err != nil {
					t.Fatal(err)
				}
				a.heard("create", "", "in")
				a.redis.changed("d", "in")
				untilTrue(t, "new in/f listed", func() bool { return a.store.LookupByPath("in/f") != nil })
				a.goesOn()
				a.serverIs(map[string][]byte{"out/": nil, "out/f": mine, "in/": nil, "in/f": theirs})
				a.listsSame()
				for _, name := range []string{"in/f", "out/f"} {
					on, err := os.Stat(a.volume(name))
					if e := a.store.LookupByPath(name); err != nil || e == nil || e.Inode != inodeOf(on) {
						t.Errorf("%s: this Mac has the row %+v, the server the number %d", name, e, inodeOf(on))
					}
				}
			})
		})
	}
}

// The bytes of a save are on the server, and the app has not written that down when a
// teammate renames the folder. The upload is complete then: the save is not sent again, and
// not shown as failed. When the teammate deleted the file or changed it, the local copy is
// kept aside, as before.
func TestAnEndedUploadFollowsItsFolder(t *testing.T) {
	for i, then := range []string{"renamed", "renamed, new file at the old name", "renamed and restarted", "renamed and deleted", "renamed and replaced", "renamed, the file too"} {
		for j, size := range []int{smallFile, largeFile} {
			t.Run(fmt.Sprintf("%s/%d bytes", then, size), func(t *testing.T) {
				onFollowApp(t, i+j, func(t *testing.T, a *followApp) {
					mine, theirs := patternedPayload(size, 1), patternedPayload(size, 2)
					a.folders("in")
					want := map[string][]byte{"out/": nil, "out/f": mine}
					aside := 0
					var once sync.Once
					failed := make(chan struct{})
					defer func() { testUploadStep = nil }()
					testUploadStep = func(at string, _ *metadata.SpoolRow) {
						if at != "done" {
							return
						}
						once.Do(func() {
							// A listing changes the row meanwhile, and the end of the upload is held.
							row := *a.store.LookupByPath("in/f")
							row.Mode ^= 0o100
							if err := a.store.Insert(&row); err != nil {
								t.Error(err)
							}
							a.rename("in", "out")
							switch then {
							case "renamed, new file at the old name":
								if e := errors.Join(os.Mkdir(a.volume("in"), 0o755), os.WriteFile(a.volume("in/f"), theirs, 0o644)); e != nil {
									t.Error(e)
								}
								want["in/"], want["in/f"] = nil, theirs
							case "renamed and deleted":
								removeFile(t, a.volume("out/f"))
								delete(want, "out/f")
								aside = 1
							case "renamed, the file too":
								a.rename("out/f", "out/g")
								delete(want, "out/f")
								want["out/g"], aside = mine, 1
							case "renamed and replaced":
								swapFile(t, a.volume("out/f"), theirs)
								want["out/f"], aside = theirs, 1
							}
							close(failed)
						})
					}
					a.put("in/f", mine)
					select {
					case <-failed:
					case <-time.After(20 * time.Second):
						t.Fatal("precondition: nothing was uploaded")
					}
					if then == "renamed and restarted" {
						a.drainer.Stop(5 * time.Second)
						if ids, err := a.spool.Meta().HeldCompletions(); err != nil || len(ids) != 1 {
							t.Fatalf("precondition: held uploads %v, %v", ids, err)
						}
						a.restart()
					}
					a.serverIs(want)
					if n := setAsideCount(t, a.spool); n != aside {
						t.Errorf("%d files are shown as failed, want %d", n, aside)
					}
					for _, dir := range []string{"/", "out", "in"} {
						if _, err := os.Stat(a.volume(dir)); err == nil {
							a.redis.changed("d", dir)
						}
					}
					a.listsSame()
				})
			})
		}
	}
}

// An ended upload whose confirmation retries must keep the local copy aside and leave
// the teammate's timestamp alone when the teammate replaced the bytes with same-length
// content after renaming the parent folder or moving only the file.
func TestAnEndedUploadKeepsLocalCopyAfterSameLengthPeerEdit(t *testing.T) {
	for _, kind := range []string{"parent renamed", "file moved"} {
		t.Run(kind, func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				if kind == "file moved" {
					a.folders("in", "out")
				} else {
					a.folders("in")
				}
				mine, peer := patternedPayload(smallFile, 1), patternedPayload(smallFile, 2)
				var once sync.Once
				defer func() { testUploadStep = nil }()
				done := make(chan struct{})
				stamp := time.Unix(1700000000, 0)
				var local string
				testUploadStep = func(at string, r *metadata.SpoolRow) {
					if at != "done" {
						return
					}
					once.Do(func() {
						local = r.SpoolFile
						row := *a.store.LookupByPath("in/f")
						row.Mode ^= 0o100
						if err := a.store.Insert(&row); err != nil {
							t.Error(err)
						}
						if kind == "file moved" {
							a.rename("in/f", "out/f")
						} else {
							a.rename("in", "out")
						}
						if err := os.WriteFile(a.volume("out/f"), peer, 0o644); err != nil {
							t.Error(err)
						}
						if err := os.Chtimes(a.volume("out/f"), stamp, stamp); err != nil {
							t.Error(err)
						}
						close(done)
					})
				}
				a.put("in/f", mine)
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					t.Fatal("upload hook")
				}
				want := map[string][]byte{"out/": nil, "out/f": peer}
				if kind == "file moved" {
					want["in/"] = nil
				}
				a.serverIs(want)
				a.drainer.Stop(5 * time.Second)
				fi, err := os.Stat(a.volume("out/f"))
				if err != nil {
					t.Fatal(err)
				}
				_, err = os.Stat(local)
				if n := setAsideCount(t, a.spool); n != 1 || !fi.ModTime().Equal(stamp) || !os.IsNotExist(err) {
					t.Errorf("peer mtime preserved=%v, spool removed=%v, recovery copies=%d, want true, true, 1",
						fi.ModTime().Equal(stamp), os.IsNotExist(err), n)
				}
			})
		})
	}
}

// A new offline subfolder must follow its renamed parent rather than uploading into an
// unrelated replacement folder that took the old name before the feed arrived.
func TestANewOfflineFolderDoesNotUploadIntoAReplacementFolder(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		j := &juiceFS{handler: a.srv.Handler()}
		mine := []byte("mine")
		pin.SetOffline(true)
		if err := j.MkdirAll("in/sub", 0o755); err != nil {
			t.Fatal(err)
		}
		a.put("in/sub/f", mine)
		a.rename("in", "out")
		if err := os.Mkdir(a.volume("in"), 0o755); err != nil {
			t.Fatal(err)
		}
		a.goesOn()
		a.serverIs(map[string][]byte{"in/": nil, "out/": nil, "out/sub/": nil, "out/sub/f": mine})
	})
}

// A symlink created inside a new offline folder must follow its renamed parent together
// with the folder and files instead of stranding the subtree.
func TestALinkInsideANewOfflineFolderFollowsItsRenamedParent(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		j := &juiceFS{handler: a.srv.Handler()}
		mine := []byte("mine")
		pin.SetOffline(true)
		if err := j.MkdirAll("in/sub", 0o755); err != nil {
			t.Fatal(err)
		}
		a.put("in/sub/f", mine)
		if err := j.Symlink("f", "in/sub/link"); err != nil {
			t.Fatal(err)
		}
		a.rename("in", "out")
		a.goesOn()
		untilTrue(t, "link drained", func() bool {
			n, err := a.spool.Meta().CountPendingSymlinks()
			return err == nil && n == 0
		})
		untilTrue(t, "file drained", func() bool {
			var n int
			err := a.store.DB().QueryRow(`SELECT (SELECT count(*) FROM spool_entries WHERE drain_state<>'done')+(SELECT count(*) FROM pending_dirs)`).Scan(&n)
			return err == nil && n == 0
		})
		got, err := os.ReadFile(a.volume("out/sub/f"))
		if err != nil || !bytes.Equal(got, mine) {
			t.Errorf("out/sub/f=%q (%v), want %q", got, err, mine)
		}
		p, err := os.Readlink(a.volume("out/sub/link"))
		old, _ := os.Readlink(a.volume("in/sub/link"))
		if err != nil || p != "f" || old != "" {
			t.Errorf("out/sub/link=%q (%v) in/sub/link=%q", p, err, old)
		}
	})
}

// Two folders swapped on the server while both hold queued files with the same name must
// rotate cleanly instead of deadlocking on each other's destination path.
func TestSwappedFoldersWithSameFilenameDoNotDeadlock(t *testing.T) {
	t.Run("full app", func(t *testing.T) {
		onFollowApps(t, func(t *testing.T, a *followApp) {
			a.folders("in", "out")
			mine := []byte("mine")
			other := []byte("other")
			pin.SetOffline(true)
			a.put("in/f", mine)
			a.put("out/f", other)
			a.rename("out", "tmp")
			a.rename("in", "out")
			a.rename("tmp", "in")
			a.goesOn()
			a.serverIs(map[string][]byte{"in/": nil, "out/": nil, "out/f": mine, "in/f": other})
		})
	})
	t.Run("follow rig", func(t *testing.T) {
		r := newFollowRig(t, "in", "out")
		r.save("in/f", []byte("mine"))
		r.save("out/f", []byte("other"))
		r.teammate("in", "tmp")
		r.teammate("out", "in")
		r.teammate("tmp", "out")
		for i := 0; i < 12; i++ {
			drainAllForTest(t, r.d)
			time.Sleep(270 * time.Millisecond)
		}
		r.has("out/f", []byte("mine"))
		r.has("in/f", []byte("other"))
	})
}

// Deleting a child folder after renaming its parent must recreate only the deleted child
// beneath the surviving renamed parent rather than recreating the old parent tree.
func TestDeletedChildUnderRenamedFolderRecreatesUnderNewParent(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in", "in/sub")
		pin.SetOffline(true)
		a.put("in/sub/f", []byte("nested"))
		a.put("in/g", []byte("top"))
		a.rename("in", "out")
		if err := os.Remove(a.volume("out/sub")); err != nil {
			t.Fatal(err)
		}
		a.news("in", "out")
		a.goesOn()
		a.serverIs(map[string][]byte{"out/": nil, "out/g": []byte("top"), "out/sub/": nil, "out/sub/f": []byte("nested")})
	})
}

// Transient server lookup errors must not consume the grace window for nameless answers.
func TestFolderLookupErrorsDoNotConsumeMissingNameGrace(t *testing.T) {
	old := folderNonsenseFor
	folderNonsenseFor = time.Second
	defer func() { folderNonsenseFor = old }()
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		pin.SetOffline(true)
		a.put("in/f", []byte("mine"))
		a.rename("in", "out")
		says := func(w string) { a.redis.mu.Lock(); a.redis.wrong = w; a.redis.mu.Unlock() }
		says("error")
		a.goesOn()
		untilTrue(t, "first error", func() bool {
			a.drainer.places.mu.Lock()
			defer a.drainer.places.mu.Unlock()
			return len(a.drainer.places.last) > 0
		})
		time.Sleep(1200 * time.Millisecond)
		says("nothing")
		time.Sleep(500 * time.Millisecond)
		says("")
		a.serverIs(map[string][]byte{"out/": nil, "out/f": []byte("mine")})
	})
}

// Repeated lookups of a nonexistent child under a stand-in folder must not keep the old
// folder name alive indefinitely.
func TestFailedLookupsDoNotKeepStandInFolderAlive(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		metadata.StandInQuiet = 500 * time.Millisecond
		a.folders("in")
		pin.SetOffline(true)
		a.put("in/f", []byte("mine"))
		a.rename("in", "out")
		a.news("in", "out")
		a.goesOn()
		a.serverIs(map[string][]byte{"out/": nil, "out/f": []byte("mine")})
		for i := 0; i < 30; i++ {
			if _, _, err := a.c.v.Lookup("/in/absent"); err == nil {
				t.Fatal("unexpected hit")
			}
			if a.store.LookupByPath("in") == nil {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		ghost := a.store.LookupByPath("in") != nil
		if ghost {
			time.Sleep(2 * time.Second)
			t.Errorf("old name after 30 misses in 3s: present, after polling stops: present=%v", a.store.LookupByPath("in") != nil)
		}
	})
}

// A deleted stage directory with no waiting rows must not cause unbounded retention of
// subsequent temporary upload stage names after the startup sweep finishes.
func TestDeletedStageDirDoesNotRetainFutureStageNames(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})
	if err := spool.Meta().NoteStageDir("deleted", 1); err != nil {
		t.Fatal(err)
	}
	d.noteLeft()
	d.Start()
	defer d.Stop(5 * time.Second)
	untilTrue(t, "sweep done", func() bool { return d.sweep.done.Load() })
	for i := 1; i <= 1000; i++ {
		p, err := drainStagePath(fmt.Sprintf("%s/clip%d", d.fuseRoot, i), "0123456789abcdef", int64(i))
		if err != nil {
			t.Fatal(err)
		}
		d.noteStage(drainRoute{}, p)
	}
	n := 0
	d.sweep.own.Range(func(_, _ any) bool { n++; return true })
	if n != 0 {
		t.Errorf("completed sweep with no waiting rows retained %d subsequent stage names, want 0", n)
	}
}

// Ordinary saves into a folder that was not renamed make zero folder-location queries on
// either engine.
func TestOrdinarySavesIntoUnrenamedFolderAskNothing(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		want := map[string][]byte{"in/": nil}
		for i := 0; i < 21; i++ {
			name := fmt.Sprintf("in/f%d", i)
			size := smallFile
			if i == 20 {
				size = largeFile
			}
			want[name] = patternedPayload(size, byte(i))
			a.put(name, want[name])
		}
		a.serverIs(want)
		a.drainer.places.mu.Lock()
		defer a.drainer.places.mu.Unlock()
		if len(a.drainer.places.last) != 0 {
			t.Errorf("21 saves made folder location queries for %d inodes, want 0", len(a.drainer.places.last))
		}
	})
}

// An upload that already followed its folder earlier must still verify held server bytes
// before deleting its recovery copy or resetting a peer's timestamp on confirmation retry.
func TestAlreadyFollowedHeldUploadKeepsRecoveryCopy(t *testing.T) {
	for _, mode := range []string{"edit", "replace", "move-again-replace"} {
		t.Run(mode, func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				a.folders("in")
				pin.SetOffline(true)
				mine, peer := patternedPayload(smallFile, 1), patternedPayload(smallFile, 2)
				a.put("in/f", mine)
				a.rename("in", "out")
				dest := "out/f"
				if mode == "move-again-replace" {
					dest = "last/f"
				}
				var once sync.Once
				defer func() { testUploadStep = nil }()
				stamp := time.Unix(1700000000, 0)
				done := make(chan struct{})
				var local string
				testUploadStep = func(at string, r *metadata.SpoolRow) {
					if at != "done" {
						return
					}
					once.Do(func() {
						defer close(done)
						local = r.SpoolFile
						from, err := a.spool.Meta().FollowedFrom(r.ID)
						if from != "in/f" || err != nil || r.NFSPath != "out/f" {
							t.Errorf("unexpected move: %s to %s, %v", from, r.NFSPath, err)
							return
						}
						row := *a.store.LookupByPath("out/f")
						row.Mode ^= 0o100
						if err := a.store.Insert(&row); err != nil {
							t.Error(err)
						}
						if mode == "move-again-replace" {
							a.rename("out", "last")
						}
						if mode != "edit" {
							if err := os.WriteFile(a.volume("tmp"), peer, 0o644); err != nil {
								t.Error(err)
							}
							a.rename("tmp", dest)
						} else if err := os.WriteFile(a.volume(dest), peer, 0o644); err != nil {
							t.Error(err)
						}
						if err := os.Chtimes(a.volume(dest), stamp, stamp); err != nil {
							t.Error(err)
						}
					})
				}
				a.goesOn()
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					t.Fatal("no upload done hook")
				}
				want := map[string][]byte{dest: peer}
				if dest == "out/f" {
					want["out/"] = nil
				} else {
					want["last/"] = nil
				}
				a.serverIs(want)
				a.drainer.Stop(5 * time.Second)
				fi, err := os.Stat(a.volume(dest))
				if err != nil {
					t.Fatal(err)
				}
				_, err = os.Stat(local)
				if n := setAsideCount(t, a.spool); n != 1 || !fi.ModTime().Equal(stamp) {
					t.Errorf("already followed: recovery copies=%d, peer date intact=%v, spool removed=%v",
						n, fi.ModTime().Equal(stamp), os.IsNotExist(err))
				}
			})
		})
	}
}

// When cache invalidation fails (missing .control on mount or ENOSYS on a helper without
// refresh support), bytesNow must treat cache freshness as unproved so a held completion
// keeps the recovery copy aside and leaves the peer's timestamp intact.
func TestFailedCacheRefreshDoesNotProveHeldBytes(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		mine, peer := patternedPayload(smallFile, 1), patternedPayload(smallFile, 2)
		var once sync.Once
		done := make(chan struct{})
		stamp := time.Unix(1700000000, 0)
		var sawRefreshFail atomic.Bool
		// Restore the production refreshContentNow so mount hits missing .control and
		// direct hits folderHelper's ENOSYS.
		dropCachedBytes = func(h *JuiceMountHandler, ino uint64, name string) error {
			err := h.refreshContentNow(ino, name)
			if strings.HasSuffix(name, "out/f") && (errors.Is(err, syscall.ENOSYS) || controlFileMissing(err)) {
				sawRefreshFail.Store(true)
			}
			return err
		}
		defer func() { testUploadStep = nil }()
		testUploadStep = func(at string, r *metadata.SpoolRow) {
			if at != "done" {
				return
			}
			once.Do(func() {
				defer close(done)
				row := *a.store.LookupByPath("in/f")
				row.Mode ^= 0o100
				if err := a.store.Insert(&row); err != nil {
					t.Error(err)
				}
				a.rename("in", "out")
				// Even if the file on disk still matched mine (simulating a stale cached read),
				// a failed cache refresh must prevent proving a byte match and overwriting mtime.
				if err := os.WriteFile(a.volume("out/f"), mine, 0o644); err != nil {
					t.Error(err)
				}
				if err := os.Chtimes(a.volume("out/f"), stamp, stamp); err != nil {
					t.Error(err)
				}
				_ = peer
			})
		}
		a.put("in/f", mine)
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("upload done hook did not fire")
		}
		a.serverIs(map[string][]byte{"out/": nil, "out/f": mine})
		a.drainer.Stop(5 * time.Second)
		fi, err := os.Stat(a.volume("out/f"))
		if err != nil {
			t.Fatal(err)
		}
		if !sawRefreshFail.Load() {
			t.Fatal("expected real refreshContentNow to observe missing .control or ENOSYS")
		}
		if n := setAsideCount(t, a.spool); n != 1 || !fi.ModTime().Equal(stamp) {
			t.Errorf("failed refresh must not prove match: recovery=%d peer date intact=%v",
				n, fi.ModTime().Equal(stamp))
		}
	})
}

// A parent renamed and replaced immediately before the path-based mkdir fallback must
// not receive the offline subfolder or its waiting files.
func TestReplacementParentDuringMkdirFallbackFollowsMovedParent(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		pin.SetOffline(true)
		j := &juiceFS{handler: a.srv.Handler()}
		if err := j.MkdirAll("in/sub", 0o755); err != nil {
			t.Fatal(err)
		}
		a.put("in/sub/f", []byte("mine"))
		var once sync.Once
		hit := make(chan struct{})
		followHook = func(at, from, to string) {
			if at == "before-mkdir" && from == "in/sub" {
				once.Do(func() {
					a.rename("in", "out")
					if err := os.Mkdir(a.volume("in"), 0o755); err != nil {
						t.Error(err)
					}
					close(hit)
				})
			}
		}
		defer func() { followHook = nil }()
		a.goesOn()
		select {
		case <-hit:
		case <-time.After(10 * time.Second):
			t.Fatal("before-mkdir hook did not fire")
		}
		a.serverIs(map[string][]byte{"in/": nil, "out/": nil, "out/sub/": nil, "out/sub/f": []byte("mine")})
	})
}

// Reusing a deleted ancestor's name with new inodes, or renaming the surviving ancestor a
// second time (with or without restart), must still follow the original surviving ancestor.
func TestDeepDeletedAncestorReuseAndSecondRename(t *testing.T) {
	for _, mode := range []string{"deep", "reuse", "again", "again-restart"} {
		t.Run(mode, func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				a.folders("in", "in/a", "in/a/b", "in/a/b/c")
				pin.SetOffline(true)
				a.put("in/a/b/c/f", []byte("mine"))
				a.rename("in", "out")
				if mode == "reuse" {
					// Create the replacement tree BEFORE removing out/a so ext4 cannot
					// immediately recycle the deleted out/a/b/c inodes onto in/a/b.
					if err := os.MkdirAll(a.volume("in/a/b"), 0o755); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.RemoveAll(a.volume("out/a")); err != nil {
					t.Fatal(err)
				}
				end := "out"
				if mode == "again" || mode == "again-restart" {
					end = "last"
				}
				var once sync.Once
				moved := make(chan struct{})
				followHook = func(at, from, to string) {
					if at == "moved" && end == "last" {
						once.Do(func() { a.rename("out", "last"); close(moved) })
					}
				}
				defer func() { followHook = nil }()
				a.goesOn()
				if end == "last" {
					select {
					case <-moved:
					case <-time.After(8 * time.Second):
						t.Fatal("not moved")
					}
				}
				if mode == "again-restart" {
					a.restart()
				}
				want := map[string][]byte{
					end + "/":        nil,
					end + "/a/":      nil,
					end + "/a/b/":    nil,
					end + "/a/b/c/":  nil,
					end + "/a/b/c/f": []byte("mine"),
				}
				if mode == "reuse" {
					want["in/"] = nil
					want["in/a/"] = nil
					want["in/a/b/"] = nil
				}
				a.serverIs(want)
			})
		})
	}
}

// A stale pending-symlink scan whose row was moved by the directory worker before
// materialization must not recreate the old directory tree or a duplicate symlink.
func TestStaleLinkScanDoesNotRestoreOldTree(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		pin.SetOffline(true)
		j := &juiceFS{handler: a.srv.Handler()}
		if err := j.MkdirAll("in/sub", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := j.Symlink("target", "in/sub/l"); err != nil {
			t.Fatal(err)
		}
		a.rename("in", "out")
		paused := make(chan struct{})
		resume := make(chan struct{})
		var once sync.Once
		followHook = func(at, from, to string) {
			if at == "listed-links" && from == "in/sub/l" {
				once.Do(func() { close(paused); <-resume })
			}
		}
		defer func() { followHook = nil }()
		a.goesOn()
		select {
		case <-paused:
		case <-time.After(5 * time.Second):
			close(resume)
			t.Fatal("listed-links hook did not pause on in/sub/l")
		}
		moved := false
		for end := time.Now().Add(4 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			rows, _ := a.spool.Meta().ListPendingSymlinks()
			if len(rows) == 1 && rows[0].LinkPath == "out/sub/l" {
				moved = true
				break
			}
		}
		close(resume)
		if !moved {
			t.Fatal("directory worker did not move pending symlink while link scan was paused")
		}
		untilTrue(t, "end of links", func() bool { n, _ := a.spool.Meta().CountPendingSymlinks(); return n == 0 })
		if link, _ := os.Readlink(a.volume("in/sub/l")); link != "" {
			t.Errorf("duplicate link restored in/sub/l=%q", link)
		}
		if link, _ := os.Readlink(a.volume("out/sub/l")); link != "target" {
			t.Errorf("out/sub/l=%q, want target", link)
		}
	})
}

// Three-way folder rotations must progress cleanly for files, nested subfolders, pending
// symlinks (without UNIQUE constraint deadlock), and new offline subfolders (without
// assigning unnecessary conflict names).
func TestThreeWayFolderCycleWithLinksAndNewSubdirs(t *testing.T) {
	for _, mode := range []string{"three", "nested", "links", "newdirs"} {
		t.Run(mode, func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				a.folders("a", "b", "c")
				suffix := "/f"
				if mode == "nested" {
					a.folders("a/sub", "b/sub", "c/sub")
					suffix = "/sub/f"
				}
				pin.SetOffline(true)
				j := &juiceFS{handler: a.srv.Handler()}
				want := map[string][]byte{}
				for i, key := range []string{"a", "b", "c"} {
					dest := []string{"b", "c", "a"}[i]
					want[dest+"/"] = nil
					if mode == "newdirs" {
						if err := j.MkdirAll(key+"/sub", 0o755); err != nil {
							t.Fatal(err)
						}
						suffix = "/sub/f"
					}
					if suffix == "/sub/f" {
						want[dest+"/sub/"] = nil
					}
					a.put(key+suffix, []byte(key))
					want[dest+suffix] = []byte(key)
					if mode == "links" {
						if err := j.Symlink(key, key+"/l"); err != nil {
							t.Fatal(err)
						}
					}
				}
				a.rename("c", "tmp")
				a.rename("b", "c")
				a.rename("a", "b")
				a.rename("tmp", "a")
				a.goesOn()
				if mode == "links" {
					untilTrue(t, "all rotated links materialized", func() bool {
						n, err := a.spool.Meta().CountPendingSymlinks()
						return err == nil && n == 0
					})
					for k, v := range map[string]string{"a": "c", "b": "a", "c": "b"} {
						if got, err := os.Readlink(a.volume(k + "/l")); got != v || err != nil {
							n, _ := a.spool.Meta().CountPendingSymlinks()
							t.Errorf("pending=%d %s/l=%q want %q (%v)", n, k, got, v, err)
						}
					}
					return
				}
				a.serverIs(want)
				a.redis.changed("d", "/")
				a.listsSame()
			})
		})
	}
}

// File rename cycles longer than 64 directories must still close and rotate atomically.
func TestLongFileFollowCycleExceeding64Folders(t *testing.T) {
	var dirs []string
	for i := 0; i < 65; i++ {
		dirs = append(dirs, fmt.Sprintf("d%02d", i))
	}
	r := newFollowRig(t, dirs...)
	for _, dir := range dirs {
		r.save(dir+"/f", []byte(dir))
	}
	r.teammate(dirs[64], "tmp")
	for i := 63; i >= 0; i-- {
		r.teammate(dirs[i], dirs[i+1])
	}
	r.teammate("tmp", dirs[0])
	for pass := 0; pass < 2; pass++ {
		blocked := 0
		for i, dir := range dirs {
			row, err := r.spool.Meta().LookupByPath(dir + "/f")
			if err != nil {
				t.Fatal(err)
			}
			n, anc, err := r.spool.Meta().SaveFolderRef(row.ID)
			if err != nil {
				t.Fatal(err)
			}
			_, m, err := r.d.folderOf(drainRoute{}, row.NFSPath, n, anc)
			if err != nil || m == nil || m.dir != dirs[(i+1)%65] {
				t.Fatal(i, m, err)
			}
			_, err = r.d.followFolder(drainRoute{}, savedAt{
				id:    row.ID,
				name:  row.NFSPath,
				file:  row.SpoolFile,
				still: func() (bool, error) { return true, nil },
			}, nil, m)
			if errors.Is(err, errNameInUse) {
				blocked++
			} else if err != nil {
				t.Fatalf("pass %d dir %d: %v", pass+1, i, err)
			} else {
				r.upload()
				for j, dname := range dirs {
					r.has(dirs[(j+1)%65]+"/f", []byte(dname))
				}
				return
			}
		}
		if blocked == 65 {
			t.Errorf("pass %d: all 65 moves returned errNameInUse", pass+1)
		}
	}
}

// Interrupting a cyclic rotation between the spool transaction and mirror publication must
// never leave any temporary .jm-rotate-* row visible after restart.
func TestInterruptedCycleRotationLeavesNoTempRow(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in", "out")
		pin.SetOffline(true)
		a.put("in/f", []byte("mine"))
		a.put("out/f", []byte("another"))
		a.rename("in", "tmp")
		a.rename("out", "in")
		a.rename("tmp", "out")
		died := make(chan struct{}, 1)
		var once sync.Once
		followHook = func(at, from, to string) {
			if at == "before-show-cycle" {
				once.Do(func() {
					died <- struct{}{}
					runtime.Goexit()
				})
			}
		}
		defer func() { followHook = nil }()
		a.goesOn()
		select {
		case <-died:
		case <-time.After(12 * time.Second):
			t.Fatal("cycle rotation hook did not fire")
		}
		a.restart()
		a.serverIs(map[string][]byte{"in/": nil, "out/": nil, "out/f": []byte("mine"), "in/f": []byte("another")})
		a.redis.changed("d", "in")
		a.redis.changed("d", "out")
		a.redis.changed("d", "/")
		a.listsSame()
		for _, dir := range []string{"", "in", "out"} {
			children, err := a.store.ListChildren(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range children {
				if strings.HasPrefix(c.Name, ".jm-rotate-") {
					t.Errorf("after restart temporary mirror row persists: %q (localOnly=%t)", c.Path, c.LocalOnly)
				}
			}
		}
	})
}

// Active SpoolIndex lookups must never observe a missing entry while rotateAlong waits on
// a participant entry mutex.
func TestSpoolIndexHasNoGapDuringCycleRotation(t *testing.T) {
	r := newFollowRig(t, "a", "b")
	r.save("a/f", []byte("A"))
	r.save("b/f", []byte("B"))
	a, _ := r.spool.LookupActive("a/f")
	b, _ := r.spool.LookupActive("b/f")
	moves := []metadata.FollowedSaveMove{
		{ID: a.ID(), From: "a/f", To: "b/f", Folder: inodeOfPath(t, r.at("a"))},
		{ID: b.ID(), From: "b/f", To: "a/f", Folder: inodeOfPath(t, r.at("b"))},
	}
	b.mu.Lock()
	done := make(chan error, 1)
	go func() { _, _, err := r.spool.rotateAlong(moves); done <- err }()
	// Give rotateAlong time to reach b.adoptRename while b.mu is held.
	for end := time.Now().Add(150 * time.Millisecond); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if _, ok := r.spool.LookupActive("a/f"); !ok {
			break
		}
	}
	_, aok := r.spool.LookupActive("a/f")
	_, bok := r.spool.LookupActive("b/f")
	n := r.spool.index.Len()
	b.mu.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !aok || !bok || n != 2 {
		t.Errorf("during rotation a/f=%t b/f=%t entries=%d, after=%d", aok, bok, n, r.spool.index.Len())
	}
	if gotA, ok := r.spool.LookupActive("b/f"); !ok || gotA != a {
		t.Errorf("after rotation b/f=%v (%v), want entry a", gotA, ok)
	}
	if gotB, ok := r.spool.LookupActive("a/f"); !ok || gotB != b {
		t.Errorf("after rotation a/f=%v (%v), want entry b", gotB, ok)
	}
}

// A terminal failed row with no local file in a missing directory must not cause unbounded
// retention of future unrelated stage names after startup sweep finishes.
func TestFailedRowInMissingDirDoesNotRetainStageNames(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})
	q := spool.Meta()
	id, err := q.Insert("gone/f", filepath.Join(t.TempDir(), "local"))
	if err != nil {
		t.Fatal(err)
	}
	if err = q.MarkReady(id, 4, nil); err != nil {
		t.Fatal(err)
	}
	if ok, err := q.MarkFailed(id, "no space"); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err = q.NoteStageDir("gone", 1); err != nil {
		t.Fatal(err)
	}
	d.noteLeft()
	d.Start()
	defer d.Stop(5 * time.Second)
	untilTrue(t, "done", func() bool { return d.sweep.done.Load() })
	for i := 1; i <= 1000; i++ {
		p, err := drainStagePath(fmt.Sprintf("%s/clip%d", d.fuseRoot, i), "0123456789abcdef", int64(i))
		if err != nil {
			t.Fatal(err)
		}
		d.noteStage(drainRoute{}, p)
	}
	n := 0
	d.sweep.own.Range(func(_, _ any) bool { n++; return true })
	if n != 0 {
		t.Errorf("one failed row retained %d unrelated names", n)
	}
}

// A concurrent stage registration between moveAlong and stagesFollow must not erase the
// missing-directory marker and cancel orphan stage cleanup.
func TestConcurrentStageRegistrationDoesNotCancelFollowSweep(t *testing.T) {
	for _, interleave := range []bool{false, true} {
		t.Run(fmt.Sprint(interleave), func(t *testing.T) {
			r := newFollowRig(t, "in")
			r.save("in/f", []byte("mine"))
			d := r.d
			row, err := r.spool.Meta().LookupByPath("in/f")
			if err != nil {
				t.Fatal(err)
			}
			old := leaveStage(t, d, "in", row.ID, 1)
			r.teammate("in", "out")
			old = r.at("out/" + filepath.Base(old))
			d.sweep.started = time.Now()
			if err := r.spool.Meta().NoteStageDir("in", 1); err != nil {
				t.Fatal(err)
			}
			d.noteLeft()
			if _, done, err := d.sweepDrainStages(d.sweep.started); err != nil || !done {
				t.Fatal(done, err)
			}
			d.sweep.done.Store(true)
			if _, ok := d.sweep.gone.Load("in"); !ok {
				t.Fatal("missing marker")
			}
			followHook = func(at, from, to string) {
				if at == "moved" && interleave {
					d.noteStage(drainRoute{}, r.at("other/stage"))
				}
			}
			defer func() { followHook = nil }()
			r.upload()
			if !d.sweep.done.Load() {
				if _, done, err := d.sweepDrainStages(d.sweep.started); err != nil || !done {
					t.Fatal(err)
				}
			}
			if exists(old) {
				dirs, err := r.spool.Meta().StageDirs()
				t.Errorf("old stage remains, sweep done=%v, remembered dirs=%q err=%v",
					d.sweep.done.Load(), dirs, err)
			}
		})
	}
}

// Round-3 regression (#1): chmod inside nsMkdirInFolder must never follow a leaf symlink
// on mount or re-resolve a replaced leaf path on direct.
func TestMkdirInFolderChmodDoesNotFollowSymlinkOrHitReplacedFile(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		d := a.drainer
		rt := d.nsRoute()
		parent := inodeOfPath(t, a.volume("in"))
		victim := a.volume("unrelated")
		if err := os.WriteFile(victim, []byte("peer"), 0o600); err != nil {
			t.Fatal(err)
		}
		hit := false
		followHook = func(step, from, to string) {
			if step == "before-mkdir-chmod" && from == "in/sub" {
				hit = true
				a.rename("in/sub", "in/kept")
				if rt.active() {
					a.rename("unrelated", "in/sub")
					victim = a.volume("in/sub")
				} else {
					if err := os.Symlink("../unrelated", a.volume("in/sub")); err != nil {
						t.Error(err)
					}
				}
			}
		}
		defer func() { followHook = nil }()
		res, err := d.nsMkdirInFolder(rt, "in/sub", parent, 0o777, true, false)
		if !hit {
			t.Fatalf("chmod hook did not fire: res=%+v err=%v", res, err)
		}
		fi, serr := os.Stat(victim)
		if serr != nil {
			t.Fatal(serr)
		}
		keptIno := inodeOfPath(t, a.volume("in/kept"))
		if fi.Mode().Perm() != 0o600 {
			t.Errorf("peer mode 0600 became %04o (res=%+v keptDir=%d err=%v)",
				fi.Mode().Perm(), res, keptIno, err)
		}
		if err != nil {
			t.Errorf("chmod on created dir returned unexpected error: %v", err)
		} else if res.ino != keptIno {
			t.Errorf("returned ino=%d, want keptDir=%d", res.ino, keptIno)
		}
	})
}

// Round-3 regression (#2): when mkdir returns EEXIST, the existing child must be inspected
// relative to the verified parent fd / NodeRef so a concurrent rename+replacement cannot
// divert a queued subtree into the replacement directory.
func TestMkdirEEXISTInspectsExistingChildInVerifiedParent(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		pin.SetOffline(true)
		j := &juiceFS{handler: a.srv.Handler()}
		if err := j.MkdirAll("in/sub", 0o755); err != nil {
			t.Fatal(err)
		}
		a.put("in/sub/f", []byte("mine"))
		if err := os.Mkdir(a.volume("in/sub"), 0o755); err != nil {
			t.Fatal(err)
		}
		var once sync.Once
		hit := make(chan struct{})
		followHook = func(step, from, to string) {
			if step == "after-mkdir-eexist" && from == "in/sub" {
				once.Do(func() {
					a.rename("in", "out")
					if err := os.MkdirAll(a.volume("in/sub"), 0o755); err != nil {
						t.Error(err)
					}
					close(hit)
				})
			}
		}
		defer func() { followHook = nil }()
		a.goesOn()
		select {
		case <-hit:
		case <-time.After(8 * time.Second):
			t.Fatal("after-mkdir-eexist hook did not fire")
		}
		a.serverIs(map[string][]byte{
			"in/":       nil,
			"in/sub/":   nil,
			"out/":      nil,
			"out/sub/":  nil,
			"out/sub/f": []byte("mine"),
		})
	})
}

// Round-3 regression (#3): pending symlink creation and post-create readlink verification
// must bind to the saved parent folder inode instead of resolving by path.
func TestPendingSymlinkBindsCreateAndVerifyToParentInode(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		pin.SetOffline(true)
		j := &juiceFS{handler: a.srv.Handler()}
		if err := j.Symlink("target", "in/l"); err != nil {
			t.Fatal(err)
		}
		var once sync.Once
		hit := make(chan struct{})
		followHook = func(step, from, to string) {
			if step == "before-link-create" && from == "in/l" {
				once.Do(func() {
					a.rename("in", "out")
					if err := os.Mkdir(a.volume("in"), 0o755); err != nil {
						t.Error(err)
					}
					close(hit)
				})
			}
		}
		defer func() { followHook = nil }()
		a.goesOn()
		select {
		case <-hit:
		case <-time.After(6 * time.Second):
			t.Fatal("before-link-create hook did not fire")
		}
		untilTrue(t, "pending symlinks empty", func() bool {
			n, err := a.spool.Meta().CountPendingSymlinks()
			return err == nil && n == 0
		})
		bad, _ := os.Readlink(a.volume("in/l"))
		good, _ := os.Readlink(a.volume("out/l"))
		if bad != "" || good != "target" {
			t.Errorf("symlink misdirected: in/l=%q out/l=%q", bad, good)
		}
	})
}

// Round-3 regressions (#4 & #7): mixed swaps (dir<->link and dir<->file) must rotate all
// participating pending items together atomically without stranding links across restart or
// inventing conflict folder names.
func TestMixedPendingSwapDirAndLinkOrFile(t *testing.T) {
	for _, kind := range []string{"file", "link"} {
		t.Run(kind, func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				a.folders("a", "b")
				pin.SetOffline(true)
				j := &juiceFS{handler: a.srv.Handler()}
				if err := j.MkdirAll("a/sub", 0o755); err != nil {
					t.Fatal(err)
				}
				a.put("a/sub/f", []byte("A"))
				if kind == "file" {
					a.put("b/sub", []byte("B"))
				} else {
					if err := j.Symlink("where", "b/sub"); err != nil {
						t.Fatal(err)
					}
				}
				a.rename("a", "tmp")
				a.rename("b", "a")
				a.rename("tmp", "b")
				a.goesOn()
				untilTrue(t, "all pending drained", func() bool {
					var count int
					err := a.store.DB().QueryRow(
						`SELECT (SELECT count(*) FROM pending_dirs)+(SELECT count(*) FROM pending_symlinks)+(SELECT count(*) FROM spool_entries WHERE drain_state<>'done')`,
					).Scan(&count)
					return err == nil && count == 0
				})
				if got, err := os.ReadFile(a.volume("b/sub/f")); err != nil || string(got) != "A" {
					t.Errorf("b/sub/f = %q (%v), want A", got, err)
				}
				if kind == "file" {
					if got, err := os.ReadFile(a.volume("a/sub")); err != nil || string(got) != "B" {
						t.Errorf("a/sub = %q (%v), want B", got, err)
					}
				} else {
					if got, err := os.Readlink(a.volume("a/sub")); err != nil || got != "where" {
						t.Errorf("a/sub link = %q (%v), want where", got, err)
					}
					// Verify no stranded link survives a restart + 3 passes.
					a.restart()
					for n := 0; n < 3; n++ {
						a.drainer.materializePendingSymlinks()
					}
					rows, err := a.spool.Meta().ListPendingSymlinks()
					if err != nil {
						t.Fatal(err)
					}
					if len(rows) != 0 {
						t.Errorf("after restart pending symlinks remain: %+v", rows)
					}
				}
				// Ensure no conflict folder was invented under a/ or b/.
				_ = filepath.WalkDir(a.volume(""), func(p string, d fs.DirEntry, err error) error {
					if err == nil && strings.Contains(d.Name(), "(conflict") {
						t.Errorf("unexpected conflict entry created: %s", p)
					}
					return nil
				})
			})
		})
	}
}

// Round-3 regression (#5): a transient mirror write failure during a cyclic folder rotation
// must roll back the queue transaction together with the mirror so queue and mirror never
// diverge across retries or restarts.
func TestMirrorWriteFailureDuringCycleRotationDoesNotSplitQueue(t *testing.T) {
	for _, restartAfterFault := range []bool{false, true} {
		name := "retry"
		if restartAfterFault {
			name = "restart"
		}
		t.Run(name, func(t *testing.T) {
			onFollowApps(t, func(t *testing.T, a *followApp) {
				a.folders("a", "b")
				pin.SetOffline(true)
				j := &juiceFS{handler: a.srv.Handler()}
				for _, key := range []string{"a", "b"} {
					if err := j.MkdirAll(key+"/sub", 0o755); err != nil {
						t.Fatal(err)
					}
					a.put(key+"/sub/"+key, []byte(key))
				}
				a.rename("a", "tmp")
				a.rename("b", "a")
				a.rename("tmp", "b")
				var once sync.Once
				faulted := make(chan struct{})
				followHook = func(step, from, to string) {
					if step == "before-rotate-cycle" {
						once.Do(func() {
							_, err := a.store.DB().Exec(`CREATE TRIGGER rejectrotate BEFORE INSERT ON entries WHEN NEW.path='b/sub/a' BEGIN SELECT RAISE(ABORT,'test mirror failure'); END`)
							if err != nil {
								t.Error(err)
							}
						})
					}
					if step == "rotate-cycle-failed" {
						_, err := a.store.DB().Exec(`DROP TRIGGER IF EXISTS rejectrotate`)
						if err != nil {
							t.Error(err)
						}
						select {
						case <-faulted:
						default:
							close(faulted)
						}
					}
				}
				defer func() { followHook = nil }()
				a.goesOn()
				select {
				case <-faulted:
				case <-time.After(8 * time.Second):
					t.Fatal("mirror fault did not trigger")
				}
				if restartAfterFault {
					a.restart()
				}
				a.serverIs(map[string][]byte{
					"a/":      nil,
					"b/":      nil,
					"a/sub/":  nil,
					"b/sub/":  nil,
					"a/sub/b": []byte("b"),
					"b/sub/a": []byte("a"),
				})
				for _, dir := range []string{"a/sub", "b/sub", "a", "b", "/"} {
					a.redis.changed("d", dir)
				}
				a.listsSame()
			})
		})
	}
}

// Round-3 regression (#8): stage sweep must reconcile folder follows against its startup
// snapshot even when ENOENT races with recording gone or the old name was recreated empty.
func TestStageSweepReconcilesFollowedDirAcrossENOENTAndReuse(t *testing.T) {
	for _, mode := range []string{"enoent-race", "reused-empty-dir"} {
		t.Run(mode, func(t *testing.T) {
			r := newFollowRig(t, "in")
			r.save("in/f", []byte("mine"))
			d := r.d
			row, err := r.spool.Meta().LookupByPath("in/f")
			if err != nil {
				t.Fatal(err)
			}
			old := leaveStage(t, d, "in", row.ID, 1)
			r.teammate("in", "out")
			if mode == "reused-empty-dir" {
				r.mkdir("in")
			}
			old = r.at("out/" + filepath.Base(old))
			d.sweep.started = time.Now()
			if err := r.spool.Meta().NoteStageDir("in", 1); err != nil {
				t.Fatal(err)
			}
			d.noteLeft()
			hit := false
			if mode == "enoent-race" {
				followHook = func(step, from, to string) {
					if step == "before-sweep-gone" && from == "in" && !hit {
						hit = true
						r.upload()
					}
				}
				defer func() { followHook = nil }()
			}
			_, done, err := d.sweepDrainStages(d.sweep.started)
			if err != nil || !done {
				t.Fatalf("sweepDrainStages: done=%v err=%v", done, err)
			}
			d.sweep.done.Store(true)
			d.sweep.left.Range(func(_, _ any) bool { d.sweep.done.Store(false); return false })
			if mode == "enoent-race" {
				if !hit {
					t.Fatal("before-sweep-gone hook did not fire")
				}
				d.keepsStageNames()
			} else {
				r.upload()
			}
			if !d.sweep.done.Load() {
				if _, _, err := d.sweepDrainStages(d.sweep.started); err != nil {
					t.Fatal(err)
				}
			}
			r.has("out/f", []byte("mine"))
			if exists(old) {
				dirs, _ := r.spool.Meta().StageDirs()
				t.Errorf("%s: orphan stage survives, done=%t dirs=%q", mode, d.sweep.done.Load(), dirs)
			}
		})
	}
}

// Round-3 regression (#9): ENOTDIR on a former stage directory replaced by a regular file
// must be resolved so the sweep completes, and future stage names (>= sweep.started) must
// never accumulate in sweep.own even while a sweep remains unfinished.
func TestStageSweepHandlesENOTDIRAndBoundsFutureStageNames(t *testing.T) {
	t.Run("enotdir-resolved", func(t *testing.T) {
		s, d := newTestDrainer(t, DrainerConfig{})
		if err := os.WriteFile(filepath.Join(d.fuseRoot, "gone"), []byte("peer"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := s.Meta().NoteStageDir("gone", 1); err != nil {
			t.Fatal(err)
		}
		d.sweep.started = time.Now()
		d.noteLeft()
		_, done, err := d.sweepDrainStages(d.sweep.started)
		if err != nil || !done {
			t.Fatalf("ENOTDIR former stage dir did not resolve: done=%v err=%v", done, err)
		}
		if _, stillGone := d.sweep.gone.Load("gone"); stillGone {
			t.Errorf("gone marker still retained for replaced regular file")
		}
		for n := 1; n <= 500; n++ {
			p, e := drainStagePath(filepath.Join(d.fuseRoot, "ok/f"), "0123456789abcdef", int64(n))
			if e != nil {
				t.Fatal(e)
			}
			d.noteStage(drainRoute{}, p)
		}
		count := 0
		d.sweep.own.Range(func(_, _ any) bool { count++; return true })
		if count != 0 {
			t.Errorf("retained %d future stage names after ENOTDIR resolution", count)
		}
	})
	t.Run("unfinished-sweep-enforces-cutoff", func(t *testing.T) {
		if os.Getuid() == 0 {
			t.Skip("root reads mode 0000 directories")
		}
		s, d := newTestDrainer(t, DrainerConfig{})
		blocked := filepath.Join(d.fuseRoot, "blocked")
		if err := os.Mkdir(blocked, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(blocked, 0o755) })
		if err := s.Meta().NoteStageDir("blocked", 1); err != nil {
			t.Fatal(err)
		}
		d.sweep.started = time.Now()
		d.noteLeft()
		_, done, err := d.sweepDrainStages(d.sweep.started)
		if err == nil || done {
			t.Fatalf("expected unreadable dir to keep sweep unfinished: done=%v err=%v", done, err)
		}
		for n := 1; n <= 500; n++ {
			p, e := drainStagePath(filepath.Join(d.fuseRoot, "ok/f"), "0123456789abcdef", int64(n))
			if e != nil {
				t.Fatal(e)
			}
			d.noteStage(drainRoute{}, p)
		}
		count := 0
		d.sweep.own.Range(func(_, _ any) bool { count++; return true })
		if count != 0 {
			t.Errorf("unfinished sweep retained %d future stage names (>= sweep.started)", count)
		}
		// A stage stamped before sweep.started (wall clock jumped back) IS still tracked.
		backClock := filepath.Join(d.fuseRoot, "ok", fmt.Sprintf("%s0123456789abcdef-1-%x-1-f", drainStagePrefix, d.sweep.started.Add(-time.Minute).UnixNano()))
		d.noteStage(drainRoute{}, backClock)
		if _, ok := d.sweep.own.Load(filepath.Base(backClock)); !ok {
			t.Errorf("back-clock stage (< sweep.started) was not protected in sweep.own")
		}
	})
}

// Round-3 regression (#10): entry path/ID adoption and SpoolIndex re-keying must publish
// atomically under consistent lock order so concurrent observers never see two entries
// claiming the same path or an index key disagreeing with its entry's NFSPath.
func TestSpoolIndexRotatePublishesPathAndKeyAtomically(t *testing.T) {
	r := newFollowRig(t, "a", "b")
	r.save("a/f", []byte("A"))
	r.save("b/f", []byte("B"))
	a, ok := r.spool.LookupActive("a/f")
	if !ok {
		t.Fatal("missing a/f")
	}
	b, ok := r.spool.LookupActive("b/f")
	if !ok {
		t.Fatal("missing b/f")
	}
	inoA := inodeOfPath(t, r.at("a"))
	inoB := inodeOfPath(t, r.at("b"))

	stop := make(chan struct{})
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			// Acquire locks in canonical order (entries by ascending ID -> index.mu).
			a.mu.RLock()
			b.mu.RLock()
			r.spool.index.mu.RLock()
			pa, pb := a.nfsPath, b.nfsPath
			kA, kB := r.spool.index.byPath["a/f"], r.spool.index.byPath["b/f"]
			n := len(r.spool.index.byPath)
			mismatch := n != 2 || pa == pb || kA == nil || kB == nil || kA == kB || kA.nfsPath != "a/f" || kB.nfsPath != "b/f"
			var desc string
			if mismatch {
				var pKA, pKB string
				if kA != nil {
					pKA = kA.nfsPath
				}
				if kB != nil {
					pKB = kB.nfsPath
				}
				desc = fmt.Sprintf("inconsistent rotation snapshot: a=%q b=%q byPath[a/f]=%q byPath[b/f]=%q len=%d", pa, pb, pKA, pKB, n)
			}
			r.spool.index.mu.RUnlock()
			b.mu.RUnlock()
			a.mu.RUnlock()
			if mismatch {
				select {
				case errCh <- errors.New(desc):
				default:
				}
				return
			}
		}
	}()

	for i := 0; i < 60; i++ {
		pA, pB := a.NFSPath(), b.NFSPath()
		moves := []metadata.FollowedSaveMove{
			{ID: a.ID(), From: pA, To: pB, Folder: inoA},
			{ID: b.ID(), From: pB, To: pA, Folder: inoB},
		}
		if _, _, err := r.spool.rotateAlong(moves); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("rotateAlong iter %d: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}
}

// Round-4 regression (#1): nsMkdirInFolder must keep the created directory's identity
// through publication so a peer directory moved into the same name is never chmodded
// and its inode is never returned to waiting saves.
func TestMkdirInFolderPublishesCreatedDirectoryWithoutTouchingPeer(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in", "peer")
		if err := os.Chmod(a.volume("peer"), 0o700); err != nil {
			t.Fatal(err)
		}
		p := inodeOfPath(t, a.volume("in"))
		hit := false
		followHook = func(step, from, to string) {
			if step == "before-mkdir-chmod" && from == "in/sub" {
				hit = true
				a.rename(from, "in/kept")
				a.rename("peer", from)
			}
		}
		defer func() { followHook = nil }()
		d := a.drainer
		res, err := d.nsMkdirInFolder(d.nsRoute(), "in/sub", p, 0o777, true, false)
		if !hit {
			t.Fatal("before-mkdir-chmod hook missed")
		}
		st, e := os.Stat(a.volume("in/sub"))
		if e != nil {
			t.Fatal(e)
		}
		kept := inodeOfPath(t, a.volume("in/kept"))
		if st.Mode().Perm() != 0o700 || (err == nil && res.ino != kept) {
			t.Errorf("peer 0700 -> %04o peer=%d kept=%d returned=%d err=%v", st.Mode().Perm(), inodeOf(st), kept, res.ino, err)
		}
	})
}

// Round-4 regression (#1 delivery): end-to-end queued subdir + file delivery must preserve
// a concurrently swapped-in peer directory's permissions and deliver the queued file into
// the moved created directory on both mount and direct engines.
func TestMkdirInFolderDeliveryPreservesPeerModeAndRoutesSavesToKeptDir(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in", "peer")
		if err := os.Chmod(a.volume("peer"), 0o700); err != nil {
			t.Fatal(err)
		}
		pin.SetOffline(true)
		j := &juiceFS{handler: a.srv.Handler()}
		if err := j.MkdirAll("in/sub", 0o777); err != nil {
			t.Fatal(err)
		}
		a.put("in/sub/f", []byte("mine"))
		var once sync.Once
		hit := make(chan struct{})
		followHook = func(step, from, to string) {
			if step == "before-mkdir-chmod" && from == "in/sub" {
				once.Do(func() {
					a.rename(from, "in/kept")
					a.rename("peer", from)
					close(hit)
				})
			}
		}
		defer func() { followHook = nil }()
		a.goesOn()
		select {
		case <-hit:
		case <-time.After(5 * time.Second):
			t.Fatal("before-mkdir-chmod hook did not fire")
		}
		untilTrue(t, "drained", func() bool {
			var n int
			e := a.store.DB().QueryRow("SELECT (SELECT count(*) FROM pending_dirs)+(SELECT count(*) FROM spool_entries WHERE drain_state<>'done')").Scan(&n)
			return e == nil && n == 0
		})
		st, e := os.Stat(a.volume("in/sub"))
		if e != nil {
			t.Fatal(e)
		}
		good, _ := os.ReadFile(a.volume("in/kept/f"))
		bad, _ := os.ReadFile(a.volume("in/sub/f"))
		if st.Mode().Perm() != 0o700 || string(good) != "mine" || bad != nil {
			t.Errorf("peer mode 0700 now %04o kept/f=%q peer/f=%q", st.Mode().Perm(), good, bad)
		}
	})
}

// Round-4 regression (#4): a one-time mirror failure during non-cycle pending symlink
// follow must roll back the queue move atomically so retry and restart do not leave a
// phantom local link and stand-in parent behind.
func TestPendingSymlinkFollowCommitsMirrorAtomicallyAcrossRestart(t *testing.T) {
	onFollowApps(t, func(t *testing.T, a *followApp) {
		a.folders("in")
		pin.SetOffline(true)
		j := &juiceFS{handler: a.srv.Handler()}
		if e := j.Symlink("target", "in/l"); e != nil {
			t.Fatal(e)
		}
		a.rename("in", "out")
		a.heard("rename", "in", "out")
		untilTrue(t, "listed out", func() bool { return a.store.LookupByPath("out") != nil })
		if _, e := a.store.DB().Exec("CREATE TRIGGER rejectlink BEFORE DELETE ON entries WHEN OLD.path='in/l' BEGIN SELECT RAISE(ABORT,'test link failure'); END"); e != nil {
			t.Fatal(e)
		}
		a.goesOn()
		// Wait briefly for the first follow attempt to hit the trigger, then drop it.
		time.Sleep(350 * time.Millisecond)
		if _, e := a.store.DB().Exec("DROP TRIGGER rejectlink"); e != nil {
			t.Fatal(e)
		}
		untilTrue(t, "queue empty", func() bool { n, e := a.spool.Meta().CountPendingSymlinks(); return e == nil && n == 0 })
		a.restart()
		for i := 0; i < 4; i++ {
			a.redis.changed("d", "/")
			a.redis.changed("d", "out")
			time.Sleep(250 * time.Millisecond)
		}
		dest, err := os.Readlink(a.volume("out/l"))
		if err != nil || dest != "target" {
			t.Errorf("server out/l = %q (%v), want target", dest, err)
		}
		if old := a.store.LookupByPath("in/l"); old != nil {
			t.Errorf("empty queue after restart out/l=%q stale in/l local=%v in remains=%v", dest, old.LocalOnly, a.store.LookupByPath("in") != nil)
		}
	})
}

// Round-4 regression (#6): a stage opened between NewDrainer and Start must not be
// swept as an orphan when Start launches the startup sweep.
func TestStageSweepPreservesOpenStageCreatedBeforeStart(t *testing.T) {
	for _, before := range []bool{true, false} {
		t.Run(map[bool]string{true: "before", false: "after"}[before], func(t *testing.T) {
			s, d := newTestDrainer(t, DrainerConfig{PollFallback: 50 * time.Millisecond})
			e := writeSpoolEntry(t, s, "/proj/clip.mov", []byte("x"))
			dir := filepath.Join(d.fuseRoot, "proj")
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			inst, _ := d.instanceID()
			old := leaveStage(t, d, "proj", e.ID(), 99)
			if err := s.Meta().NoteStageDir("proj", 1); err != nil {
				t.Fatal(err)
			}
			if !before {
				d.Start()
				defer d.Stop(2 * time.Second)
			}
			stage, err := d.createDrainStageRoute(drainRoute{}, filepath.Join(dir, "clip.mov"), inst, e.ID())
			if err != nil {
				t.Fatal(err)
			}
			defer stage.f.Close()
			if before {
				d.Start()
				defer d.Stop(2 * time.Second)
			}
			untilTrue(t, "swept", func() bool { return d.sweep.done.Load() })
			_, ferr := stage.f.Stat()
			if exists(old) || !exists(stage.path) {
				t.Errorf("old exists=%v live path exists=%v open handle stat=%v", exists(old), exists(stage.path), ferr)
			}
		})
	}
}

// Round-4 regression (#7): restarting between a sweep and folder follow must retain
// rescan eligibility so an orphan stage in the renamed destination is still removed.
func TestStageSweepRetainsRescanAcrossRestartBeforeFollow(t *testing.T) {
	r := newFollowRig(t, "in")
	r.save("in/f", []byte("mine"))
	d := r.d
	row, e := r.spool.Meta().LookupByPath("in/f")
	if e != nil {
		t.Fatal(e)
	}
	old := leaveStage(t, d, "in", row.ID, 1)
	r.teammate("in", "out")
	r.mkdir("in")
	if e := r.spool.Meta().NoteStageDir("in", 1); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 2; i++ {
		if i == 1 {
			d, e = NewDrainer(r.spool, DrainerConfig{FuseRoot: r.root})
			if e != nil {
				t.Fatal(e)
			}
			d.ns = r.d.ns
			d.onDrainCommit = r.d.onDrainCommit
			d.onDrainAdmission = r.d.onDrainAdmission
			d.onDrainEffects = r.d.onDrainEffects
			r.d = d
			r.jfs.handler.drainer.Store(d)
		}
		d.noteLeft()
		n, done, e := d.sweepDrainStages(d.sweep.started)
		if e != nil || !done {
			t.Fatal(n, done, e)
		}
		d.sweep.done.Store(true)
		d.keepsStageNames()
	}
	r.upload()
	r.has("out/f", []byte("mine"))
	if !d.sweep.done.Load() {
		if _, _, err := d.sweepDrainStages(d.sweep.started); err != nil {
			t.Fatal(err)
		}
	}
	if exists(r.at("out/" + filepath.Base(old))) {
		t.Errorf("orphan at out survived process restart before follow, done=%v", d.sweep.done.Load())
	}
}

func TestMkdirInFolderKeepsPeerEmptyDir(t *testing.T) {
	onFollowApp(t, 0, func(t *testing.T, a *followApp) {
		a.folders("in")
		p := inodeOfPath(t, a.volume("in"))
		if err := os.Mkdir(a.volume("in/sub"), 0o700); err != nil {
			t.Fatal(err)
		}
		peer := inodeOfPath(t, a.volume("in/sub"))
		d := a.drainer
		res, err := d.nsMkdirInFolder(d.nsRoute(), "in/sub", p, 0o755, false, false)
		if err != nil {
			t.Fatal(err)
		}
		now := inodeOfPath(t, a.volume("in/sub"))
		if now != peer || !res.existed || res.ino != peer {
			t.Errorf("peer empty folder replaced: peer=%d now=%d res=%+v", peer, now, res)
		}
	})
}
