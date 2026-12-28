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
	"sync"
	"sync/atomic"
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
	direct := cell%2 == 1
	t.Run(map[bool]string{false: "mount", true: "direct"}[direct], func(t *testing.T) {
		onFolderHelper.Store(direct)
		defer onFolderHelper.Store(false)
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
	folderNonsenseFor = time.Second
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
					time.Sleep(4 * time.Second) // in half of that an upload by the old name was not seen yet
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
				time.Sleep(time.Second)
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
			time.Sleep(100 * time.Millisecond)
		}
		ghost := a.store.LookupByPath("in") != nil
		time.Sleep(2 * time.Second)
		if ghost {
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
