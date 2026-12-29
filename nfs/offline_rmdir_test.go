//go:build linux || darwin

package nfs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// SAVE-75: TextEdit creates NAME.txt.sb-... while online, saves when the link drops,
// and calls RMDIR on the empty helper folder while offline. Once the link returns,
// no .sb-* helper folder remains on this Mac or on the server.
func (a *offlineApp) hasOwnFolder(name string) {
	a.t.Helper()
	a.hasFolder(name)
	a.arrives()
	untilTrue(a.t, name+" settled", func() bool {
		return !a.drainer.makingFolders.Load() && !a.store.ForegroundOwned(name)
	})
}

func TestOfflineTextEditHelperFolderRemovedWhenLinkReturns(t *testing.T) {
	t.Run("helper folder empty on server when link drops", func(t *testing.T) {
		onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
			a := start(t)
			a.onServer("/NAME.txt", moveOld)
			a.known("NAME.txt")
			helper := "NAME.txt.sb-1a2b3c4d-abcdef"
			a.hasOwnFolder(helper)

			a.offline()
			jfs := a.fs()
			a.quick("save new file inside helper", func() bool {
				return a.c.save("/"+helper+"/new.txt", moveSaves[0])
			})
			a.quick("move old file into helper", func() bool {
				return a.c.renameStatus("/NAME.txt", "/"+helper+"/old.txt") == stOK
			})
			a.quick("move new file into place", func() bool {
				return a.c.renameStatus("/"+helper+"/new.txt", "/NAME.txt") == stOK
			})
			a.quick("remove old file from helper", func() bool {
				return a.c.remove("/"+helper+"/old.txt") == stOK
			})
			a.soon("rmdir empty helper offline", func() error {
				return jfs.RemoveDirectory(helper)
			})

			want := map[string][]byte{"NAME.txt": moveSaves[0]}
			a.shows("offline", want)
			a.restart()
			a.shows("after restart", want)

			a.online()
			a.arrives()
			a.ends(want)
			if _, _, exists := a.has(helper); exists {
				t.Errorf("helper folder %q still exists on server after link returned", helper)
			}
			if _, err := jfs.Lstat(helper); !os.IsNotExist(err) {
				t.Errorf("helper folder %q still listed on Mac: %v", helper, err)
			}
		})
	})

	t.Run("old file moved into helper online before link drops", func(t *testing.T) {
		onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
			a := start(t)
			a.onServer("/NAME.txt", moveOld)
			a.known("NAME.txt")
			helper := "NAME.txt.sb-99887766-fedcba"
			a.hasOwnFolder(helper)
			// TextEdit moves old NAME.txt into the helper folder while still online,
			// so the server's helper folder is NOT empty until that waiting child delete settles.
			if a.c.renameStatus("/NAME.txt", "/"+helper+"/old.txt") != stOK {
				t.Fatalf("online move into helper failed: %v", a.c.log)
			}

			a.offline()
			jfs := a.fs()
			a.quick("save new file inside helper", func() bool {
				return a.c.save("/"+helper+"/new.txt", moveSaves[0])
			})
			a.quick("move new file into place", func() bool {
				return a.c.renameStatus("/"+helper+"/new.txt", "/NAME.txt") == stOK
			})
			a.quick("remove old file from helper offline", func() bool {
				return a.c.remove("/"+helper+"/old.txt") == stOK
			})
			a.soon("rmdir empty helper offline", func() error {
				return jfs.RemoveDirectory(helper)
			})

			want := map[string][]byte{"NAME.txt": moveSaves[0]}
			a.restart()
			a.online()
			a.arrives()
			a.ends(want)
			if _, _, exists := a.has(helper); exists {
				t.Errorf("helper folder %q still exists on server after link returned", helper)
			}
		})
	})

	t.Run("link dies during rmdir of own empty folder", func(t *testing.T) {
		was := mountRemove
		defer func() { mountRemove = was }()
		a := startOfflineApp(t)
		helper := "NAME.txt.sb-deadlink"
		a.hasOwnFolder(helper)

		mountRemove = func(name string) error {
			mountRemove = was
			a.offline()
			return &os.PathError{Op: "remove", Path: name, Err: os.ErrDeadlineExceeded}
		}
		if err := a.fs().RemoveDirectory(helper); err != nil {
			t.Fatalf("RemoveDirectory while link died: %v", err)
		}
		a.online()
		a.arrives()
		a.treeIs(map[string][]byte{})
	})
}

// SAVE-75 safety guards: NEVER remove a teammate's folder or any non-empty folder.
func TestOfflineRemoveEmptyOwnFolderSafetyGuards(t *testing.T) {
	t.Run("teammate empty folder refused offline", func(t *testing.T) {
		a := startOfflineApp(t)
		if err := os.Mkdir(filepath.Join(a.nas, "teammate_dir"), 0o755); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Lstat(filepath.Join(a.nas, "teammate_dir"))
		if err != nil {
			t.Fatal(err)
		}
		if err := a.store.Insert(metadata.MakeEntry("teammate_dir", true, 0, fi.ModTime(), statInode(fi))); err != nil {
			t.Fatal(err)
		}
		a.offline()
		if err := a.fs().RemoveDirectory("teammate_dir"); !errors.Is(err, pin.ErrOfflineNotAvailable) {
			t.Fatalf("RemoveDirectory(teammate_dir) = %v, want ErrOfflineNotAvailable", err)
		}
		a.online()
		if _, _, exists := a.has("teammate_dir"); !exists {
			t.Fatal("teammate's folder disappeared")
		}
	})

	t.Run("non-empty own folder returns ENOTEMPTY offline", func(t *testing.T) {
		a := startOfflineApp(t)
		a.hasOwnFolder("own_full")
		a.onServer("/own_full/inside.txt", moveOld)
		a.known("own_full/inside.txt")
		a.offline()
		if err := a.fs().RemoveDirectory("own_full"); !errors.Is(err, syscall.ENOTEMPTY) {
			t.Fatalf("RemoveDirectory(own_full) = %v, want ENOTEMPTY", err)
		}
		a.online()
		a.treeIs(map[string][]byte{"own_full/": nil, "own_full/inside.txt": moveOld})
	})

	t.Run("teammate adds a file to own folder while offline: folder and file stay", func(t *testing.T) {
		onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
			a := start(t)
			a.hasOwnFolder("shared_tmp")
			a.offline()
			a.soon("rmdir own empty folder offline", func() error {
				return a.fs().RemoveDirectory("shared_tmp")
			})
			// Teammate puts a file inside shared_tmp on the server while this Mac is offline.
			if a.cl != nil {
				a.cl.mu.Lock()
				dirIno, _ := a.cl.resolveInoLocked("shared_tmp")
				fileIno := uint64(9001)
				now := time.Now().UnixNano()
				a.cl.children[dirIno]["teammate.txt"] = fileIno
				a.cl.attrs[fileIno] = wire.Attr{Inode: fileIno, Type: 1, Mode: 0o644, Size: uint64(len(moveOld)), Mtime: now, Ctime: now, Nlink: 1}
				a.cl.data[fileIno] = bytes.Clone(moveOld)
				a.cl.mu.Unlock()
			} else {
				a.behindTheLink(func() error {
					return os.WriteFile(filepath.Join(a.nas, "shared_tmp", "teammate.txt"), moveOld, 0o644)
				})
			}
			a.online()
			a.arrives()
			if _, _, exists := a.has("shared_tmp/teammate.txt"); !exists {
				t.Fatal("teammate's file inside shared_tmp was lost")
			}
			if _, _, exists := a.has("shared_tmp"); !exists {
				t.Fatal("shared_tmp was removed despite having teammate's file")
			}
			if fi, err := a.fs().Lstat("shared_tmp"); err != nil || !fi.IsDir() {
				t.Errorf("this Mac does not list restored shared_tmp: %v, %v", fi, err)
			}
		})
	})

	t.Run("teammate replaces own folder with new empty folder while offline: new folder stays", func(t *testing.T) {
		a := startOfflineApp(t)
		a.hasOwnFolder("replaced_dir")
		origFI, err := os.Lstat(filepath.Join(a.nas, "replaced_dir"))
		if err != nil {
			t.Fatal(err)
		}
		a.offline()
		a.soon("rmdir own empty folder offline", func() error {
			return a.fs().RemoveDirectory("replaced_dir")
		})
		// Teammate deletes replaced_dir and creates a brand-new folder (different inode).
		var newIno uint64
		a.behindTheLink(func() error {
			if err := os.Remove(filepath.Join(a.nas, "replaced_dir")); err != nil {
				return err
			}
			// Keep an extra file temporarily so the filesystem does not immediately recycle the inode.
			holder := filepath.Join(a.nas, ".inode-holder")
			if err := os.WriteFile(holder, []byte("x"), 0o644); err != nil {
				return err
			}
			defer os.Remove(holder)
			if err := os.Mkdir(filepath.Join(a.nas, "replaced_dir"), 0o755); err != nil {
				return err
			}
			fi, err := os.Lstat(filepath.Join(a.nas, "replaced_dir"))
			if err != nil {
				return err
			}
			newIno = statInode(fi)
			return nil
		})
		if newIno == statInode(origFI) {
			t.Skip("filesystem recycled directory inode immediately")
		}
		a.online()
		a.arrives()
		fi, err := os.Lstat(filepath.Join(a.nas, "replaced_dir"))
		if err != nil || !fi.IsDir() || statInode(fi) != newIno {
			t.Fatalf("teammate's replacement folder was lost or changed: %v, %v", fi, err)
		}
	})

	t.Run("teammate races a file into own folder right before rmdir: folder restored home", func(t *testing.T) {
		a := startOfflineApp(t)
		a.hasOwnFolder("raced_dir")
		a.offline()
		a.soon("rmdir own empty folder offline", func() error {
			return a.fs().RemoveDirectory("raced_dir")
		})
		injected := false
		onSettle(t, func(after bool, call, name string) error {
			if !after && call == "rename" && strings.HasSuffix(name, "raced_dir") && !injected {
				injected = true
				return os.WriteFile(filepath.Join(a.nas, "raced_dir", "raced.txt"), moveOld, 0o644)
			}
			return nil
		})
		a.online()
		a.arrives()
		a.treeIs(map[string][]byte{"raced_dir/": nil, "raced_dir/raced.txt": moveOld})
	})

	t.Run("own empty folder removed then recreated offline", func(t *testing.T) {
		onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
			a := start(t)
			a.hasOwnFolder("reused_dir")
			a.offline()
			a.soon("rmdir offline", func() error { return a.fs().RemoveDirectory("reused_dir") })
			a.mkdir("reused_dir", 0o755)
			a.quick("save in recreated dir", func() bool {
				return a.c.save("/reused_dir/fresh.txt", moveSaves[0])
			})
			a.restart()
			a.online()
			a.arrives()
			if _, _, exists := a.has("reused_dir"); !exists {
				t.Fatal("reused_dir missing on server")
			}
			if _, _, exists := a.has("reused_dir/fresh.txt"); !exists {
				t.Fatal("reused_dir/fresh.txt missing on server")
			}
		})
	})

	t.Run("nested own empty folders removed bottom-up offline", func(t *testing.T) {
		onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
			a := start(t)
			a.hasOwnFolder("nest")
			a.hasOwnFolder("nest/sub")
			a.offline()
			a.soon("rmdir child", func() error { return a.fs().RemoveDirectory("nest/sub") })
			a.soon("rmdir parent", func() error { return a.fs().RemoveDirectory("nest") })
			a.restart()
			a.online()
			a.arrives()
			if _, _, exists := a.has("nest/sub"); exists {
				t.Fatal("nest/sub still exists on server")
			}
			if _, _, exists := a.has("nest"); exists {
				t.Fatal("nest still exists on server")
			}
		})
	})

	t.Run("teammate replaces own folder with a regular file while offline: file stays", func(t *testing.T) {
		a := startOfflineApp(t)
		a.hasOwnFolder("was_dir")
		a.offline()
		a.soon("rmdir own empty folder offline", func() error { return a.fs().RemoveDirectory("was_dir") })
		a.behindTheLink(func() error {
			if err := os.Remove(filepath.Join(a.nas, "was_dir")); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(a.nas, "was_dir"), moveOld, 0o644)
		})
		a.online()
		a.arrives()
		a.treeIs(map[string][]byte{"was_dir": moveOld})
	})
}

// SAVE-75 (75-1): if rmdir is refused after stepAside renamed the folder to
// .nfs.<ino>..., giveUpMove -> keepName -> goesBack must persist m.To = m.Home
// and settleRestoreDir must restore the folder home (never leaving it stranded
// at .nfs.<ino>...).
func TestOfflineRemoveEmptyOwnFolderGiveUpAfterStepAsideRestoresHome(t *testing.T) {
	prev := moveGivesUpAfter
	moveGivesUpAfter = 0
	t.Cleanup(func() { moveGivesUpAfter = prev })

	a := startOfflineApp(t)
	a.hasOwnFolder("helper.sb-giveup")
	a.offline()
	a.soon("rmdir own empty folder offline", func() error {
		return a.fs().RemoveDirectory("helper.sb-giveup")
	})

	var rmdirRefused atomic.Int32
	onSettle(t, func(after bool, call, name string) error {
		if !after && call == "rmdir" && isAside(name) {
			rmdirRefused.Add(1)
			return syscall.EACCES
		}
		return nil
	})

	a.online()
	a.arrives()

	if rmdirRefused.Load() < sentTries {
		t.Fatalf("expected at least %d rmdir refusals to trigger giveUpMove, got %d", sentTries, rmdirRefused.Load())
	}
	a.treeIs(map[string][]byte{"helper.sb-giveup/": nil})
}

// SAVE-75 (75-1): if the app crashes after stepAside moved an own folder to
// .nfs.<ino>... and the mirror lists that aside path on startup, checkMoves
// must cleanly convert the record via goesBack and restore the folder home on
// reconnect without PutWaitingMoves rejecting it.
func TestOfflineRemoveEmptyOwnFolderCheckMovesAfterStepAsideCrash(t *testing.T) {
	a := startOfflineApp(t)
	a.hasOwnFolder("helper.sb-checkmoves")
	row := a.store.LookupByPath("helper.sb-checkmoves")
	if row == nil {
		t.Fatal("missing mirror row for helper.sb-checkmoves")
	}
	dirIno := a.srv.Handler().fileOf(row.Inode)
	a.offline()
	a.soon("rmdir own empty folder offline", func() error {
		return a.fs().RemoveDirectory("helper.sb-checkmoves")
	})

	var stepped atomic.Bool
	var asideName string
	onSettle(t, func(after bool, call, name string) error {
		if !after && call == "rmdir" && isAside(name) {
			asideName = name
			stepped.Store(true)
			return errServerSilent
		}
		return nil
	})

	a.online()
	untilTrue(t, "folder stepped aside", stepped.Load)
	a.offline()
	settleHook.Store(nil)

	// Simulate the mirror listing the .nfs.<ino>... path across crash/restart.
	if err := a.store.Insert(metadata.MakeEntry(asideName, true, 0, time.Now(), dirIno)); err != nil {
		t.Fatalf("insert aside entry: %v", err)
	}
	a.restart()

	// checkMoves must have persisted m.To = m.Home (no PutWaitingMoves error).
	m, ok := a.spool.moveOf(dirIno)
	if !ok {
		t.Fatalf("waiting move for %d dropped unexpectedly", dirIno)
	}
	if !m.IsDir || m.To != "helper.sb-checkmoves" || m.Home != "helper.sb-checkmoves" {
		t.Fatalf("unexpected move after checkMoves: %+v", m)
	}

	a.online()
	a.arrives()
	a.treeIs(map[string][]byte{"helper.sb-checkmoves/": nil})
}

// SAVE-75 (75-2): when a regular file with a smaller inode is renamed offline
// onto the path of a deleted own folder that still has a child waiting move on
// the server, settleMove must settle the child waiting move before rmdir so
// the folder is deleted cleanly and the file takes its name with zero conflict.
func TestOfflineMoveFileOverDeletedOwnDirWithWaitingChild(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.onServer("/mover.txt", moveBackup)
		a.known("mover.txt")
		a.hasOwnFolder("helper.sb-order")
		a.onServer("/helper.sb-order/old.txt", moveOld)
		a.known("helper.sb-order/old.txt")

		moverRow := a.store.LookupByPath("mover.txt")
		dirRow := a.store.LookupByPath("helper.sb-order")
		if moverRow == nil || dirRow == nil {
			t.Fatalf("missing rows: mover=%v dir=%v", moverRow, dirRow)
		}
		if a.srv.Handler().fileOf(moverRow.Inode) >= a.srv.Handler().fileOf(dirRow.Inode) {
			t.Logf("note: mover inode %d >= dir inode %d on this fs", moverRow.Inode, dirRow.Inode)
		}

		a.offline()
		// Move the child out (or delete via moved-away) so helper.sb-order is
		// empty locally while helper.sb-order/old.txt still exists on the server.
		a.soon("move child out offline", func() error {
			return a.fs().Rename("helper.sb-order/old.txt", "moved_old.txt")
		})
		a.soon("remove moved child offline", func() error {
			return a.fs().Remove("moved_old.txt")
		})
		a.soon("rmdir empty own folder offline", func() error {
			return a.fs().RemoveDirectory("helper.sb-order")
		})
		a.soon("rename smaller-inode file onto deleted folder path", func() error {
			return a.fs().Rename("mover.txt", "helper.sb-order")
		})

		a.online()
		a.arrives()
		names, read := a.server()
		if len(names) != 1 || names[0] != "helper.sb-order" {
			t.Fatalf("unexpected server entries: %v (want [helper.sb-order])", names)
		}
		if dirs := a.folders(""); len(dirs) != 0 {
			t.Fatalf("helper.sb-order is still a directory on server: %v", dirs)
		}
		if got := read("helper.sb-order"); !bytes.Equal(got, moveBackup) {
			t.Fatalf("helper.sb-order bytes len=%d, want moveBackup len=%d", len(got), len(moveBackup))
		}
	})
}

// SAVE-75 (75-3): materializeDir must check waitsForServer (including m.Home)
// rather than firstAt so a stepped-aside folder is not collided with by a
// freshly materialized replacement directory of the same name.
func TestOfflineRemoveAndRecreateOwnFolderWaitsAcrossStepAside(t *testing.T) {
	a := startOfflineApp(t)
	a.hasOwnFolder("reused_home")
	a.offline()
	a.soon("rmdir own empty folder offline", func() error {
		return a.fs().RemoveDirectory("reused_home")
	})
	a.mkdir("reused_home", 0o755)
	a.quick("save in recreated dir", func() bool {
		return a.c.save("/reused_home/fresh.txt", moveSaves[0])
	})

	var sawStepAside atomic.Bool
	var waitsWhileAside atomic.Bool
	var raced atomic.Bool
	onSettle(t, func(after bool, call, name string) error {
		if !after && call == "rmdir" && isAside(name) && !raced.Swap(true) {
			sawStepAside.Store(true)
			waitsWhileAside.Store(a.spool.waitsForServer("reused_home") && a.spool.dirWaitBlocks("reused_home"))
			// Attempt to materialize pending dir right now while stepped aside:
			// dirWaitBlocks must block materializeDir until the move settles.
			if p, ok := a.spool.pendingDir("reused_home"); ok {
				if a.drainer.materializeDir(p) {
					t.Errorf("materializeDir succeeded while reused_home was stepped aside at %s", name)
				}
			}
			// Also race a teammate file into the stepped-aside folder so restore()
			// moves it back home cleanly without colliding with a new folder.
			return os.WriteFile(filepath.Join(a.nas, name, "team.txt"), moveOld, 0o644)
		}
		return nil
	})

	a.online()
	a.arrives()

	if !sawStepAside.Load() {
		t.Fatal("expected settleDeleteDir to reach stepAside + rmdir")
	}
	if !waitsWhileAside.Load() {
		t.Fatal("waitsForServer(reused_home) was false while folder was stepped aside")
	}
	a.treeIs(map[string][]byte{
		"reused_home/":          nil,
		"reused_home/team.txt":  moveOld,
		"reused_home/fresh.txt": moveSaves[0],
	})
}
