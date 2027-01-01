package nfs

import (
	"bytes"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/metadata"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// attachVolumeRedis gives offlineApp a working volume Redis matching production
// on both engines: FUSE asks Redis for lookNow, direct asks the helper for
// lookNow and Redis for xattrs (FileAttrs).
func (a *offlineApp) attachVolumeRedis() {
	a.t.Helper()
	h := a.srv.Handler()
	truthfulRedis(a.t, a.fs(), a.nas, false)
	h.store.NoteHeard(time.Now())
	a.t.Cleanup(func() { h.SetRedisClient(nil) })
}

// sub runs fn as a subtest while binding a.t to the subtest's *testing.T so one
// failing case does not abort sibling subtests.
func (a *offlineApp) sub(t *testing.T, name string, fn func(t *testing.T)) {
	t.Run(name, func(t *testing.T) {
		prev := a.t
		a.t = t
		defer func() { a.t = prev }()
		fn(t)
	})
}

// putDirectOnServer creates a file directly on the server (as if a teammate put
// it there) and refreshes this Mac's mirror to list it, without this Mac ever
// reading or saving it.
func (a *offlineApp) putDirectOnServer(rel string, body []byte) {
	a.t.Helper()
	rel = strings.TrimPrefix(rel, "/")
	if a.cl == nil {
		full := filepath.Join(a.nas, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			a.t.Fatal(err)
		}
		if err := os.WriteFile(full, body, 0o644); err != nil {
			a.t.Fatal(err)
		}
		past := time.Now().Add(-5 * time.Second)
		if err := os.Chtimes(full, past, past); err != nil {
			a.t.Fatal(err)
		}
	} else {
		a.cl.mu.Lock()
		parent := a.ensureDirectDirLocked(path.Dir(rel))
		past := time.Now().Add(-5 * time.Second).UnixNano()
		made := a.cl.add(parent, path.Base(rel), wire.Attr{
			Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()), //nolint:gosec // test user
			Nlink: 1, Mtime: past, Ctime: past, Atime: past, Size: uint64(len(body)),
		})
		a.cl.data[made.Inode] = bytes.Clone(body)
		a.cl.mu.Unlock()
	}
	a.syncMirror(rel)
}

func (a *offlineApp) ensureDirectDirLocked(dir string) uint64 {
	dir = path.Clean(strings.TrimPrefix(dir, "/"))
	if dir == "." || dir == "" {
		return 1
	}
	cur := uint64(1)
	for _, seg := range strings.Split(dir, "/") {
		if next, ok := a.cl.children[cur][seg]; ok {
			cur = next
			continue
		}
		now := time.Now().UnixNano()
		made := a.cl.add(cur, seg, wire.Attr{
			Type: 2, Mode: 0o755, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()), //nolint:gosec // test user
			Nlink: 2, Mtime: now, Ctime: now, Atime: now,
		})
		cur = made.Inode
	}
	return cur
}

// teammateEdit modifies rel on the server as another Mac (either by replacing
// with a new inode or by modifying the existing inode in place) and updates
// this Mac's mirror to show the teammate's version (the list already shows the
// teammate's version, and nobody on this Mac has opened or read it).
func (a *offlineApp) teammateEdit(rel string, body []byte, inPlace bool) {
	a.t.Helper()
	a.teammateChanges(rel, body, inPlace)
	a.syncMirror(rel)
}

// teammateChanges is teammateEdit on the server alone: this Mac hears nothing of it.
func (a *offlineApp) teammateChanges(rel string, body []byte, inPlace bool) {
	a.t.Helper()
	rel = strings.TrimPrefix(rel, "/")
	if a.cl == nil {
		full := filepath.Join(a.nas, rel)
		if inPlace {
			fiBefore, err := os.Lstat(full)
			if err != nil {
				a.t.Fatal(err)
			}
			f, err := os.OpenFile(full, os.O_WRONLY|os.O_TRUNC, 0)
			if err != nil {
				a.t.Fatal(err)
			}
			if _, err := f.Write(body); err != nil {
				_ = f.Close()
				a.t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				a.t.Fatal(err)
			}
			// Advance mtime strictly past the previous mtime while staying in the past
			// (before any subsequent offline transition) so offline tests mirror real life.
			next := fiBefore.ModTime().Add(20 * time.Millisecond)
			if target := time.Now().Add(-2 * time.Second); target.After(next) {
				next = target
			}
			if err := os.Chtimes(full, next, next); err != nil {
				a.t.Fatal(err)
			}
		} else {
			swapFile(a.t, full, body)
		}
	} else {
		a.cl.mu.Lock()
		parent := a.ensureDirectDirLocked(path.Dir(rel))
		base := path.Base(rel)
		if inPlace {
			ino, ok := a.cl.resolveInoLocked(rel)
			if !ok {
				a.cl.mu.Unlock()
				a.t.Fatalf("teammateEdit inPlace: %s not found on direct server", rel)
			}
			attr := a.cl.attrs[ino]
			next := attr.Mtime + int64(20*time.Millisecond)
			if target := time.Now().Add(-2 * time.Second).UnixNano(); target > next {
				next = target
			}
			attr.Size = uint64(len(body))
			attr.Mtime = next
			attr.Ctime = next
			a.cl.attrs[ino] = attr
			a.cl.data[ino] = bytes.Clone(body)
		} else {
			next := time.Now().Add(-2 * time.Second).UnixNano()
			if oldIno, ok := a.cl.resolveInoLocked(rel); ok {
				if attr := a.cl.attrs[oldIno]; attr.Mtime >= next {
					next = attr.Mtime + int64(20*time.Millisecond)
				}
			}
			made := a.cl.add(parent, base, wire.Attr{
				Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()), //nolint:gosec // test user
				Nlink: 1, Mtime: next, Ctime: next, Atime: next, Size: uint64(len(body)),
			})
			a.cl.data[made.Inode] = bytes.Clone(body)
		}
		a.cl.mu.Unlock()
	}
}

// syncMirror updates this Mac's metadata mirror for rel to match the server
// (simulating the Redis keyspace push / folder listing that updated Mac B's
// mirror before Mac B saved) and invalidates cached bytes.
func (a *offlineApp) syncMirror(rel string) {
	a.t.Helper()
	rel = strings.TrimPrefix(rel, "/")
	h := a.srv.Handler()
	if dir := path.Dir(rel); dir != "." && dir != "" {
		a.ensureMirrorDir(dir)
	}
	var e *metadata.Entry
	if a.cl == nil {
		full := filepath.Join(a.nas, rel)
		fi, err := os.Lstat(full)
		if err != nil {
			a.t.Fatal(err)
		}
		e = metadata.MakeEntry(rel, false, fi.Size(), fi.ModTime(), inodeOnVolume(fi))
		e.MtimeNsecKnown = true
		e.Mode = fi.Mode().Perm()
	} else {
		a.cl.mu.Lock()
		ino, ok := a.cl.resolveInoLocked(rel)
		attr := a.cl.attrs[ino]
		a.cl.mu.Unlock()
		if !ok {
			a.t.Fatalf("syncMirror: %s missing on direct server", rel)
		}
		e = metadata.MakeEntry(rel, false, int64(attr.Size), time.Unix(0, attr.Mtime), ino)
		e.MtimeNsecKnown = true
		e.Mode = os.FileMode(attr.Mode & 0o777)
	}
	h.store.YieldInode(e, 1)
	if err := h.store.Insert(e); err != nil {
		a.t.Fatal(err)
	}
	// Mac B's mirror heard about this file from the server before any offline window.
	heard := time.Now().Add(time.Second)
	if after := e.Mtime.Add(time.Second); after.After(heard) {
		heard = after
	}
	h.store.NoteHeard(heard)
	h.onContentInvalidated(rel, false)
}

func (a *offlineApp) ensureMirrorDir(dir string) {
	a.t.Helper()
	h := a.srv.Handler()
	cur := ""
	for _, seg := range strings.Split(path.Clean(dir), "/") {
		if seg == "" || seg == "." {
			continue
		}
		if cur == "" {
			cur = seg
		} else {
			cur = cur + "/" + seg
		}
		if h.store.LookupByPath(cur) != nil {
			continue
		}
		var ino uint64
		var mt time.Time
		if a.cl == nil {
			fi, err := os.Lstat(filepath.Join(a.nas, cur))
			if err != nil {
				a.t.Fatal(err)
			}
			ino, mt = inodeOnVolume(fi), fi.ModTime()
		} else {
			a.cl.mu.Lock()
			dIno, ok := a.cl.resolveInoLocked(cur)
			attr := a.cl.attrs[dIno]
			a.cl.mu.Unlock()
			if !ok {
				a.t.Fatalf("ensureMirrorDir: %s missing on direct server", cur)
			}
			ino, mt = dIno, time.Unix(0, attr.Mtime)
		}
		de := metadata.MakeEntry(cur, true, 0, mt, ino)
		de.Mode = os.ModeDir | 0o755
		if err := h.store.Insert(de); err != nil {
			a.t.Fatal(err)
		}
	}
}

// readHead sends one NFS READ of count bytes at offset 0 for name.
func (c *macClient) readHead(t *testing.T, name string, count uint32) []byte {
	t.Helper()
	st, fh := c.lookup(name)
	if st != stOK {
		t.Fatalf("LOOKUP %s: %d", name, st)
	}
	st, r := c.call("READ head "+name, &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{hdr(nfsc.NFSProc3Read), fh, 0, count})
	if st != stOK {
		t.Fatalf("READ head %s: %d", name, st)
	}
	var attr nfsc.PostOpAttr
	if err := xdr.Read(r, &attr); err != nil {
		t.Fatal(err)
	}
	_, _ = xdr.ReadUint32(r) // count
	_, _ = xdr.ReadUint32(r) // eof
	part, err := xdr.ReadOpaque(r)
	if err != nil {
		t.Fatal(err)
	}
	return part
}

// saveByUploadedRename writes rel+".tmp", drains it so it is on the server
// already, and then renames rel+".tmp" over rel (renameKnown path).
func (a *offlineApp) saveByUploadedRename(rel string, body []byte) {
	a.t.Helper()
	tmp := "/" + strings.TrimPrefix(rel, "/") + ".tmp"
	if !a.c.save(tmp, body) {
		a.t.Fatalf("save %s failed: %s", tmp, strings.Join(a.c.log, "\n"))
	}
	untilTrue(a.t, "tmp upload finishes", func() bool { a.send(); return a.waiting() == 0 })
	if !a.c.rename(tmp, "/"+strings.TrimPrefix(rel, "/")) {
		a.t.Fatalf("rename %s -> %s failed: %s", tmp, rel, strings.Join(a.c.log, "\n"))
	}
}

// saveByMoveAway runs the TextEdit/Preview/Blender pattern: write tmp, move
// rel to rel.old, move tmp to rel, delete rel.old.
func (a *offlineApp) saveByMoveAway(rel string, body []byte) {
	a.t.Helper()
	p := "/" + strings.TrimPrefix(rel, "/")
	if !a.c.save(p+".tmp", body) {
		a.t.Fatalf("save %s.tmp failed", p)
	}
	if !a.c.rename(p, p+".old") {
		a.t.Fatalf("rename %s -> %s.old failed: %s", p, p, strings.Join(a.c.log, "\n"))
	}
	if !a.c.rename(p+".tmp", p) {
		a.t.Fatalf("rename %s.tmp -> %s failed: %s", p, p, strings.Join(a.c.log, "\n"))
	}
	if st := a.c.remove(p + ".old"); st != stOK {
		a.t.Fatalf("remove %s.old: %d (%s)", p, st, strings.Join(a.c.log, "\n"))
	}
}

// serverDirFiles lists all non-hidden regular files in dir on the server
// (dir == "" or "." for volume root).
func (a *offlineApp) serverDirFiles(dir string) map[string][]byte {
	a.t.Helper()
	dir = strings.TrimPrefix(path.Clean(dir), "/")
	if dir == "." {
		dir = ""
	}
	out := map[string][]byte{}
	if a.cl != nil {
		for _, name := range a.cl.listNames(dir) {
			if strings.HasPrefix(name, "._.") || drainStageName.MatchString(name) {
				continue
			}
			rel := name
			if dir != "" {
				rel = dir + "/" + name
			}
			if body, ok := a.cl.fileBytes(rel); ok {
				out[name] = body
			}
		}
		return out
	}
	fullDir := a.nas
	if dir != "" {
		fullDir = filepath.Join(a.nas, dir)
	}
	entries, err := os.ReadDir(fullDir)
	if err != nil {
		a.t.Fatal(err)
	}
	for _, ent := range entries {
		if !ent.Type().IsRegular() || strings.HasPrefix(ent.Name(), "._.") || drainStageName.MatchString(ent.Name()) {
			continue
		}
		b, err := os.ReadFile(filepath.Join(fullDir, ent.Name()))
		if err != nil {
			a.t.Fatal(err)
		}
		out[ent.Name()] = b
	}
	return out
}

func (a *offlineApp) waitDrained() {
	a.t.Helper()
	untilTrue(a.t, "uploads finish", func() bool { a.send(); return a.waiting() == 0 })
}

// expectBothVersions asserts that dir contains exactly 2 files: base holding
// atName and a conflict copy holding besideName.
func (a *offlineApp) expectBothVersions(dir, base string, atName, besideName []byte) {
	a.t.Helper()
	a.waitDrained()
	got := a.serverDirFiles(dir)
	if len(got) != 2 {
		names := make([]string, 0, len(got))
		for k := range got {
			names = append(names, k)
		}
		slices.Sort(names)
		a.t.Fatalf("server dir %q has %d files %q, want 2 (%s and conflict copy); %s", dir, len(got), names, base, a.rows())
	}
	if !bytes.Equal(got[base], atName) {
		a.t.Errorf("%s has %d bytes, want %d bytes", base, len(got[base]), len(atName))
	}
	foundBeside := false
	for k, v := range got {
		if k != base && strings.Contains(k, " (conflict ") && bytes.Equal(v, besideName) {
			foundBeside = true
		}
	}
	if !foundBeside {
		a.t.Errorf("conflict copy with %d bytes not found in %v", len(besideName), gotKeys(got))
	}
}

// expectOnlyVersion asserts that dir contains only base holding want (0 conflict copies).
func (a *offlineApp) expectOnlyVersion(dir, base string, want []byte) {
	a.t.Helper()
	a.waitDrained()
	got := a.serverDirFiles(dir)
	if len(got) != 1 || !bytes.Equal(got[base], want) {
		a.t.Fatalf("server dir %q has %v (size at %s = %d), want only %s (%d bytes); %s",
			dir, gotKeys(got), base, len(got[base]), base, len(want), a.rows())
	}
}

func gotKeys(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// Mac B opened or saved a file (V1), Mac A saved a newer version (V2) either by
// replacement or in place, Mac B's mirror updated to V2, and nobody on Mac B
// read V2. Mac B's next save (V3) must keep BOTH V2 and V3 across all save
// paths and both engines. When somebody on Mac B reads V2 (even its head),
// Mac B's save replaces V2 cleanly with 0 conflict copies.
func TestSaveOverUnopenedTeammateVersion(t *testing.T) {
	v1 := patternedPayload(5000, 1)
	more := patternedPayload(5200, 2)
	theirsDiffSize := patternedPayload(6000, 7)
	theirsSameSize := patternedPayload(5000, 9)
	mine := patternedPayload(4800, 3)

	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.attachVolumeRedis()
		fixConflictClock(t)
		seq := 0
		for _, first := range []string{"read", "saved", "uploaded-rename", "in-place-edit"} {
			for _, peerKind := range []string{"replaced", "in-place", "in-place-same-size"} {
				for _, readTheirs := range []bool{false, true} {
					for _, saveWay := range []string{"rename-spooled", "rename-uploaded", "moved-away", "cp"} {
						// Keep test runtime tight: test all first x saveWay on
						// both replaced and in-place, and in-place-same-size on
						// read + all saveWay.
						if peerKind == "in-place-same-size" && first != "read" {
							continue
						}
						if readTheirs && first != "read" {
							continue
						}
						seq++
						name := fmt.Sprintf("f%d.txt", seq)
						dir := fmt.Sprintf("c%d", seq)
						rel := dir + "/" + name
						a.sub(t, fmt.Sprintf("%s/%s/readTheirs=%v/%s", first, peerKind, readTheirs, saveWay), func(t *testing.T) {
							a.putDirectOnServer(rel, v1)
							switch first {
							case "read":
								if _, body, err := a.c.read("/" + rel); err != nil || !bytes.Equal(body, v1) {
									t.Fatalf("read v1: %v (%d bytes)", err, len(body))
								}
							case "saved":
								a.saveByRename(rel, more)
								a.waitDrained()
							case "uploaded-rename":
								a.saveByUploadedRename(rel, more)
								a.waitDrained()
							case "in-place-edit":
								st, fh := a.c.lookup("/" + rel)
								if st != stOK {
									t.Fatalf("lookup %s: %d", rel, st)
								}
								if st := a.c.writeOnceAt(fh, 100, []byte("local-edit")); st != stOK {
									t.Fatalf("in-place write: %d", st)
								}
								_ = a.c.commit(fh)
							}
							theirs := theirsDiffSize
							inPlace := peerKind != "replaced"
							if peerKind == "in-place-same-size" {
								theirs = theirsSameSize
							}
							a.teammateEdit(rel, theirs, inPlace)
							if readTheirs {
								got := a.c.readHead(t, "/"+rel, 16)
								if !bytes.Equal(got, theirs[:16]) {
									t.Fatalf("readHead got %d bytes, mismatch", len(got))
								}
							}
							switch saveWay {
							case "rename-spooled":
								a.saveByRename(rel, mine)
							case "rename-uploaded":
								a.saveByUploadedRename(rel, mine)
							case "moved-away":
								a.saveByMoveAway(rel, mine)
							case "cp":
								a.saveOver(rel, mine)
							}
							if readTheirs {
								a.expectOnlyVersion(dir, name, mine)
							} else if saveWay == "moved-away" {
								a.expectBothVersions(dir, name, mine, theirs)
							} else {
								a.expectBothVersions(dir, name, theirs, mine)
							}
						})
					}
				}
			}
		}
	})
}

// Offline: mirror already showed Mac A's newer version before this Mac
// went offline; nobody here read it. Saving offline (rename, cp, moved-away)
// must keep both versions once back online.
func TestSaveOverUnopenedTeammateVersionOffline(t *testing.T) {
	v1 := patternedPayload(5000, 1)
	theirs := patternedPayload(6000, 7)
	mine := patternedPayload(4800, 3)

	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.attachVolumeRedis()
		fixConflictClock(t)
		seq := 0
		for _, peerInPlace := range []bool{false, true} {
			for _, saveWay := range []string{"rename", "cp", "moved-away"} {
				seq++
				dir := fmt.Sprintf("off%d", seq)
				name := "doc.txt"
				rel := dir + "/" + name
				a.sub(t, fmt.Sprintf("peerInPlace=%v/%s", peerInPlace, saveWay), func(t *testing.T) {
					a.putDirectOnServer(rel, v1)
					if _, body, err := a.c.read("/" + rel); err != nil || !bytes.Equal(body, v1) {
						t.Fatalf("read v1: %v", err)
					}
					a.teammateEdit(rel, theirs, peerInPlace)
					a.offline()
					switch saveWay {
					case "rename":
						a.saveByRename(rel, mine)
					case "cp":
						a.saveOver(rel, mine)
					case "moved-away":
						a.saveByMoveAway(rel, mine)
					}
					a.online()
					a.expectBothVersions(dir, name, theirs, mine)
				})
			}
		}
	})
}

// Fresh exports over never-opened files and this Mac's own sequential saves
// must produce ZERO false conflict copies.
func TestSaveUnopenedNoFalseConflicts(t *testing.T) {
	v0 := patternedPayload(4000, 1)
	v1 := patternedPayload(4100, 2)
	v2 := patternedPayload(4200, 3)
	v3 := patternedPayload(4300, 4)
	v4 := patternedPayload(4400, 5)
	v5 := patternedPayload(4500, 6)
	v6 := patternedPayload(4600, 7)

	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.attachVolumeRedis()
		fixConflictClock(t)

		a.sub(t, "fresh export over never-opened server file", func(t *testing.T) {
			for i, saveWay := range []string{"cp", "rename-spooled", "rename-uploaded", "moved-away"} {
				dir := fmt.Sprintf("fresh%d", i)
				name := "clip.mov"
				rel := dir + "/" + name
				a.putDirectOnServer(rel, v0)
				// Nobody on this Mac ever read or saved rel!
				switch saveWay {
				case "cp":
					a.saveOver(rel, v1)
				case "rename-spooled":
					a.saveByRename(rel, v1)
				case "rename-uploaded":
					a.saveByUploadedRename(rel, v1)
				case "moved-away":
					a.saveByMoveAway(rel, v1)
				}
				a.expectOnlyVersion(dir, name, v1)
			}
		})

		a.sub(t, "own sequential saves without rereading", func(t *testing.T) {
			dir, name := "seq", "edit.prproj"
			rel := dir + "/" + name
			a.putDirectOnServer(rel, v0)
			// Read v0 once, then perform sequential saves through every path without rereading.
			if _, body, err := a.c.read("/" + rel); err != nil || !bytes.Equal(body, v0) {
				t.Fatalf("read v0: %v", err)
			}
			a.saveByRename(rel, v1)
			a.expectOnlyVersion(dir, name, v1)
			a.syncMirror(rel)

			a.saveOver(rel, v2)
			a.expectOnlyVersion(dir, name, v2)
			a.syncMirror(rel)

			a.saveByUploadedRename(rel, v3)
			a.expectOnlyVersion(dir, name, v3)
			a.syncMirror(rel)

			a.saveByMoveAway(rel, v4)
			a.expectOnlyVersion(dir, name, v4)
			a.syncMirror(rel)

			// Non-truncating in-place edit followed by cp and rename.
			st, fh := a.c.lookup("/" + rel)
			if st != stOK {
				t.Fatalf("lookup: %d", st)
			}
			if st := a.c.writeOnceAt(fh, uint64(len(v4)), []byte("tail")); st != stOK {
				t.Fatalf("append in place: %d", st)
			}
			_ = a.c.commit(fh)
			a.expectOnlyVersion(dir, name, append(bytes.Clone(v4), []byte("tail")...))
			a.syncMirror(rel)

			a.saveOver(rel, v5)
			a.expectOnlyVersion(dir, name, v5)
			a.syncMirror(rel)

			// Explicit Chtimes (e.g. touch / cp -p) followed by another save.
			a.setDate(rel, time.Date(2026, 5, 1, 12, 0, 0, 123000000, time.UTC))
			a.syncMirror(rel)
			a.saveByRename(rel, v6)
			a.expectOnlyVersion(dir, name, v6)
		})
	})
}

// Zero-byte files & reads: reading a 0-byte file updates lastUsed so a teammate
// later populating it is preserved, and reading a teammate's 0-byte file clears
// the stale memory of the previous non-empty version.
func TestSaveUnopenedZeroByteReads(t *testing.T) {
	v1 := patternedPayload(5000, 1)
	theirs := patternedPayload(4000, 7)
	mine := patternedPayload(3000, 3)

	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.attachVolumeRedis()
		fixConflictClock(t)

		a.sub(t, "read 0-byte then teammate populates", func(t *testing.T) {
			for i, inPlace := range []bool{false, true} {
				dir, name := fmt.Sprintf("zpop%d", i), "empty.txt"
				rel := dir + "/" + name
				a.putDirectOnServer(rel, nil)
				if _, body, err := a.c.read("/" + rel); err != nil || len(body) != 0 {
					t.Fatalf("read 0-byte: %v (%d bytes)", err, len(body))
				}
				a.teammateEdit(rel, theirs, inPlace)
				a.saveOver(rel, mine)
				a.expectBothVersions(dir, name, theirs, mine)
			}
		})

		a.sub(t, "read v1 then teammate empties then read 0-byte then teammate populates in place", func(t *testing.T) {
			dir, name := "zclear", "doc.txt"
			rel := dir + "/" + name
			a.putDirectOnServer(rel, v1)
			if _, body, err := a.c.read("/" + rel); err != nil || !bytes.Equal(body, v1) {
				t.Fatalf("read v1: %v", err)
			}
			// Teammate replaces with 0-byte file; this Mac reads it (EOF, n==0).
			a.teammateEdit(rel, nil, false)
			if _, body, err := a.c.read("/" + rel); err != nil || len(body) != 0 {
				t.Fatalf("read 0-byte v2: %v (%d bytes)", err, len(body))
			}
			// Teammate then populates that SAME inode in place; nobody here reads it.
			a.teammateEdit(rel, theirs, true)
			a.saveByRename(rel, mine)
			a.expectBothVersions(dir, name, theirs, mine)
		})

		a.sub(t, "saving over unread 0-byte teammate file replaces cleanly", func(t *testing.T) {
			dir, name := "zreplace", "doc.txt"
			rel := dir + "/" + name
			a.putDirectOnServer(rel, v1)
			if _, body, err := a.c.read("/" + rel); err != nil || !bytes.Equal(body, v1) {
				t.Fatalf("read v1: %v", err)
			}
			a.teammateEdit(rel, nil, false)
			a.saveByRename(rel, mine)
			a.expectOnlyVersion(dir, name, mine)
		})
	})
}

// Folder renames: lastUsed follows renamed folders (dir1/x -> dir2/x).
func TestSaveUnopenedFolderRename(t *testing.T) {
	v1 := patternedPayload(5000, 1)
	theirs := patternedPayload(6000, 7)
	mine := patternedPayload(4800, 3)

	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.attachVolumeRedis()
		fixConflictClock(t)
		for i, peerInPlace := range []bool{false, true} {
			for j, saveWay := range []string{"rename", "cp"} {
				d1 := fmt.Sprintf("fdir%d_%d", i, j)
				d2 := fmt.Sprintf("tdir%d_%d", i, j)
				name := "edit.txt"
				a.sub(t, fmt.Sprintf("peerInPlace=%v/%s", peerInPlace, saveWay), func(t *testing.T) {
					a.putDirectOnServer(d1+"/"+name, v1)
					if _, body, err := a.c.read("/" + d1 + "/" + name); err != nil || !bytes.Equal(body, v1) {
						t.Fatalf("read v1: %v", err)
					}
					if !a.c.rename("/"+d1, "/"+d2) {
						t.Fatalf("rename folder %s -> %s failed: %s", d1, d2, strings.Join(a.c.log, "\n"))
					}
					rel2 := d2 + "/" + name
					a.teammateEdit(rel2, theirs, peerInPlace)
					if saveWay == "cp" {
						a.saveOver(rel2, mine)
					} else {
						a.saveByRename(rel2, mine)
					}
					a.expectBothVersions(d2, name, theirs, mine)
				})
			}
		}
	})
}

// Memory bounds, LRU eviction, folder rename, forget, retag, and concurrency
// under -race for lastUsed.
func TestLastUsedBoundsAndConcurrency(t *testing.T) {
	t.Run("strict LRU memory cap", func(t *testing.T) {
		l := &lastUsed{max: 64}
		for i := 1; i <= 200; i++ {
			l.is(fmt.Sprintf("f%d", i), usedFile{file: uint64(i), size: int64(i), mtimeNs: int64(i), exact: true})
			if len(l.files) > 64 {
				t.Fatalf("after %d inserts, len(files)=%d exceeds cap 64", i, len(l.files))
			}
		}
		if len(l.files) != 64 {
			t.Fatalf("len(files)=%d, want 64", len(l.files))
		}
		// Oldest entries (1..136) must be evicted; newest (137..200) must remain.
		for i := 1; i <= 136; i++ {
			if _, ok := l.at(fmt.Sprintf("f%d", i)); ok {
				t.Fatalf("f%d should have been evicted", i)
			}
		}
		for i := 137; i <= 200; i++ {
			if got, ok := l.at(fmt.Sprintf("f%d", i)); !ok || got.file != uint64(i) {
				t.Fatalf("f%d = (%+v, %v), want file %d", i, got, ok, i)
			}
		}
		// Refreshing an older retained entry protects it from the next eviction.
		l.is("f137", usedFile{file: 137, size: 999, mtimeNs: 137, exact: true})
		l.is("f201", usedFile{file: 201, size: 201, mtimeNs: 201, exact: true})
		if _, ok := l.at("f137"); !ok {
			t.Fatal("recently refreshed f137 was evicted")
		}
		if _, ok := l.at("f138"); ok {
			t.Fatal("oldest entry f138 should have been evicted")
		}
	})

	t.Run("default cap holds under 20000 distinct files", func(t *testing.T) {
		var l lastUsed
		for i := 1; i <= 20000; i++ {
			l.is(fmt.Sprintf("dir/file-%d.mov", i), usedFile{file: uint64(i), size: 100, mtimeNs: int64(i), exact: true})
		}
		if len(l.files) != lastUsedMax {
			t.Fatalf("len(files)=%d, want %d", len(l.files), lastUsedMax)
		}
	})

	t.Run("folder rename and forget below", func(t *testing.T) {
		var l lastUsed
		v1 := usedFile{file: 10, size: 100, mtimeNs: 1000, exact: true}
		v2 := usedFile{file: 20, size: 200, mtimeNs: 2000, exact: true}
		v3 := usedFile{file: 30, size: 300, mtimeNs: 3000, exact: true}
		l.is("d1/a.txt", v1)
		l.is("d1/sub/b.txt", v2)
		l.is("d2/stale.txt", v3)
		l.renamed("d1", "d2", true)
		if _, ok := l.at("d1/a.txt"); ok {
			t.Error("d1/a.txt remained after folder rename")
		}
		if _, ok := l.at("d2/stale.txt"); ok {
			t.Error("d2/stale.txt was not cleared by folder rename")
		}
		if got, ok := l.at("d2/a.txt"); !ok || got != v1 {
			t.Errorf("d2/a.txt = (%+v, %v), want %+v", got, ok, v1)
		}
		if got, ok := l.at("d2/sub/b.txt"); !ok || got != v2 {
			t.Errorf("d2/sub/b.txt = (%+v, %v), want %+v", got, ok, v2)
		}
		l.retag("d2/a.txt", 10, 100, 9999)
		if got, _ := l.at("d2/a.txt"); got.mtimeNs != 9999 {
			t.Errorf("retag failed: %+v", got)
		}
		// Retag must NOT update a different file or unknown path.
		l.retag("d2/a.txt", 99, 100, 12345)
		if got, _ := l.at("d2/a.txt"); got.mtimeNs != 9999 {
			t.Errorf("retag wrongly updated mismatched inode: %+v", got)
		}
		l.retag("d2/never.txt", 55, 100, 12345)
		if _, ok := l.at("d2/never.txt"); ok {
			t.Error("retag created an entry for an unknown path")
		}
		l.forget("d2", true)
		if len(l.files) != 0 {
			t.Errorf("forget below left %d entries", len(l.files))
		}
	})

	t.Run("concurrent access under race", func(t *testing.T) {
		l := &lastUsed{max: 128}
		done := make(chan struct{})
		for g := range 8 {
			go func(id int) {
				defer func() { done <- struct{}{} }()
				for i := range 500 {
					name := fmt.Sprintf("g%d/f%d", id%4, i%40)
					l.is(name, usedFile{file: uint64(id*1000 + i + 1), size: int64(i), mtimeNs: int64(i), exact: true})
					_, _ = l.at(name)
					if i%17 == 0 {
						l.retag(name, uint64(id*1000+i+1), int64(i), int64(i+1))
					}
					if i%23 == 0 {
						l.renamed(fmt.Sprintf("g%d/f%d", id%4, i%40), fmt.Sprintf("g%d/m%d", id%4, i%40), false)
					}
					if i%31 == 0 {
						l.forget(fmt.Sprintf("g%d/m%d", id%4, i%40), false)
					}
				}
			}(g)
		}
		for range 8 {
			<-done
		}
		l.mu.RLock()
		n := len(l.files)
		l.mu.RUnlock()
		if n > 128 {
			t.Fatalf("len(files)=%d exceeds cap 128 after concurrent load", n)
		}
	})
}

// Offline rename of an already-uploaded temp file over a teammate's unread version
// (moveAlone with a destination) must keep both versions once back online.
func TestSaveOverUnopenedOfflineRenameUploaded(t *testing.T) {
	v1 := patternedPayload(5000, 1)
	theirs := patternedPayload(6000, 9)
	mine := patternedPayload(4800, 3)
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.attachVolumeRedis()
		fixConflictClock(t)
		for _, inPlace := range []bool{false, true} {
			dir := "or0"
			if inPlace {
				dir = "or1"
			}
			rel := dir + "/doc.txt"
			a.sub(t, dir, func(t *testing.T) {
				a.putDirectOnServer(rel, v1)
				if _, _, err := a.c.read("/" + rel); err != nil {
					t.Fatal(err)
				}
				if !a.c.save("/"+rel+".tmp", mine) {
					t.Fatal("save tmp")
				}
				a.waitDrained()
				a.teammateEdit(rel, theirs, inPlace)
				a.offline()
				if !a.c.rename("/"+rel+".tmp", "/"+rel) {
					t.Fatalf("offline rename: %v", a.c.log)
				}
				a.online()
				a.expectBothVersions(dir, "doc.txt", theirs, mine)
			})
		}
	})
}

// A teammate's same-size in-place edit less than 2 s after the version this Mac read
// must still be kept when the mirror row has nanosecond mtime precision.
func TestSaveOverUnopenedSameSecondExactMtime(t *testing.T) {
	v1 := patternedPayload(5000, 1)
	theirs := patternedPayload(5000, 9)
	mine := patternedPayload(4800, 3)
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.attachVolumeRedis()
		fixConflictClock(t)
		dir := "sub2s"
		rel := dir + "/doc.txt"
		a.putDirectOnServer(rel, v1)
		if _, _, err := a.c.read("/" + rel); err != nil {
			t.Fatal(err)
		}
		if a.cl == nil {
			full := filepath.Join(a.nas, rel)
			before, err := os.Lstat(full)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, theirs, 0o644); err != nil {
				t.Fatal(err)
			}
			at := before.ModTime().Add(700 * time.Millisecond)
			if err := os.Chtimes(full, at, at); err != nil {
				t.Fatal(err)
			}
		} else {
			a.cl.mu.Lock()
			ino, ok := a.cl.resolveInoLocked(rel)
			if !ok {
				a.cl.mu.Unlock()
				t.Fatalf("direct server missing %s", rel)
			}
			attr := a.cl.attrs[ino]
			next := attr.Mtime + int64(700*time.Millisecond)
			attr.Size = uint64(len(theirs))
			attr.Mtime = next
			attr.Ctime = next
			a.cl.attrs[ino] = attr
			a.cl.data[ino] = bytes.Clone(theirs)
			a.cl.mu.Unlock()
		}
		a.syncMirror(rel)
		a.saveByRename(rel, mine)
		a.expectBothVersions(dir, "doc.txt", theirs, mine)
	})
}
