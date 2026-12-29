package nfs

import (
	"bytes"
	"encoding/binary"
	"io"
	"path"
	"sort"
	"strings"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

func readXDROpaque(r io.Reader) ([]byte, error) {
	var length uint32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return nil, err
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	if pad := (4 - (length % 4)) % 4; pad != 0 {
		var skip [3]byte
		if _, err := io.ReadFull(r, skip[:pad]); err != nil {
			return nil, err
		}
	}
	return buf, nil
}

func readFattr3(r io.Reader) (nfslib.FileAttribute, error) {
	var buf [84]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return nfslib.FileAttribute{}, err
	}
	return nfslib.FileAttribute{
		Type:     nfslib.FileType(binary.BigEndian.Uint32(buf[0:4])),
		FileMode: binary.BigEndian.Uint32(buf[4:8]),
		Filesize: binary.BigEndian.Uint64(buf[20:28]),
		Fileid:   binary.BigEndian.Uint64(buf[52:60]),
		Atime:    nfslib.FileTime{Seconds: binary.BigEndian.Uint32(buf[60:64]), Nseconds: binary.BigEndian.Uint32(buf[64:68])},
		Mtime:    nfslib.FileTime{Seconds: binary.BigEndian.Uint32(buf[68:72]), Nseconds: binary.BigEndian.Uint32(buf[72:76])},
		Ctime:    nfslib.FileTime{Seconds: binary.BigEndian.Uint32(buf[76:80]), Nseconds: binary.BigEndian.Uint32(buf[80:84])},
	}, nil
}

type sidecarFlowDirEntry struct {
	name    string
	hasAttr bool
	attr    nfslib.FileAttribute
}

func (c *macClient) sidecarFlowListDir(dir string) []string {
	c.t.Helper()
	entries := c.sidecarFlowListDirPlus(dir)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.name == "." || e.name == ".." {
			continue
		}
		names = append(names, e.name)
	}
	return names
}

// sidecarFlowListDirPlus issues real NFSv3 READDIRPLUS RPCs and preserves the exact
// wire entry order returned by the server (unlike go-nfs-client's ReadDirPlus
// helper, which collects entries into a Go map and returns random order).
func (c *macClient) sidecarFlowListDirPlus(dir string) []sidecarFlowDirEntry {
	c.t.Helper()
	type readDirPlusArgs struct {
		rpc.Header
		Dir      []byte
		Cookie   uint64
		Verf     uint64
		DirCount uint32
		MaxCount uint32
	}
	var dirFH []byte
	if dir == "/" {
		dirFH = c.dir("/_")
	} else {
		st, fh := c.lookup(dir)
		if st != stOK {
			c.t.Fatalf("LOOKUP %s for READDIRPLUS: status %d", dir, st)
		}
		dirFH = fh
	}
	for try := 0; try < 20; try++ {
		var out []sidecarFlowDirEntry
		var cookie, verf uint64
		badCookie := false
		for {
			st, r := c.call("readdirplus "+dir, &readDirPlusArgs{
				Header:   hdr(uint32(nfslib.NFSProcedureReadDirPlus)),
				Dir:      dirFH,
				Cookie:   cookie,
				Verf:     verf,
				DirCount: 65536,
				MaxCount: 65536,
			})
			if st == uint32(nfslib.NFSStatusBadCookie) {
				badCookie = true
				break
			}
			if st != stOK {
				c.t.Fatalf("READDIRPLUS %s: status %d", dir, st)
			}
			dirAttrFollows, err := xdr.ReadUint32(r)
			if err != nil {
				c.t.Fatalf("READDIRPLUS %s dir_attr_follows: %v", dir, err)
			}
			if dirAttrFollows == 1 {
				if _, err := readFattr3(r); err != nil {
					c.t.Fatalf("READDIRPLUS %s dir_attr: %v", dir, err)
				}
			}
			if err := binary.Read(r, binary.BigEndian, &verf); err != nil {
				c.t.Fatalf("READDIRPLUS %s verf: %v", dir, err)
			}
			for {
				follows, err := xdr.ReadUint32(r)
				if err != nil {
					c.t.Fatalf("READDIRPLUS %s follows: %v", dir, err)
				}
				if follows == 0 {
					break
				}
				var fileid uint64
				if err := binary.Read(r, binary.BigEndian, &fileid); err != nil {
					c.t.Fatalf("READDIRPLUS %s fileid: %v", dir, err)
				}
				name, err := readXDROpaque(r)
				if err != nil {
					c.t.Fatalf("READDIRPLUS %s name: %v", dir, err)
				}
				if err := binary.Read(r, binary.BigEndian, &cookie); err != nil {
					c.t.Fatalf("READDIRPLUS %s cookie: %v", dir, err)
				}
				ent := sidecarFlowDirEntry{name: string(name)}
				attrFollows, err := xdr.ReadUint32(r)
				if err != nil {
					c.t.Fatalf("READDIRPLUS %s attr_follows: %v", dir, err)
				}
				if attrFollows == 1 {
					ent.attr, err = readFattr3(r)
					if err != nil {
						c.t.Fatalf("READDIRPLUS %s attr: %v", dir, err)
					}
					ent.hasAttr = true
				}
				fhFollows, err := xdr.ReadUint32(r)
				if err != nil {
					c.t.Fatalf("READDIRPLUS %s fh_follows: %v", dir, err)
				}
				if fhFollows == 1 {
					if _, err := readXDROpaque(r); err != nil {
						c.t.Fatalf("READDIRPLUS %s fh: %v", dir, err)
					}
				}
				out = append(out, ent)
			}
			eof, err := xdr.ReadUint32(r)
			if err != nil {
				c.t.Fatalf("READDIRPLUS %s eof: %v", dir, err)
			}
			if eof == 1 {
				return out
			}
		}
		if !badCookie {
			return out
		}
		time.Sleep(25 * time.Millisecond)
	}
	c.t.Fatalf("READDIRPLUS %s: repeated BAD_COOKIE", dir)
	return nil
}

func (c *macClient) sidecarFlowSetMtime(name string, at time.Time) uint32 {
	c.t.Helper()
	st, fh := c.lookup(name)
	if st != stOK {
		return st
	}
	type setAttrArgs struct {
		rpc.Header
		FH    []byte
		Attr  nfsc.Sattr3
		Guard uint32
	}
	st, _ = c.call("setattr "+name, &setAttrArgs{
		Header: hdr(uint32(nfslib.NFSProcedureSetAttr)),
		FH:     fh,
		Attr:   dateAttr(at.UnixNano()),
	})
	return st
}

func (c *macClient) sidecarFlowRmDir(name string) uint32 {
	c.t.Helper()
	type rmDirArgs struct {
		rpc.Header
		Dir  []byte
		Name string
	}
	st, _ := c.call("rmdir "+name, &rmDirArgs{
		Header: hdr(uint32(nfslib.NFSProcedureRmDir)),
		Dir:    c.dir(name),
		Name:   path.Base(name),
	})
	return st
}

func (c *macClient) sidecarFlowGetAttr(fh []byte) *nfsc.Fattr {
	c.t.Helper()
	for i := 0; i < 20; i++ {
		at, err := c.v.GetAttr(fh)
		if err == nil {
			return at
		}
		if !strings.Contains(err.Error(), "JUKEBOX") {
			c.t.Fatalf("GetAttr: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	c.t.Fatal("GetAttr: repeated JUKEBOX")
	return nil
}

// xnuCreateRuleModelsKpiVFS models macOS XNU's xattrfile_remove(..., force=0)
// called from VNOP_CREATE / VNOP_COMPOUND_OPEN / VNOP_MKDIR on mounts without
// native named streams (bsd/vfs/kpi_vfs.c:5595-5616): if "._principal" exists,
// is non-empty, and max(mtime, ctime) is older than 180 seconds, XNU removes it
// as a stale orphan before creating "principal".
func xnuCreateRuleModelsKpiVFS(t *testing.T, c *macClient, dir, principal string) (removed bool) {
	t.Helper()
	if strings.HasPrefix(principal, "._") {
		return false
	}
	side := path.Join(dir, "._"+principal)
	st, fh := c.lookup(side)
	if st != stOK {
		return false
	}
	at := c.sidecarFlowGetAttr(fh)
	newer := int64(at.Mtime.Seconds)
	if int64(at.Ctime.Seconds) > newer {
		newer = int64(at.Ctime.Seconds)
	}
	age := time.Now().Unix() - newer
	if at.Size() != 0 && newer > 0 && age > 180 {
		if st := c.remove(side); st != stOK {
			t.Fatalf("xnu stale sidecar REMOVE %s: status %d", side, st)
		}
		return true
	}
	return false
}

// xnuRmTreeModelsKpiVFS walks dir bottom-up in exact wire READDIRPLUS order,
// modeling XNU's vn_unlink/vn_rmdir which auto-removes "._name" when "name" is
// unlinked/rmdired. Any ENOENT on a listed entry fails the test immediately.
func xnuRmTreeModelsKpiVFS(t *testing.T, c *macClient, dir string) {
	t.Helper()
	entries := c.sidecarFlowListDirPlus(dir)
	for _, e := range entries {
		if e.name == "." || e.name == ".." {
			continue
		}
		child := path.Join(dir, e.name)
		st, _ := c.lookup(child)
		if st != stOK {
			t.Fatalf("rmtree LOOKUP %q: status %d (already auto-removed with principal)", child, st)
		}
		if e.hasAttr && e.attr.Type == nfslib.FileTypeDirectory {
			xnuRmTreeModelsKpiVFS(t, c, child)
			if st := c.sidecarFlowRmDir(child); st != stOK {
				t.Fatalf("rmtree RMDIR %q: status %d", child, st)
			}
		} else {
			if st := c.remove(child); st != stOK {
				t.Fatalf("rmtree REMOVE %q: status %d", child, st)
			}
		}
		// XNU xattrfile_remove(..., force=1) after removing a principal.
		if !strings.HasPrefix(e.name, "._") {
			side := path.Join(dir, "._"+e.name)
			if st, _ := c.lookup(side); st == stOK {
				t.Fatalf("principal %q was removed while companion %q still existed (order bug)", child, side)
			}
		}
	}
}

// xnuRenameEntryModelsKpiVFS models macOS XNU's vn_rename (bsd/vfs/kpi_vfs.c
// lines 4625-4716): preflights source "._name" before RENAME, then after a
// successful principal RENAME either renames "src/._name -> dst/._name" (if
// source had one) or removes "dst/._name" (if source had none).
func xnuRenameEntryModelsKpiVFS(t *testing.T, c *macClient, srcPath, dstPath string) {
	t.Helper()
	if st, _ := c.lookup(srcPath); st != stOK {
		t.Fatalf("rename LOOKUP %q: status %d", srcPath, st)
	}
	srcBase := path.Base(srcPath)
	dstBase := path.Base(dstPath)
	isPrincipal := !strings.HasPrefix(srcBase, "._") && !strings.HasPrefix(dstBase, "._")
	hadSourceSidecar := false
	srcSidecar := path.Join(path.Dir(srcPath), "._"+srcBase)
	dstSidecar := path.Join(path.Dir(dstPath), "._"+dstBase)
	if isPrincipal {
		st, _ := c.lookup(srcSidecar)
		hadSourceSidecar = st == stOK
	}
	if st := c.renameStatus(srcPath, dstPath); st != stOK {
		t.Fatalf("RENAME %q -> %q: status %d", srcPath, dstPath, st)
	}
	if !isPrincipal {
		return
	}
	if hadSourceSidecar {
		if st := c.renameStatus(srcSidecar, dstSidecar); st != stOK {
			t.Fatalf("xnu follow-up RENAME %q -> %q: status %d", srcSidecar, dstSidecar, st)
		}
	} else if st, _ := c.lookup(dstSidecar); st == stOK {
		if st := c.remove(dstSidecar); st != stOK {
			t.Fatalf("xnu follow-up REMOVE %q: status %d", dstSidecar, st)
		}
	}
}

// Flow 1: shutil.rmtree across files, tagged subdirectories, orphans, and
// Unicode/case names succeeds with zero ENOENT on both mount and direct engines.
func TestSidecarFlowRmtreeSidecarOrder(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		for _, uploaded := range []bool{false, true} {
			mode := "in-spool"
			if uploaded {
				mode = "post-upload"
			}
			t.Run(mode, func(t *testing.T) {
				a := start(t)
				a.hasFolder("tree")
				if st := a.c.mkdir("/tree/sub"); st != stOK {
					t.Fatalf("mkdir /tree/sub: %d", st)
				}
				files := map[string][]byte{
					"/tree/clip.mov":           []byte("video-bytes"),
					"/tree/._clip.mov":         []byte("appledouble-clip"),
					"/tree/._sub":              []byte("appledouble-dir-tag"),
					"/tree/sub/inner.txt":      []byte("inner-body"),
					"/tree/sub/._inner.txt":    []byte("appledouble-inner"),
					"/tree/caf\u00e9.mov":      []byte("nfc-body"),
					"/tree/._caf\u00e9.mov":    []byte("appledouble-nfc"),
					"/tree/ClipUpper.mov":      []byte("upper-body"),
					"/tree/._ClipUpper.mov":    []byte("appledouble-upper"),
					"/tree/._orphan":           []byte("orphan-sidecar"),
				}
				for p, body := range files {
					if !a.c.save(p, body) {
						t.Fatalf("save %s", p)
					}
				}
				if uploaded {
					a.arrives()
				}

				xnuRmTreeModelsKpiVFS(t, a.c, "/tree")
				if st := a.c.sidecarFlowRmDir("/tree"); st != stOK {
					t.Fatalf("final RMDIR /tree: status %d", st)
				}
				if st, _ := a.c.lookup("/tree"); st != stNoEnt {
					t.Fatalf("/tree still exists after rmtree: lookup status %d", st)
				}
			})
		}
	})
}

// Flow 2: shutil.copytree with preserved old (2020) mtimes keeps every "._"
// sidecar intact — both while still in spool and after upload (drain) — because
// NFS GETATTR and READDIRPLUS report true fresh ctime separately from mtime.
func TestSidecarFlowCopytreePreservesSidecarWithOldMtime(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		for _, uploadedBetween := range []bool{false, true} {
			mode := "in-spool"
			if uploadedBetween {
				mode = "post-upload"
			}
			t.Run(mode, func(t *testing.T) {
				a := start(t)
				a.hasFolder("src")
				a.hasFolder("dst")
				if st := a.c.mkdir("/src/sub"); st != stOK {
					t.Fatalf("mkdir /src/sub: %d", st)
				}
				sideBody := []byte("appledouble-file-tag")
				dirSideBody := []byte("appledouble-folder-tag")
				if !a.c.save("/src/x", []byte("file-body")) ||
					!a.c.save("/src/._x", sideBody) ||
					!a.c.save("/src/._sub", dirSideBody) {
					t.Fatal("setup /src")
				}
				a.arrives()

				names := a.c.sidecarFlowListDir("/src")
				wantOrder := []string{"._sub", "sub", "._x", "x"}
				if strings.Join(names, ",") != strings.Join(wantOrder, ",") {
					t.Fatalf("/src list order = %q, want %q", names, wantOrder)
				}

				oldMtime := time.Unix(1600000000, 0) // 2020-09-13
				beforeCopy := time.Now().Add(-5 * time.Second)

				for i, n := range names {
					if i > 0 && uploadedBetween {
						a.arrives()
					}
					if xnuCreateRuleModelsKpiVFS(t, a.c, "/dst", n) {
						t.Fatalf("macOS XNU deleted freshly copied /dst/._%s as stale (uploadedBetween=%v)", n, uploadedBetween)
					}
					if n == "sub" {
						if st := a.c.mkdir("/dst/sub"); st != stOK {
							t.Fatalf("mkdir /dst/sub: %d", st)
						}
					} else {
						body := []byte("copy-of-" + n)
						switch n {
						case "._x":
							body = sideBody
						case "._sub":
							body = dirSideBody
						}
						if !a.c.save("/dst/"+n, body) {
							t.Fatalf("save /dst/%s", n)
						}
					}
					if st := a.c.sidecarFlowSetMtime("/dst/"+n, oldMtime); st != stOK {
						t.Fatalf("setattr mtime /dst/%s: status %d", n, st)
					}
					if strings.HasPrefix(n, "._") {
						// Verify GETATTR and READDIRPLUS both report preserved 2020 mtime AND fresh ctime.
						st, fh := a.c.lookup("/dst/" + n)
						if st != stOK {
							t.Fatalf("lookup /dst/%s: %d", n, st)
						}
						at := a.c.sidecarFlowGetAttr(fh)
						if int64(at.Mtime.Seconds) != oldMtime.Unix() {
							t.Fatalf("GETATTR /dst/%s mtime = %d, want %d", n, at.Mtime.Seconds, oldMtime.Unix())
						}
						if int64(at.Ctime.Seconds) < beforeCopy.Unix() {
							t.Fatalf("GETATTR /dst/%s ctime = %d, want fresh >= %d", n, at.Ctime.Seconds, beforeCopy.Unix())
						}
						foundPlus := false
						for _, ep := range a.c.sidecarFlowListDirPlus("/dst") {
							if ep.name == n {
								foundPlus = true
								if !ep.hasAttr {
									t.Fatalf("READDIRPLUS /dst/%s missing attr", n)
								}
								if int64(ep.attr.Mtime.Seconds) != oldMtime.Unix() {
									t.Fatalf("READDIRPLUS /dst/%s mtime = %d, want %d", n, ep.attr.Mtime.Seconds, oldMtime.Unix())
								}
								if int64(ep.attr.Ctime.Seconds) < beforeCopy.Unix() {
									t.Fatalf("READDIRPLUS /dst/%s ctime = %d, want fresh >= %d", n, ep.attr.Ctime.Seconds, beforeCopy.Unix())
								}
							}
						}
						if !foundPlus {
							t.Fatalf("READDIRPLUS /dst missing %s", n)
						}
					}
				}

				a.arrives()
				got := a.c.sidecarFlowListDir("/dst")
				if strings.Join(got, ",") != strings.Join(wantOrder, ",") {
					t.Fatalf("/dst after copytree = %q, want %q", got, wantOrder)
				}
				if _, body, err := a.c.read("/dst/._x"); err != nil || !bytes.Equal(body, sideBody) {
					t.Fatalf("read /dst/._x = %q (err=%v), want %q", body, err, sideBody)
				}
				if _, body, err := a.c.read("/dst/._sub"); err != nil || !bytes.Equal(body, dirSideBody) {
					t.Fatalf("read /dst/._sub = %q (err=%v), want %q", body, err, dirSideBody)
				}

				// Negative control: a genuinely stale sidecar whose BOTH mtime and ctime are 2020
				// must still report 2020 ctime so XNU cleans up true stale orphans.
				staleEntry := metadata.MakeEntry("dst/._stale", false, 32, oldMtime, 777777)
				staleEntry.MtimeNsecKnown = true
				staleEntry.Ctime = oldMtime
				if err := a.srv.Handler().store.Insert(staleEntry); err != nil {
					t.Fatal(err)
				}
				st, fh := a.c.lookup("/dst/._stale")
				if st != stOK {
					t.Fatalf("lookup /dst/._stale: %d", st)
				}
				at := a.c.sidecarFlowGetAttr(fh)
				if int64(at.Ctime.Seconds) != oldMtime.Unix() {
					t.Fatalf("stale sidecar Ctime = %d, want %d", at.Ctime.Seconds, oldMtime.Unix())
				}
			})
		}
	})
}

// Flow 3: list-order os.rename loops (cross-dir, same-dir, tagged folders,
// batch ._ first then principals, and drain between steps) preserve "._"
// sidecars even though XNU synchronously issues REMOVE dst/._x inside rename(2),
// while still allowing subsequent explicit unlinks and rmtree after rename(2).
func TestSidecarFlowRenameLoopPreservesSidecar(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		for _, uploaded := range []bool{false, true} {
			mode := "in-spool"
			if uploaded {
				mode = "post-upload"
			}
			t.Run(mode, func(t *testing.T) {
				a := start(t)
				a.hasFolder("src")
				a.hasFolder("dst")
				if st := a.c.mkdir("/src/sub"); st != stOK {
					t.Fatalf("mkdir /src/sub: %d", st)
				}
				sideX := []byte("tag-for-x")
				sideSub := []byte("tag-for-sub")
				if !a.c.save("/src/x", []byte("body-x")) ||
					!a.c.save("/src/._x", sideX) ||
					!a.c.save("/src/._sub", sideSub) ||
					!a.c.save("/src/sub/child.txt", []byte("child-body")) {
					t.Fatal("setup /src")
				}
				if uploaded {
					a.arrives()
				}

				names := a.c.sidecarFlowListDir("/src")
				want := []string{"._sub", "sub", "._x", "x"}
				if strings.Join(names, ",") != strings.Join(want, ",") {
					t.Fatalf("/src order = %q, want %q", names, want)
				}

				// Cross-directory list-order os.rename loop (including XNU follow-up REMOVE).
				for _, n := range names {
					xnuRenameEntryModelsKpiVFS(t, a.c, "/src/"+n, "/dst/"+n)
				}

				gotDst := a.c.sidecarFlowListDir("/dst")
				if strings.Join(gotDst, ",") != strings.Join(want, ",") {
					t.Fatalf("/dst after rename loop = %q, want %q", gotDst, want)
				}
				if gotSrc := a.c.sidecarFlowListDir("/src"); len(gotSrc) != 0 {
					t.Fatalf("/src not empty after rename loop: %q", gotSrc)
				}
				if _, body, err := a.c.read("/dst/._x"); err != nil || !bytes.Equal(body, sideX) {
					t.Fatalf("read /dst/._x = %q (err=%v), want %q", body, err, sideX)
				}
				if _, body, err := a.c.read("/dst/._sub"); err != nil || !bytes.Equal(body, sideSub) {
					t.Fatalf("read /dst/._sub = %q (err=%v), want %q", body, err, sideSub)
				}

				// Same-directory list-order rename: ._x -> ._y, then x -> y (with XNU REMOVE ._y).
				xnuRenameEntryModelsKpiVFS(t, a.c, "/dst/._x", "/dst/._y")
				xnuRenameEntryModelsKpiVFS(t, a.c, "/dst/x", "/dst/y")
				if _, body, err := a.c.read("/dst/._y"); err != nil || !bytes.Equal(body, sideX) {
					t.Fatalf("after same-dir rename read /dst/._y = %q (err=%v), want %q", body, err, sideX)
				}

				// Ensure durability across drain too.
				a.arrives()
				if _, body, err := a.c.read("/dst/._y"); err != nil || !bytes.Equal(body, sideX) {
					t.Fatalf("post-drain read /dst/._y = %q (err=%v), want %q", body, err, sideX)
				}

				// Subsequent explicit REMOVE /dst/._y (e.g. xattr -d) MUST succeed and delete it
				// because XNU already consumed the one-shot guard inside rename(2).
				if st := a.c.remove("/dst/._y"); st != stOK {
					t.Fatalf("explicit REMOVE /dst/._y: status %d", st)
				}
				if st, _ := a.c.lookup("/dst/._y"); st != stNoEnt {
					t.Fatalf("/dst/._y still exists after explicit REMOVE: status %d", st)
				}

				// And rmtree of /dst (including /dst/._sub and /dst/sub) must succeed cleanly.
				xnuRmTreeModelsKpiVFS(t, a.c, "/dst")
				if st := a.c.sidecarFlowRmDir("/dst"); st != stOK {
					t.Fatalf("RMDIR /dst: status %d", st)
				}
			})
		}
	})
}

// Verify that a spool-to-server drain happening BETWEEN step 1 (RENAME src/._x -> dst/._x)
// and step 2 (RENAME src/x -> dst/x) still correlates via SameFile and preserves dst/._x.
func TestSidecarFlowRenameLoopPreservesSidecarAcrossDrainBetweenSteps(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.hasFolder("src")
		a.hasFolder("dst")
		sideBody := []byte("sidecar-drains-mid-loop")
		if !a.c.save("/src/x", []byte("body")) || !a.c.save("/src/._x", sideBody) {
			t.Fatal("setup")
		}

		// Step 1 while still in spool (synthetic inode).
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/._x", "/dst/._x")
		// Drain finishes before step 2, giving /dst/._x a real backend inode.
		a.arrives()
		// Step 2: RENAME /src/x -> /dst/x + XNU REMOVE /dst/._x.
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/x", "/dst/x")

		a.arrives()
		if _, body, err := a.c.read("/dst/._x"); err != nil || !bytes.Equal(body, sideBody) {
			t.Fatalf("read /dst/._x after mid-loop drain = %q (err=%v), want %q", body, err, sideBody)
		}
	})
}

// Security/correctness negative tests for sidecarRenameGuard:
//  1. Atomic overwrite of tagged /dst/x by untagged /src/tmp MUST still delete stale /dst/._x.
//  2. Deleting /dst/._x before step 2 invalidates correlation even if recreated.
//  3. Moving an orphan /src/._z (no /src/z) does NOT protect /dst/._z if /src/z is later created & moved.
//  4. Guard TTL expiration cleanly releases unused correlations/protections.
func TestSidecarFlowSidecarRenameGuardNegativeCases(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.hasFolder("src")
		a.hasFolder("dst")

		// Case 1: Atomic overwrite of tagged /dst/x by untagged /src/tmp.
		if !a.c.save("/dst/x", []byte("old-x")) ||
			!a.c.save("/dst/._x", []byte("stale-tag")) ||
			!a.c.save("/src/tmp", []byte("new-untagged-x")) {
			t.Fatal("setup case 1")
		}
		a.arrives()
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/tmp", "/dst/x")
		if st, _ := a.c.lookup("/dst/._x"); st != stNoEnt {
			t.Fatalf("case 1: stale /dst/._x survived untagged atomic overwrite (status %d)", st)
		}

		// Case 2: Delete /dst/._k before principal rename, then recreate /dst/._k.
		if !a.c.save("/src/k", []byte("body-k")) || !a.c.save("/src/._k", []byte("orig-tag-k")) {
			t.Fatal("setup case 2")
		}
		a.arrives()
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/._k", "/dst/._k")
		if st := a.c.remove("/dst/._k"); st != stOK {
			t.Fatalf("case 2 remove /dst/._k: %d", st)
		}
		if !a.c.save("/dst/._k", []byte("recreated-tag-k")) {
			t.Fatal("case 2 recreate /dst/._k")
		}
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/k", "/dst/k")
		if st, _ := a.c.lookup("/dst/._k"); st != stNoEnt {
			t.Fatalf("case 2: recreated /dst/._k was falsely protected (status %d)", st)
		}

		// Case 3: Orphan sidecar moved when principal did not exist.
		if !a.c.save("/src/._orphan", []byte("orphan-tag")) {
			t.Fatal("setup case 3")
		}
		a.arrives()
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/._orphan", "/dst/._orphan")
		if !a.c.save("/src/orphan", []byte("created-later")) {
			t.Fatal("case 3 save /src/orphan")
		}
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/orphan", "/dst/orphan")
		if st, _ := a.c.lookup("/dst/._orphan"); st != stNoEnt {
			t.Fatalf("case 3: orphan /dst/._orphan was falsely protected (status %d)", st)
		}

		// Case 4: Batch move all ._ first, then all principals, works too.
		if !a.c.save("/src/p1", []byte("1")) || !a.c.save("/src/._p1", []byte("t1")) ||
			!a.c.save("/src/p2", []byte("2")) || !a.c.save("/src/._p2", []byte("t2")) {
			t.Fatal("setup case 4")
		}
		a.arrives()
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/._p1", "/dst/._p1")
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/._p2", "/dst/._p2")
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/p1", "/dst/p1")
		xnuRenameEntryModelsKpiVFS(t, a.c, "/src/p2", "/dst/p2")
		got := a.c.sidecarFlowListDir("/dst")
		sort.Strings(got)
		for _, wantName := range []string{"._p1", "._p2", "p1", "p2"} {
			if st, _ := a.c.lookup("/dst/" + wantName); st != stOK {
				t.Fatalf("case 4 missing /dst/%s (got %q)", wantName, got)
			}
		}
	})
}

func TestSidecarRenameGuardTTLExpiry(t *testing.T) {
	a := startOfflineApp(t)
	h := a.srv.Handler()
	now := time.Now()
	h.sidecarRename.nowFunc = func() time.Time { return now }

	a.hasFolder("src")
	a.hasFolder("dst")
	if !a.c.save("/src/x", []byte("x")) || !a.c.save("/src/._x", []byte("tx")) {
		t.Fatal("setup")
	}
	a.arrives()

	// Move sidecar, advance past sidecarMoveTTL -> principal rename must NOT arm protect.
	if st := a.c.renameStatus("/src/._x", "/dst/._x"); st != stOK {
		t.Fatalf("rename sidecar: %d", st)
	}
	now = now.Add(sidecarMoveTTL + time.Second)
	xnuRenameEntryModelsKpiVFS(t, a.c, "/src/x", "/dst/x")
	if st, _ := a.c.lookup("/dst/._x"); st != stNoEnt {
		t.Fatalf("expired move correlation falsely protected /dst/._x (status %d)", st)
	}

	// Move sidecar + principal, then advance past sidecarProtectTTL -> REMOVE must delete.
	if !a.c.save("/src/y", []byte("y")) || !a.c.save("/src/._y", []byte("ty")) {
		t.Fatal("setup y")
	}
	a.arrives()
	if st := a.c.renameStatus("/src/._y", "/dst/._y"); st != stOK {
		t.Fatalf("rename sidecar y: %d", st)
	}
	if st := a.c.renameStatus("/src/y", "/dst/y"); st != stOK {
		t.Fatalf("rename y: %d", st)
	}
	now = now.Add(sidecarProtectTTL + time.Second)
	if st := a.c.remove("/dst/._y"); st != stOK {
		t.Fatalf("remove expired /dst/._y: %d", st)
	}
	if st, _ := a.c.lookup("/dst/._y"); st != stNoEnt {
		t.Fatalf("expired protect falsely kept /dst/._y (status %d)", st)
	}
}

func TestSidecarPrincipalPathHelpers(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"._foo", "foo", true},
		{"/._foo", "foo", true},
		{"a/b/._foo.mov", "a/b/foo.mov", true},
		{"/a/b/._foo.mov", "a/b/foo.mov", true},
		{"._", "", false},
		{"a/._", "", false},
		{"a/._.", "", false},
		{"a/._..", "", false},
		{"a/._._foo", "", false},
		{"a/foo", "", false},
		{"", "", false},
	}
	for _, tc := range cases {
		got, ok := sidecarPrincipalPath(tc.in)
		if got != tc.want || ok != tc.ok {
			t.Errorf("sidecarPrincipalPath(%q) = (%q, %v), want (%q, %v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}
