package nfs

import (
	"bytes"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// readFattrMode decodes an NFSv3 fattr3 from r and returns its permission bits.
func readFattrMode(t *testing.T, r interface{ Read([]byte) (int, error) }) os.FileMode {
	t.Helper()
	var attr nfsc.Fattr
	if err := xdr.Read(r, &attr); err != nil {
		t.Fatalf("read fattr3: %v", err)
	}
	return os.FileMode(attr.FileMode).Perm()
}

// readPostOpMode decodes an NFSv3 post_op_attr and returns its mode (fatal if absent).
func readPostOpMode(t *testing.T, what string, r interface{ Read([]byte) (int, error) }) os.FileMode {
	t.Helper()
	has, err := xdr.ReadUint32(r)
	if err != nil {
		t.Fatalf("%s: read post_op_attr flag: %v", what, err)
	}
	if has != 1 {
		t.Fatalf("%s: missing post_op_attr", what)
	}
	return readFattrMode(t, r)
}

func (c *macClient) createWithMode(name string, how uint32, mode os.FileMode) (fh []byte, postMode os.FileMode) {
	c.t.Helper()
	st, r := c.call("CREATE "+name, &struct {
		rpc.Header
		Dir                                    []byte
		Name                                   string
		How, SetMode, Mode, UID, GID, Size, At uint32
		Mt                                     uint32
	}{hdr(nfsc.NFSProc3Create), c.dir(name), path.Base(name), how, 1, uint32(mode.Perm()), 0, 0, 0, 0, 0})
	if st != stOK {
		c.t.Fatalf("CREATE %s (mode %04o): status %d", name, mode.Perm(), st)
	}
	hasFH, err := xdr.ReadUint32(r)
	if err != nil || hasFH != 1 {
		c.t.Fatalf("CREATE %s: handle flag=%d err=%v", name, hasFH, err)
	}
	fh, err = xdr.ReadOpaque(r)
	if err != nil {
		c.t.Fatalf("CREATE %s: read handle: %v", name, err)
	}
	postMode = readPostOpMode(c.t, "CREATE "+name, r)
	return fh, postMode
}

func (c *macClient) chmodFH(fh []byte, mode os.FileMode) (postMode os.FileMode) {
	c.t.Helper()
	st, r := c.call("SETATTR mode", &struct {
		rpc.Header
		FH                                 []byte
		SetMode, Mode, UID, GID, Size, At  uint32
		Mt, Guard                          uint32
	}{hdr(nfsc.NFSProc3SetAttr), fh, 1, uint32(mode.Perm()), 0, 0, 0, 0, 0, 0})
	if st != stOK {
		c.t.Fatalf("SETATTR mode %04o: status %d", mode.Perm(), st)
	}
	// wcc_data: pre_op_attr (optional) then post_op_attr (optional)
	hasPre, err := xdr.ReadUint32(r)
	if err != nil {
		c.t.Fatalf("SETATTR read pre_op_attr flag: %v", err)
	}
	if hasPre == 1 {
		var pre struct {
			Size       uint64
			Msec, Mnsc uint32
			Csec, Cnsc uint32
		}
		if err := xdr.Read(r, &pre); err != nil {
			c.t.Fatalf("SETATTR read pre_op_attr: %v", err)
		}
	}
	return readPostOpMode(c.t, "SETATTR", r)
}

func (c *macClient) getattrMode(fh []byte) os.FileMode {
	c.t.Helper()
	st, r := c.call("GETATTR", &struct {
		rpc.Header
		FH []byte
	}{hdr(nfsc.NFSProc3GetAttr), fh})
	if st != stOK {
		c.t.Fatalf("GETATTR: status %d", st)
	}
	return readFattrMode(c.t, r)
}

func (c *macClient) lookupMode(name string) (fh []byte, mode os.FileMode) {
	c.t.Helper()
	st, r := c.call("LOOKUP "+name, &struct {
		rpc.Header
		Dir  []byte
		Name string
	}{hdr(nfsc.NFSProc3Lookup), c.dir(name), path.Base(name)})
	if st != stOK {
		c.t.Fatalf("LOOKUP %s: status %d", name, st)
	}
	fh, err := xdr.ReadOpaque(r)
	if err != nil {
		c.t.Fatalf("LOOKUP %s read handle: %v", name, err)
	}
	return fh, readPostOpMode(c.t, "LOOKUP "+name, r)
}

func (c *macClient) readdirPlusMode(name string) os.FileMode {
	c.t.Helper()
	entries, err := c.v.ReadDirPlus(path.Dir(name))
	if err != nil {
		c.t.Fatalf("READDIRPLUS %s: %v", path.Dir(name), err)
	}
	base := path.Base(name)
	for _, e := range entries {
		if e.Name() == base {
			return e.Mode().Perm()
		}
	}
	c.t.Fatalf("READDIRPLUS %s: %q not found", path.Dir(name), base)
	return 0
}

func (c *macClient) writeMode(fh []byte, body []byte) os.FileMode {
	c.t.Helper()
	st, r := c.call("WRITE", &struct {
		rpc.Header
		FH            []byte
		Offset        uint64
		Count, Stable uint32
		Data          []byte
	}{hdr(nfsc.NFSProc3Write), fh, 0, uint32(len(body)), 0, body})
	if st != stOK {
		c.t.Fatalf("WRITE: status %d", st)
	}
	hasPre, err := xdr.ReadUint32(r)
	if err != nil {
		c.t.Fatalf("WRITE pre_op_attr: %v", err)
	}
	if hasPre == 1 {
		var pre struct {
			Size       uint64
			Msec, Mnsc uint32
			Csec, Cnsc uint32
		}
		if err := xdr.Read(r, &pre); err != nil {
			c.t.Fatalf("WRITE pre_op_attr body: %v", err)
		}
	}
	return readPostOpMode(c.t, "WRITE", r)
}

func (a *offlineApp) serverModeAndBytes(name string) (os.FileMode, []byte) {
	a.t.Helper()
	rel := path.Clean(name)
	if len(rel) > 0 && rel[0] == '/' {
		rel = rel[1:]
	}
	if a.cl != nil {
		attr, ok := a.cl.fileAttr(rel)
		if !ok {
			a.t.Fatalf("direct server missing %q", rel)
		}
		body, ok := a.cl.fileBytes(rel)
		if !ok {
			a.t.Fatalf("direct server missing bytes for %q", rel)
		}
		return os.FileMode(attr.Mode).Perm(), body
	}
	full := filepath.Join(a.nas, rel)
	fi, err := os.Lstat(full)
	if err != nil {
		a.t.Fatalf("mount server lstat %q: %v", rel, err)
	}
	perm := fi.Mode().Perm()
	if perm&0o400 == 0 {
		_ = os.Chmod(full, perm|0o400)
		defer func() { _ = os.Chmod(full, perm) }()
	}
	body, err := os.ReadFile(full)
	if err != nil {
		a.t.Fatalf("mount server read %q: %v", rel, err)
	}
	return perm, body
}

func (a *offlineApp) assertShownMode(when, name string, fh []byte, want os.FileMode) {
	a.t.Helper()
	if got := a.c.getattrMode(fh); got != want {
		a.t.Errorf("%s %s GETATTR mode = %04o, want %04o", when, name, got, want)
	}
	if _, got := a.c.lookupMode(name); got != want {
		a.t.Errorf("%s %s LOOKUP mode = %04o, want %04o", when, name, got, want)
	}
	if got := a.c.readdirPlusMode(name); got != want {
		a.t.Errorf("%s %s READDIRPLUS mode = %04o, want %04o", when, name, got, want)
	}
}

func (a *offlineApp) waitUploaded(name string) {
	a.t.Helper()
	rel := path.Clean(name)
	if len(rel) > 0 && rel[0] == '/' {
		rel = rel[1:]
	}
	a.spool.sweepOnce(0)
	a.drainer.wakeNonBlocking()
	if !pollUntil(a.t, 15*time.Second, func() bool {
		return !a.spool.HasPending(rel) && !a.spool.waitsForUpload(rel)
	}) {
		a.t.Fatalf("upload of %q did not finish", rel)
	}
}

func newWaitingModeApp(t *testing.T, directEngine, directCreate bool) *offlineApp {
	t.Helper()
	// Keep waiting saves in spool until we explicitly sweep/drain them.
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "60")
	if directCreate {
		t.Setenv("JM_DRAIN_DIRECT_CREATE", "1")
	} else {
		t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
	}
	a := startOfflineAppOn(t, directEngine)
	if !directEngine && directCreate {
		withFakeCreateFiles(t, a.drainer)
	}
	t.Cleanup(func() {
		// Restore perms on mount root files so os.RemoveAll cleanup succeeds even for 0000/0444 files.
		if a.cl == nil {
			_ = os.Chmod(a.nas, 0o755)
			_ = filepath.WalkDir(a.nas, func(p string, d os.DirEntry, err error) error {
				if err == nil {
					if d.IsDir() {
						_ = os.Chmod(p, 0o755)
					} else {
						_ = os.Chmod(p, 0o644)
					}
				}
				return nil
			})
		}
	})
	return a
}

// Verifies `touch f; chmod 600 f; ls -l f` online before drain, plus `CREATE`
// with explicit mode, mode changes back to 0644 while waiting, and server mode
// after drain on both mount and direct engines and both JMCreateFiles and
// stage-rename drain paths.
func TestWaitingSaveModeOnlineAndCreate(t *testing.T) {
	for _, eng := range []struct {
		name         string
		directEngine bool
		directCreate bool
	}{
		{"mount_stage", false, false},
		{"mount_direct_create", false, true},
		{"direct_stage", true, false},
		{"direct_direct_create", true, true},
	} {
		t.Run(eng.name, func(t *testing.T) {
			a := newWaitingModeApp(t, eng.directEngine, eng.directCreate)

			// 1. touch f; chmod 600 f; stat/ls -l f (empty file waiting for upload)
			fhTouch, createMode := a.c.createWithMode("/touch600", 0, 0o644)
			if createMode != 0o644 {
				t.Errorf("touch CREATE mode = %04o, want 0644", createMode)
			}
			if post := a.c.chmodFH(fhTouch, 0o600); post != 0o600 {
				t.Errorf("chmod 0600 SETATTR post-op mode = %04o, want 0600", post)
			}
			a.assertShownMode("online waiting after chmod 600", "/touch600", fhTouch, 0o600)

			// 2. chmod 600 -> chmod 644 while still waiting (SetFileAttributes.Apply
			// skips Chmod if Lstat falsely reports 0644!).
			fhBack, _ := a.c.createWithMode("/back644", 0, 0o644)
			a.c.writeMode(fhBack, []byte("back-to-644"))
			a.c.chmodFH(fhBack, 0o600)
			a.assertShownMode("after chmod 600", "/back644", fhBack, 0o600)
			if post := a.c.chmodFH(fhBack, 0o644); post != 0o644 {
				t.Errorf("chmod back to 0644 SETATTR post-op mode = %04o, want 0644", post)
			}
			a.assertShownMode("after chmod back to 644", "/back644", fhBack, 0o644)

			// 3. CREATE with explicit initial modes (0600, 0755, 0444) + WRITE on open handle.
			type createCase struct {
				name string
				how  uint32
				mode os.FileMode
				body []byte
			}
			cases := []createCase{
				{"/secret600", 0, 0o600, []byte("secret-key")},
				{"/script755", 1, 0o755, []byte("#!/bin/sh\necho ok\n")},
				{"/readonly444", 0, 0o444, []byte("read-only-created")},
			}
			handles := make([][]byte, len(cases))
			for i, tc := range cases {
				fh, postCreate := a.c.createWithMode(tc.name, tc.how, tc.mode)
				handles[i] = fh
				if postCreate != tc.mode {
					t.Errorf("CREATE %s post-op mode = %04o, want %04o", tc.name, postCreate, tc.mode)
				}
				if postWrite := a.c.writeMode(fh, tc.body); postWrite != tc.mode {
					t.Errorf("WRITE %s post-op mode = %04o, want %04o", tc.name, postWrite, tc.mode)
				}
				if st := a.c.commit(fh); st != stOK {
					t.Fatalf("COMMIT %s: status %d", tc.name, st)
				}
				a.assertShownMode("online waiting after CREATE+WRITE", tc.name, fh, tc.mode)
			}

			// Wait for all waiting saves to upload and verify server modes + bytes + post-drain view.
			a.waitUploaded("/touch600")
			a.waitUploaded("/back644")
			for _, tc := range cases {
				a.waitUploaded(tc.name)
			}

			if gotMode, gotBody := a.serverModeAndBytes("/touch600"); gotMode != 0o600 || len(gotBody) != 0 {
				t.Errorf("server /touch600 mode=%04o len=%d, want 0600 len=0", gotMode, len(gotBody))
			}
			a.assertShownMode("after drain", "/touch600", fhTouch, 0o600)

			if gotMode, gotBody := a.serverModeAndBytes("/back644"); gotMode != 0o644 || string(gotBody) != "back-to-644" {
				t.Errorf("server /back644 mode=%04o body=%q, want 0644", gotMode, gotBody)
			}
			a.assertShownMode("after drain", "/back644", fhBack, 0o644)

			for i, tc := range cases {
				gotMode, gotBody := a.serverModeAndBytes(tc.name)
				if gotMode != tc.mode || !bytes.Equal(gotBody, tc.body) {
					t.Errorf("server %s mode=%04o body=%q, want %04o %q", tc.name, gotMode, gotBody, tc.mode, tc.body)
				}
				a.assertShownMode("after drain", tc.name, handles[i], tc.mode)
			}
			if eng.directCreate && a.drainer.Metrics().DrainsDirect.Load() == 0 {
				t.Errorf("expected JMCreateFiles direct publish path to run, DrainsDirect=0")
			}
		})
	}
}

// Offline modes (0755, 0600, 0640, 0444, 0000), rename before upload (mv f g),
// delete of 0444 waiting save, restart BEFORE upload, and final server mode
// after reconnect + drain on both mount and direct engines.
func TestWaitingSaveModeOfflineRestartRenameAndDrain(t *testing.T) {
	for _, eng := range []struct {
		name         string
		directEngine bool
		directCreate bool
	}{
		{"mount_stage", false, false},
		{"mount_direct_create", false, true},
		{"direct_stage", true, false},
		{"direct_direct_create", true, true},
	} {
		t.Run(eng.name, func(t *testing.T) {
			a := newWaitingModeApp(t, eng.directEngine, eng.directCreate)
			a.offline()

			type fileSpec struct {
				name      string
				finalName string
				mode      os.FileMode
				body      []byte
			}
			specs := []fileSpec{
				{"/exec.sh", "/exec.sh", 0o755, []byte("#!/bin/sh\n")},
				{"/priv.key", "/priv.key", 0o600, []byte("private-key")},
				{"/group.cfg", "/group.cfg", 0o640, []byte("group-config")},
				{"/ro.txt", "/ro.txt", 0o444, []byte("immutable-data")},
				{"/zero.bin", "/zero.bin", 0o000, []byte("no-perms")},
				{"/mv_src.sh", "/mv_dst.sh", 0o755, []byte("moved-script")},
				{"/mv_ro_src", "/mv_ro_dst", 0o444, []byte("moved-readonly")},
			}
			for _, sp := range specs {
				fh, _ := a.c.createWithMode(sp.name, 0, 0o644)
				a.c.writeMode(fh, sp.body)
				if st := a.c.commit(fh); st != stOK {
					t.Fatalf("COMMIT %s: %d", sp.name, st)
				}
				if post := a.c.chmodFH(fh, sp.mode); post != sp.mode {
					t.Errorf("offline chmod %s to %04o: post-op=%04o", sp.name, sp.mode, post)
				}
				a.assertShownMode("offline before rename/restart", sp.name, fh, sp.mode)
				if sp.finalName != sp.name {
					if !a.c.rename(sp.name, sp.finalName) {
						t.Fatalf("offline rename %s -> %s failed", sp.name, sp.finalName)
					}
					a.assertShownMode("offline after rename", sp.finalName, fh, sp.mode)
				}
			}

			// A 0444 waiting save can also be deleted cleanly while offline.
			fhDel, _ := a.c.createWithMode("/del_ro", 0, 0o444)
			a.c.writeMode(fhDel, []byte("delete-me"))
			if st := a.c.commit(fhDel); st != stOK {
				t.Fatalf("COMMIT /del_ro: %d", st)
			}
			if st := a.c.remove("/del_ro"); st != stOK {
				t.Fatalf("REMOVE 0444 waiting save failed: status %d", st)
			}

			// Finalize waiting saves and restart while STILL offline (before upload).
			a.spool.sweepOnce(0)
			a.restart()
			if !eng.directEngine && eng.directCreate {
				withFakeCreateFiles(t, a.drainer)
			}

			// After restart from SQLite, before upload: every file still shows its requested mode.
			for _, sp := range specs {
				fh, gotLookup := a.c.lookupMode(sp.finalName)
				if gotLookup != sp.mode {
					t.Errorf("after restart %s LOOKUP mode = %04o, want %04o", sp.finalName, gotLookup, sp.mode)
				}
				a.assertShownMode("after restart before upload", sp.finalName, fh, sp.mode)
			}

			// Reconnect and drain.
			a.online()
			for _, sp := range specs {
				a.waitUploaded(sp.finalName)
				gotMode, gotBody := a.serverModeAndBytes(sp.finalName)
				if gotMode != sp.mode || !bytes.Equal(gotBody, sp.body) {
					t.Errorf("server after restart+drain %s: mode=%04o body=%q, want %04o %q",
						sp.finalName, gotMode, gotBody, sp.mode, sp.body)
				}
				fh, _ := a.c.lookupMode(sp.finalName)
				a.assertShownMode("after restart+drain", sp.finalName, fh, sp.mode)
			}
		})
	}
}

// Waiting save over an existing server file:
// 1. Overwriting an existing 0644 file and chmod'ing the waiting save to 0600
//    shows 0600 immediately and delivers 0600 to the server.
// 2. Overwriting an existing 0755 executable without chmod keeps showing 0755
//    while waiting and keeps 0755 on the server.
func TestWaitingSaveModeOverExistingServerFile(t *testing.T) {
	for _, directEngine := range []bool{false, true} {
		name := "mount"
		if directEngine {
			name = "direct"
		}
		t.Run(name, func(t *testing.T) {
			a := newWaitingModeApp(t, directEngine, false)

			// Seed two files on the server: doc.txt (0644) and tool.sh (0755).
			fhDoc, _ := a.c.createWithMode("/doc.txt", 0, 0o644)
			a.c.writeMode(fhDoc, []byte("v1-doc"))
			a.c.commit(fhDoc)
			a.waitUploaded("/doc.txt")

			fhTool, _ := a.c.createWithMode("/tool.sh", 0, 0o755)
			a.c.writeMode(fhTool, []byte("#!/bin/sh\necho v1\n"))
			a.c.commit(fhTool)
			a.waitUploaded("/tool.sh")

			if m, _ := a.serverModeAndBytes("/tool.sh"); m != 0o755 {
				t.Fatalf("seeded /tool.sh mode = %04o, want 0755", m)
			}

			// Go offline so overwrites wait in spool, then overwrite both.
			a.offline()
			if !a.c.cut(fhDoc) {
				t.Fatal("truncate /doc.txt failed")
			}
			a.c.writeMode(fhDoc, []byte("v2-doc-secret"))
			a.c.commit(fhDoc)
			if post := a.c.chmodFH(fhDoc, 0o600); post != 0o600 {
				t.Errorf("chmod waiting overwrite /doc.txt: post-op=%04o, want 0600", post)
			}
			a.assertShownMode("waiting overwrite /doc.txt", "/doc.txt", fhDoc, 0o600)

			if !a.c.cut(fhTool) {
				t.Fatal("truncate /tool.sh failed")
			}
			if postWrite := a.c.writeMode(fhTool, []byte("#!/bin/sh\necho v2\n")); postWrite != 0o755 {
				t.Errorf("WRITE waiting overwrite /tool.sh: post-op=%04o, want 0755", postWrite)
			}
			a.c.commit(fhTool)
			a.assertShownMode("waiting overwrite /tool.sh", "/tool.sh", fhTool, 0o755)

			a.online()
			a.waitUploaded("/doc.txt")
			a.waitUploaded("/tool.sh")

			if m, body := a.serverModeAndBytes("/doc.txt"); m != 0o600 || string(body) != "v2-doc-secret" {
				t.Errorf("server /doc.txt mode=%04o body=%q, want 0600 v2-doc-secret", m, body)
			}
			if m, body := a.serverModeAndBytes("/tool.sh"); m != 0o755 || string(body) != "#!/bin/sh\necho v2\n" {
				t.Errorf("server /tool.sh mode=%04o body=%q, want 0755 v2", m, body)
			}
		})
	}
}

// ResolveLookupAlias (NFC/NFD Unicode lookup) on a waiting save must also
// report the requested mode rather than 0644.
func TestWaitingSaveModeLookupAlias(t *testing.T) {
	wasOffline := pin.IsOffline()
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(wasOffline) })

	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	nfd := "cafe\u0301.sh"
	nfc := "caf\u00e9.sh"
	simulateNFSCreateThenWrite(t, jfs, nfd, []byte("#!/bin/sh\n"), 1<<20)
	if !spool.HasPending(nfd) {
		t.Fatal("precondition: waiting save must be active")
	}
	if err := jfs.handler.Change(jfs).Chmod(nfd, 0o755); err != nil {
		t.Fatalf("Chmod %q: %v", nfd, err)
	}
	alias, err := jfs.ResolveLookupAlias(".", nfc)
	if err != nil || alias == nil {
		t.Fatalf("ResolveLookupAlias(%q) = %+v, %v", nfc, alias, err)
	}
	if got := alias.Info.Mode().Perm(); got != 0o755 {
		t.Fatalf("ResolveLookupAlias mode = %04o, want 0755", got)
	}
}

// Batch drain (JM_DRAIN_BATCH_INSERT=1) preserves distinct modes across
// multiple waiting saves on both mount and direct engines.
func TestWaitingSaveModeBatchDrain(t *testing.T) {
	t.Setenv("JM_DRAIN_BATCH_INSERT", "1")
	for _, directEngine := range []bool{false, true} {
		name := "mount"
		if directEngine {
			name = "direct"
		}
		t.Run(name, func(t *testing.T) {
			a := newWaitingModeApp(t, directEngine, true)
			a.offline()
			files := []struct {
				name string
				mode os.FileMode
				body []byte
			}{
				{"/b600", 0o600, []byte("b600")},
				{"/b755", 0o755, []byte("b755")},
				{"/b640", 0o640, []byte("b640")},
				{"/b444", 0o444, []byte("b444")},
			}
			for _, f := range files {
				fh, post := a.c.createWithMode(f.name, 0, f.mode)
				if post != f.mode {
					t.Errorf("CREATE %s mode=%04o, want %04o", f.name, post, f.mode)
				}
				a.c.writeMode(fh, f.body)
				a.c.commit(fh)
				a.assertShownMode("batch waiting", f.name, fh, f.mode)
			}
			a.online()
			for _, f := range files {
				a.waitUploaded(f.name)
				gotMode, gotBody := a.serverModeAndBytes(f.name)
				if gotMode != f.mode || !bytes.Equal(gotBody, f.body) {
					t.Errorf("server %s mode=%04o body=%q, want %04o %q", f.name, gotMode, gotBody, f.mode, f.body)
				}
			}
			if rows, err := a.spool.Meta().ListAll(); err != nil {
				t.Fatal(err)
			} else {
				for _, r := range rows {
					if r.DrainState != metadata.DrainDone {
						t.Errorf("row %s not done: %s", r.NFSPath, r.DrainState)
					}
				}
			}
		})
	}
}

// Restarting while a save is still in writing state (before idle sweep)
// preserves the requested mode both on clean shutdown and after an unclean
// crash, and delivers it to the server once online.
func TestWaitingSaveModeUnsweptRestart(t *testing.T) {
	for _, tc := range []struct {
		name         string
		directEngine bool
		unclean      bool
	}{
		{"mount_clean", false, false},
		{"mount_unclean", false, true},
		{"direct_clean", true, false},
		{"direct_unclean", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newWaitingModeApp(t, tc.directEngine, false)
			a.offline()

			fh, _ := a.c.createWithMode("/unswept.key", 0, 0o600)
			a.c.writeMode(fh, []byte("secret-unswept"))
			if st := a.c.commit(fh); st != stOK {
				t.Fatalf("COMMIT: %d", st)
			}
			a.assertShownMode("before unswept restart", "/unswept.key", fh, 0o600)

			// Restart WITHOUT sweepOnce so recovery sees the writing row directly.
			a.untold = tc.unclean
			a.restart()

			fh2, gotLookup := a.c.lookupMode("/unswept.key")
			if gotLookup != 0o600 {
				t.Errorf("after unswept restart LOOKUP mode = %04o, want 0600", gotLookup)
			}
			a.assertShownMode("after unswept restart", "/unswept.key", fh2, 0o600)

			a.online()
			a.waitUploaded("/unswept.key")
			if gotMode, gotBody := a.serverModeAndBytes("/unswept.key"); gotMode != 0o600 || string(gotBody) != "secret-unswept" {
				t.Errorf("server /unswept.key mode=%04o body=%q, want 0600 secret-unswept", gotMode, gotBody)
			}
		})
	}
}

