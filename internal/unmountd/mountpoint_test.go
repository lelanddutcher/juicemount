package unmountd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
	"golang.org/x/sys/unix"
)

// mpRig is the real daemon core, transport and client over a test parent
// directory (standing in for /Volumes) owned by the test user.
type mpRig struct {
	parent  string
	kernel  *fakeKernel
	svc     *Service
	client  func(listener int) *client.Client
	log     func() string
	leafACL func() error // the leaf ACL check (nil: no ACL)
	args    client.MountpointArgs
}

func newMPRig(t *testing.T) *mpRig {
	t.Helper()
	r := &mpRig{parent: t.TempDir(), kernel: newFake(Entry{FSID: FSID{1, 1}, Type: "apfs", MntOnName: "/"})}
	st, err := OpenStore(testRoot(t), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var log strings.Builder
	r.log = func() string { mu.Lock(); defer mu.Unlock(); return log.String() }
	cfg := &MountpointConfig{Parent: r.parent, ParentOwner: uint32(os.Getuid()),
		ACL: func(fd int, leaf bool) error {
			if leaf && r.leafACL != nil {
				return r.leafACL()
			}
			return nil
		},
		PrimaryGID: func(uint32) (uint32, error) { return uint32(os.Getgid()), nil },
		LocalFS: func(fd int) ([2]int32, error) {
			var fs unix.Statfs_t
			err := unix.Fstatfs(fd, &fs)
			return fs.Fsid.Val, err
		}}
	svc, err := NewService(Config{Store: st, Kernel: r.kernel, Policy: fastPolicy(), Mountpoints: cfg,
		Logf: func(f string, a ...any) { mu.Lock(); defer mu.Unlock(); fmt.Fprintf(&log, f+"\n", a...) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)
	r.svc = svc
	tr := newXPCTransport(svc, client.ChannelRelease, t.Logf)
	var next atomic.Uint64
	r.client = func(listener int) *client.Client {
		c := client.New(client.Options{CallTimeout: time.Second, Dial: func(string, string) (client.Conn, error) {
			id := next.Add(1)
			tr.peerOpen(listener, id, uint32(os.Getuid()), 7, acceptAll)
			return &loopConn{tr: tr, id: id, events: make(chan client.Event)}, nil
		}})
		t.Cleanup(c.Close)
		return c
	}
	var ps unix.Stat_t
	if err := unix.Stat(r.parent, &ps); err != nil {
		t.Fatal(err)
	}
	r.args = client.MountpointArgs{Name: "Team Media", Nonce: strings.Repeat("ab", 16), Operation: strings.Repeat("cd", 16),
		Boot: testBoot, GID: uint32(os.Getgid()), ExpectedParentDev: uint64(ps.Dev), ExpectedParentIno: uint64(ps.Ino)}
	return r
}

func (r *mpRig) entries(t *testing.T) []string {
	t.Helper()
	des, err := os.ReadDir(r.parent)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, d := range des {
		names = append(names, d.Name())
	}
	return names
}

// E-11: the service's own uid gets an empty 0700 directory through the real
// transport, and the helper's log says who asked for what.
func TestPrepareMountpointCreatesOwnedEmptyDirectory(t *testing.T) {
	r := newMPRig(t)
	res, err := r.client(lService).PrepareMountpoint(context.Background(), r.args)
	if err != nil || res.State != client.MountpointCreated {
		t.Fatalf("prepare: %+v %v", res, err)
	}
	path := filepath.Join(r.parent, "Team Media")
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatal(err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&0o7777 != 0o700 || st.Uid != uint32(os.Getuid()) || st.Gid != uint32(os.Getgid()) {
		t.Fatalf("directory mode %o uid %d gid %d", st.Mode, st.Uid, st.Gid)
	}
	if res.Path != path || res.LeafIno != uint64(st.Ino) || res.AfterMode != 0o700 || res.UID != uint32(os.Getuid()) {
		t.Fatalf("receipt %+v", res)
	}
	if des, _ := os.ReadDir(path); len(des) != 0 {
		t.Fatalf("not empty: %v", des)
	}
	want := fmt.Sprintf("mountpoint prepare uid=%d role=%d asid=7", os.Getuid(), RoleService)
	if l := r.log(); !strings.Contains(l, want) || !strings.Contains(l, `name="Team Media"`) || !strings.Contains(l, "result=created") {
		t.Fatalf("audit log lacks caller, name or result:\n%s", l)
	}
	// Create only: a second call on the now-existing name changes nothing.
	again := r.args
	again.Nonce = strings.Repeat("ef", 16)
	if res, err := r.client(lService).PrepareMountpoint(context.Background(), again); !errors.Is(err, client.ErrMountpointRefused) || !res.NoEffects {
		t.Fatalf("second prepare: %+v %v", res, err)
	}
}

// Every refusal leaves the parent exactly as it was.
func TestPrepareMountpointRefusals(t *testing.T) {
	cases := []struct {
		name string
		set  func(r *mpRig, a *client.MountpointArgs)
		want error
	}{
		{"gui listener", func(r *mpRig, a *client.MountpointArgs) {}, client.ErrNotAuthorized},
		{"other group", func(r *mpRig, a *client.MountpointArgs) { a.GID++ }, client.ErrMountpointRefused},
		{"other boot", func(r *mpRig, a *client.MountpointArgs) { a.Boot = "other" }, client.ErrMountpointRefused},
		{"parent replaced", func(r *mpRig, a *client.MountpointArgs) { a.ExpectedParentIno++ }, client.ErrMountpointRefused},
		{"mounted there", func(r *mpRig, a *client.MountpointArgs) {
			r.kernel.setEntries(Entry{FSID: FSID{1, 1}, Type: "apfs", MntOnName: "/"}, Entry{FSID: FSID{2, 2}, Type: "smbfs", MntOnName: filepath.Join(r.parent, a.Name)})
		}, client.ErrMountpointRefused},
		{"nonlocal ancestry", func(r *mpRig, a *client.MountpointArgs) {
			r.kernel.setEntries(Entry{FSID: FSID{1, 1}, Type: "apfs", MntOnName: "/"}, Entry{FSID: FSID{2, 2}, Type: "nfs", MntOnName: r.parent})
		}, client.ErrMountpointRefused},
		{"symlink name", func(r *mpRig, a *client.MountpointArgs) {
			_ = os.Symlink("/", filepath.Join(r.parent, a.Name))
		}, client.ErrMountpointRefused},
		// Made, then found unsafe before the handover: removed again.
		{"leaf acl rolled back", func(r *mpRig, a *client.MountpointArgs) { r.leafACL = func() error { return errors.New("acl") } }, client.ErrMountpointRefused},
		{"empty mount table", func(r *mpRig, a *client.MountpointArgs) { r.kernel.setEntries() }, client.ErrMountpointRefused},
		{"mounted there, other case", func(r *mpRig, a *client.MountpointArgs) {
			r.kernel.setEntries(Entry{FSID: FSID{1, 1}, Type: "apfs", MntOnName: "/"}, Entry{FSID: FSID{2, 2}, Type: "smbfs", MntOnName: filepath.Join(r.parent, "TEAM MEDIA")})
		}, client.ErrMountpointRefused},
		{"quota", func(r *mpRig, a *client.MountpointArgs) {
			for i := 0; i < MaxMountpointsPerUID; i++ {
				_ = os.Mkdir(filepath.Join(r.parent, fmt.Sprint("v", i)), 0o700)
			}
		}, client.ErrMountpointRefused},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newMPRig(t)
			args := r.args
			tc.set(r, &args)
			before := r.entries(t)
			if tc.name == "symlink name" && len(before) != 1 || tc.name == "quota" && len(before) != MaxMountpointsPerUID {
				t.Fatal("fixture not planted")
			}
			l := lService
			if tc.name == "gui listener" {
				l = lStatus
			}
			res, err := r.client(l).PrepareMountpoint(context.Background(), args)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %+v %v, want %v", res, err, tc.want)
			}
			if tc.want == client.ErrMountpointRefused && (!res.NoEffects || res.Reason == "") {
				t.Fatalf("refusal without proof of no effect: %+v", res)
			}
			if after := r.entries(t); fmt.Sprint(after) != fmt.Sprint(before) {
				t.Fatalf("parent changed: %v -> %v", before, after)
			}
			if !strings.Contains(r.log(), "mountpoint prepare") {
				t.Fatalf("refusal not audited:\n%s", r.log())
			}
		})
	}
}

// Finding 1 of the E-11 review: another root process swaps the new folder
// before the handover. The helper must not remove the stranger's folder and
// must not claim "no effect".
func TestPrepareMountpointNeverRemovesAForeignDirectory(t *testing.T) {
	r := newMPRig(t)
	path := filepath.Join(r.parent, r.args.Name)
	r.leafACL = func() error {
		if err := os.Rename(path, path+" ours"); err != nil {
			return err
		}
		if err := os.Mkdir(path, 0o755); err != nil {
			return err
		}
		return errors.New("acl")
	}
	res, err := r.client(lService).PrepareMountpoint(context.Background(), r.args)
	if !errors.Is(err, client.ErrMountpointUncertain) || res.NoEffects {
		t.Fatalf("got %+v %v, want uncertain", res, err)
	}
	if fi, err := os.Lstat(path); err != nil || !fi.IsDir() {
		t.Fatalf("foreign directory removed: %v", err)
	}
}

// Names that are not one plain, non-system component never cross the wire,
// and the daemon refuses them again if they do.
func TestPrepareMountpointNameRule(t *testing.T) {
	for _, n := range []string{"", ".", "..", ".hidden", "a/b", "../x", "a\x00b", "a\nb", "a:b", " lead", "trail ",
		"Macintosh HD", "macintosh hd - data", "Recovery", "com.apple.TimeMachine.localsnapshots", strings.Repeat("x", 256), "bad\xff",
		"a\\b", "Macintosh\u200b HD", "Macintosh\u00a0HD", "COM.APPLE.x", "\u017fystem", "Preboot\ufe0f"} {
		if client.ValidMountpointName(n) {
			t.Errorf("name %q accepted", n)
		}
	}
	for _, n := range []string{"JuiceMount", "Team Media", "Projekte Übersicht", strings.Repeat("x", 255)} {
		if !client.ValidMountpointName(n) {
			t.Errorf("name %q refused", n)
		}
	}
	r := newMPRig(t)
	bad := r.args
	bad.GID = ^uint32(0)
	if _, err := r.client(lService).PrepareMountpoint(context.Background(), bad); !errors.Is(err, client.ErrFraming) {
		t.Fatalf("gid -1 crossed the wire: %v", err)
	}
	for _, n := range []string{"../escape", "Macintosh HD", ".x"} {
		args := r.args
		args.Name = n
		res, err := r.svc.PrepareMountpoint(Caller{UID: uint32(os.Getuid()), Role: RoleService}, args)
		if err != nil || res.State != client.MountpointRefused || !res.NoEffects || len(r.entries(t)) != 0 {
			t.Fatalf("daemon accepted name %q: %+v %v", n, res, err)
		}
	}
}

// A daemon from before E-11 answers bad_request and changed nothing; the
// caller keeps its administrator route (nfscustody falls back on any error).
func TestPrepareMountpointAgainstOlderDaemon(t *testing.T) {
	c := client.New(client.Options{CallTimeout: time.Second, Dial: func(string, string) (client.Conn, error) {
		return oldDaemonConn{}, nil
	}})
	defer c.Close()
	r := newMPRig(t)
	if _, err := c.PrepareMountpoint(context.Background(), r.args); !errors.Is(err, client.ErrBadRequest) {
		t.Fatalf("older daemon: %v", err)
	}
}

// oldDaemonConn decodes with the pre-E-11 rule: unknown op or field refused.
type oldDaemonConn struct{}

func (oldDaemonConn) RoundTrip(_ context.Context, v int64, body []byte) (int64, []byte, error) {
	b, _ := client.EncodeResponse(client.Response{Code: client.CodeBadRequest, Message: "unmountd wire: malformed message: unknown op \"prepare_mountpoint\""})
	if !strings.Contains(string(body), `"op":"prepare_mountpoint"`) {
		return 0, nil, errors.New("unexpected request")
	}
	return v, b, nil
}
func (oldDaemonConn) Events() <-chan client.Event { return nil }
func (oldDaemonConn) Close()                      {}
