package nfs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

func TestExportIdentityRejectsOtherServerBeforeStoreAccess(t *testing.T) {
	store, err := metadata.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.InsertToCache(metadata.MakeEntry("file", false, 3, time.Now(), 42))
	a := NewServer(Config{}, store)
	b := NewServer(Config{}, store)
	defer a.Handler().StopHandler()
	defer b.Handler().StopHandler()
	if a.ExportPath() == b.ExportPath() || len(a.ExportPath()) != 36 {
		t.Fatal("fresh servers must have different canonical exports")
	}
	root, file := a.Handler().ToHandle(nil, nil), a.Handler().ToHandle(nil, []string{"file"})
	for _, handle := range [][]byte{root, file} {
		if _, _, err := a.Handler().FromHandle(handle); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := b.Handler().FromHandle(b.Handler().ToHandle(nil, []string{"file"})); err != nil {
		t.Fatal(err)
	}
	// With no store at all, any accidental lookup/recovery would panic. Both
	// servers were constructed over the same populated store/inode above.
	b.handler.store = nil
	legacy := make([]byte, 8)
	binary.BigEndian.PutUint64(legacy, 42)
	wrongVersion := append([]byte(nil), b.Handler().ToHandle(nil, nil)...)
	binary.BigEndian.PutUint32(wrongVersion, 2)
	for name, handle := range map[string][]byte{
		"other-root": root, "other-file": file, "legacy": legacy,
		"nil": nil, "short": root[:4], "truncated": root[:len(root)-1],
		"extended": append(append([]byte(nil), root...), 0), "version": wrongVersion,
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := b.Handler().FromHandle(handle)
			var status *nfslib.NFSStatusError
			if !errors.As(err, &status) || status.NFSStatus != nfslib.NFSStatusStale {
				t.Fatalf("got %v, want STALE", err)
			}
		})
	}
}

func TestExportIdentitySurvivesSameServerRestart(t *testing.T) {
	store, err := metadata.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	initServerTestSpoolSchema(t, store)
	srv := NewServer(Config{ListenAddr: "127.0.0.1:0"}, store)
	defer srv.Handler().StopHandler()
	defer srv.Stop()
	export, root := srv.ExportPath(), srv.Handler().ToHandle(nil, nil)
	for i := 0; i < 2; i++ {
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}
		if srv.ExportPath() != export || !bytes.Equal(root, srv.Handler().ToHandle(nil, nil)) {
			t.Fatal("same Server changed identity")
		}
		if _, _, err := srv.Handler().FromHandle(root); err != nil {
			t.Fatal(err)
		}
		if err := srv.Stop(); err != nil {
			t.Fatal(err)
		}
	}
}

type exportFailedEntropy struct{}

func (exportFailedEntropy) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestExportIdentityInitializationFailsClosed(t *testing.T) {
	for name, identity := range map[string]exportIdentity{
		"uninitialized": {}, "entropy-error": newExportIdentity(exportFailedEntropy{}),
		"short-entropy": newExportIdentity(strings.NewReader("short")),
		"zero-entropy":  newExportIdentity(bytes.NewReader(make([]byte, 16))),
	} {
		t.Run(name, func(t *testing.T) {
			h := &JuiceMountHandler{export: identity}
			srv := &Server{handler: h, config: Config{ListenAddr: "127.0.0.1:0"}}
			if err := srv.Start(); err == nil {
				t.Fatal("invalid identity published listener")
			}
			if srv.IsRunning() || srv.Addr() != "" || srv.ExportPath() != "" {
				t.Fatal("invalid server published identity")
			}
			if h.ToHandle(nil, nil) != nil {
				t.Fatal("invalid identity published root handle")
			}
			status, fs, _ := h.Mount(nil, nil, nfslib.MountRequest{Dirpath: []byte("/")})
			if status == nfslib.MountStatusOk || fs != nil {
				t.Fatal("invalid identity accepted MOUNT")
			}
		})
	}
}

// Exercise the actual encoded RPC boundary, including the denied-MOUNT union.
// There is deliberately no backing Store: invalid handles must fail before it.
func TestExportIdentityEncodedRPC(t *testing.T) {
	h := NewHandler(nil, "")
	defer h.StopHandler()
	other := NewHandler(nil, "")
	defer other.StopHandler()
	server := nfslib.NewManagedServer(h)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		_ = listener.Close()
		if !server.Quiesce(time.Second) {
			t.Error("RPC server did not quiesce")
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("Serve did not return")
		}
	})
	for name, path := range map[string]string{
		"exact": h.ExportPath(), "root": "/", "stale": other.ExportPath(),
		"empty": "", "trailing-slash": h.ExportPath() + "/", "dot-alias": "/./" + h.ExportPath()[1:],
		"upper": strings.ToUpper(h.ExportPath()), "nul": h.ExportPath() + "\x00",
	} {
		t.Run(name, func(t *testing.T) {
			body := exportRPC(t, conn, 100005, 1, []byte(path))
			status := binary.BigEndian.Uint32(body)
			if name == "exact" {
				if status != 0 {
					t.Fatalf("exact MOUNT denied: %d", status)
				}
				handle, err := xdr.ReadOpaque(bytes.NewReader(body[4:]))
				if err != nil || !bytes.Equal(handle, h.ToHandle(nil, nil)) {
					t.Fatalf("root handle mismatch: %x %v", handle, err)
				}
			} else if status != uint32(nfslib.MountStatusErrAcces) || len(body) != 4 {
				t.Fatalf("denied MOUNT must emit status only: %x", body)
			}
		})
	}
	legacy := make([]byte, 8)
	binary.BigEndian.PutUint64(legacy, 1)
	for name, handle := range map[string][]byte{"other-root": other.ToHandle(nil, nil), "other-inode": other.export.handle(42), "legacy-root": legacy} {
		t.Run(name, func(t *testing.T) {
			body := exportRPC(t, conn, 100003, uint32(nfslib.NFSProcedureGetAttr), handle)
			if len(body) != 4 || binary.BigEndian.Uint32(body) != uint32(nfslib.NFSStatusStale) {
				t.Fatalf("wrong export GETATTR did not return STALE: %x", body)
			}
		})
	}
}

// exportRequest is one call with an opaque argument, framed for TCP.
func exportRequest(t *testing.T, program, proc uint32, opaque []byte) []byte {
	t.Helper()
	var request bytes.Buffer
	// xid, CALL, RPC v2, program, v3, procedure, AUTH_NULL credential/verifier.
	for _, word := range []uint32{1, 0, 2, program, 3, proc, 0, 0, 0, 0} {
		if err := binary.Write(&request, binary.BigEndian, word); err != nil {
			t.Fatal(err)
		}
	}
	if err := xdr.Write(&request, opaque); err != nil {
		t.Fatal(err)
	}
	frame := make([]byte, 4+request.Len())
	binary.BigEndian.PutUint32(frame, uint32(request.Len())|0x80000000)
	copy(frame[4:], request.Bytes())
	return frame
}

func exportRPC(t *testing.T, conn net.Conn, program, proc uint32, opaque []byte) []byte {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(exportRequest(t, program, proc, opaque)); err != nil {
		t.Fatal(err)
	}
	var reply []byte
	for {
		var marker uint32
		if err := binary.Read(conn, binary.BigEndian, &marker); err != nil {
			t.Fatal(err)
		}
		size := marker & 0x7fffffff
		if size > 1<<20 {
			t.Fatal("unbounded RPC reply")
		}
		fragment := make([]byte, size)
		if _, err := io.ReadFull(conn, fragment); err != nil {
			t.Fatal(err)
		}
		reply = append(reply, fragment...)
		if marker&0x80000000 != 0 {
			break
		}
	}
	if len(reply) < 24 || binary.BigEndian.Uint32(reply) != 1 || binary.BigEndian.Uint32(reply[4:]) != 1 || !bytes.Equal(reply[8:24], make([]byte, 16)) {
		t.Fatalf("unexpected RPC reply header: %x", reply)
	}
	return reply[24:]
}

func TestExportIdentityDisplayNameAndSanitization(t *testing.T) {
	store, err := metadata.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	validCases := []struct {
		name string
		cfg  Config
		want string
	}{
		{name: "volume-name", cfg: Config{VolumeName: "zpool-dev"}, want: "zpool-dev"},
		{name: "volume-name-with-space", cfg: Config{VolumeName: "Studio Media"}, want: "Studio Media"},
		{name: "trimmed-volume-name", cfg: Config{VolumeName: "  Studio Media  "}, want: "Studio Media"},
		{name: "cafe-nfc", cfg: Config{VolumeName: "Caf\u00e9"}, want: "Caf\u00e9"},
		{name: "cafe-nfd", cfg: Config{VolumeName: "Cafe\u0301"}, want: "Cafe\u0301"},
		{name: "colon-sanitized", cfg: Config{VolumeName: "Edit:2026"}, want: "Edit-2026"},
		{name: "comma-sanitized", cfg: Config{VolumeName: "a,b"}, want: "a-b"},
		{name: "semicolon-sanitized", cfg: Config{VolumeName: "a;b"}, want: "a-b"},
		{name: "at-sanitized", cfg: Config{VolumeName: "a@b"}, want: "a-b"},
		{name: "percent-sanitized", cfg: Config{VolumeName: "a%20b"}, want: "a-20b"},
		{name: "bidi-rlo-stripped", cfg: Config{VolumeName: "\u202Eevil"}, want: "evil"},
		{name: "traversal-sanitized", cfg: Config{VolumeName: "../etc"}, want: "etc"},
		{name: "slash-sanitized", cfg: Config{VolumeName: "a/b"}, want: "a-b"},
		{name: "backslash-sanitized", cfg: Config{VolumeName: `a\b`}, want: "a-b"},
		{name: "nul-sanitized", cfg: Config{VolumeName: "vol\x00name"}, want: "vol-name"},
		{name: "newline-sanitized", cfg: Config{VolumeName: "vol\nname"}, want: "vol-name"},
		{name: "fallback-mountpoint-base", cfg: Config{MountPoint: "/Volumes/zpool-dev"}, want: "zpool-dev"},
		{name: "fallback-mountpoint-trailing-slash", cfg: Config{MountPoint: "/Volumes/Studio Media/"}, want: "Studio Media"},
		{name: "whitespace-volume-falls-back-to-mountpoint", cfg: Config{VolumeName: "   ", MountPoint: "/Volumes/zpool-dev"}, want: "zpool-dev"},
		{name: "slashes-volume-falls-back-to-mountpoint", cfg: Config{VolumeName: "///", MountPoint: "/Volumes/zpool-dev"}, want: "zpool-dev"},
		{name: "dotdot-volume-falls-back-to-mountpoint", cfg: Config{VolumeName: "..", MountPoint: "/Volumes/zpool-dev"}, want: "zpool-dev"},
		{name: "zwsp-volume-falls-back-to-mountpoint", cfg: Config{VolumeName: "\u200B", MountPoint: "/Volumes/zpool-dev"}, want: "zpool-dev"},
		{name: "volume-overrides-mountpoint", cfg: Config{VolumeName: "Studio Media", MountPoint: "/Users/alice/mnt"}, want: "Studio Media"},
		{name: "overlong-ascii-capped-64", cfg: Config{VolumeName: strings.Repeat("a", 80)}, want: strings.Repeat("a", 64)},
		{name: "overlong-utf8-nfc-boundary", cfg: Config{VolumeName: strings.Repeat("a", 63) + "\u00e9"}, want: strings.Repeat("a", 63)},
		{name: "overlong-utf8-nfd-boundary", cfg: Config{VolumeName: strings.Repeat("a", 63) + "e\u0301"}, want: strings.Repeat("a", 63)},
		{name: "overlong-trims-trailing-space", cfg: Config{VolumeName: strings.Repeat("a", 60) + "    " + "extra"}, want: strings.Repeat("a", 60)},
	}
	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewServer(tc.cfg, store)
			defer srv.Handler().StopHandler()
			got := srv.ExportPath()
			if !strings.HasPrefix(got, "/jm-") {
				t.Fatalf("ExportPath() = %q, missing /jm- prefix", got)
			}
			wantSuffix := "/" + tc.want
			if !strings.HasSuffix(got, wantSuffix) || len(got) != 36+len(wantSuffix) {
				t.Fatalf("ExportPath() = %q, want /jm-<32-hex>%s", got, wantSuffix)
			}
			if !utf8.ValidString(got) || len(tc.want) > maxExportDisplayNameBytes {
				t.Fatalf("ExportPath() = %q is invalid UTF-8 or over cap", got)
			}
		})
	}

	fallbackBareCases := []struct {
		name string
		cfg  Config
	}{
		{name: "empty", cfg: Config{}},
		{name: "whitespace-only", cfg: Config{VolumeName: "   "}},
		{name: "dot", cfg: Config{VolumeName: "."}},
		{name: "dotdot", cfg: Config{VolumeName: ".."}},
		{name: "slashes-only", cfg: Config{VolumeName: "///"}},
		{name: "zwsp-only", cfg: Config{VolumeName: "\u200B"}},
		{name: "bidi-only", cfg: Config{VolumeName: "\u202E"}},
		{name: "control-only", cfg: Config{VolumeName: "\x00\n\r\t\x7f"}},
		{name: "invalid-utf8", cfg: Config{VolumeName: "bad\xffname"}},
		{name: "root-mountpoint", cfg: Config{MountPoint: "/"}},
		{name: "dots-and-spaces-only", cfg: Config{VolumeName: "." + strings.Repeat(" ", 64) + "."}},
	}
	for _, tc := range fallbackBareCases {
		t.Run("bare-"+tc.name, func(t *testing.T) {
			srv := NewServer(tc.cfg, store)
			defer srv.Handler().StopHandler()
			got := srv.ExportPath()
			if !strings.HasPrefix(got, "/jm-") || len(got) != 36 || strings.Count(got, "/") != 1 {
				t.Fatalf("ExportPath() = %q, want bare /jm-<32-hex>", got)
			}
		})
	}

	t.Run("invalid-internal-display-name-fails-closed", func(t *testing.T) {
		id := newExportIdentity(strings.NewReader("0123456789abcdef"))
		id.displayName = "../evil"
		h := &JuiceMountHandler{export: id}
		srv := &Server{handler: h, config: Config{ListenAddr: "127.0.0.1:0"}}
		if srv.ExportPath() != "" {
			t.Fatalf("invalid displayName published export %q", srv.ExportPath())
		}
		if err := srv.Start(); err == nil {
			t.Fatal("invalid displayName published listener")
		}
		status, fs, _ := h.Mount(nil, nil, nfslib.MountRequest{Dirpath: []byte("/jm-30313233343536373839616263646566/../evil")})
		if status == nfslib.MountStatusOk || fs != nil {
			t.Fatal("invalid displayName accepted MOUNT")
		}
	})
}

func TestExportIdentityNamedEncodedRPC(t *testing.T) {
	h := NewHandler(nil, "", WithExportName("Studio Media"))
	defer h.StopHandler()
	other := NewHandler(nil, "", WithExportName("Studio Media"))
	defer other.StopHandler()

	export := h.ExportPath()
	bare := export[:36]
	if !strings.HasSuffix(export, "/Studio Media") {
		t.Fatalf("ExportPath() = %q, want /Studio Media suffix", export)
	}

	server := nfslib.NewManagedServer(h)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		_ = listener.Close()
		if !server.Quiesce(time.Second) {
			t.Error("RPC server did not quiesce")
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("Serve did not return")
		}
	})

	for name, path := range map[string]string{
		"exact":          export,
		"bare-token":     bare,
		"wrong-name":     bare + "/Other",
		"trailing-slash": export + "/",
		"other-server":   other.ExportPath(),
		"root":           "/",
	} {
		t.Run(name, func(t *testing.T) {
			body := exportRPC(t, conn, 100005, 1, []byte(path))
			status := binary.BigEndian.Uint32(body)
			if name == "exact" {
				if status != 0 {
					t.Fatalf("exact named MOUNT denied: %d", status)
				}
				handle, err := xdr.ReadOpaque(bytes.NewReader(body[4:]))
				if err != nil || !bytes.Equal(handle, h.ToHandle(nil, nil)) {
					t.Fatalf("root handle mismatch: %x %v", handle, err)
				}
			} else if status != uint32(nfslib.MountStatusErrAcces) || len(body) != 4 {
				t.Fatalf("denied MOUNT for %q must emit status only: %x", path, body)
			}
		})
	}
}
