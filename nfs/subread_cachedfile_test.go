package nfs

import (
	"bufio"
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/redis/go-redis/v9"
)

func startChunkMapFakeRESP(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				r := bufio.NewReader(conn)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if !strings.HasPrefix(line, "*") {
						continue
					}
					var n int
					for i := 1; i < len(line) && line[i] >= '0' && line[i] <= '9'; i++ {
						n = n*10 + int(line[i]-'0')
					}
					args := make([]string, 0, n)
					for i := 0; i < n; i++ {
						_, _ = r.ReadString('\n')
						arg, _ := r.ReadString('\n')
						args = append(args, strings.TrimSpace(arg))
					}
					cmd := ""
					if len(args) > 0 {
						cmd = strings.ToUpper(args[0])
					}
					switch cmd {
					case "HELLO":
						_, _ = conn.Write([]byte("%0\r\n"))
					case "PING":
						_, _ = conn.Write([]byte("+PONG\r\n"))
					case "LRANGE":
						_, _ = conn.Write([]byte("*0\r\n"))
					default:
						_, _ = conn.Write([]byte("+OK\r\n"))
					}
				}
			}(c)
		}
	}()
	return ln.Addr().String()
}

func TestCachedFileAndSpoolSubreadSize(t *testing.T) {
	const mib = 1 << 20

	t.Run("nil-and-plain-cold-return-zero", func(t *testing.T) {
		var nilFile *cachedFile
		if got := nilFile.SubreadSize(0); got != 0 {
			t.Fatalf("nil.SubreadSize = %d, want 0", got)
		}
		plain := &cachedFile{name: "clip.mov", inode: 10}
		if got := plain.SubreadSize(0); got != 0 {
			t.Fatalf("plain.SubreadSize = %d, want 0", got)
		}
	})

	t.Run("local-proofs-and-owned-pin", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			f    *cachedFile
		}{
			{"snapshotProof", &cachedFile{snapshotProof: &sidecarSnapshotHandle{}}},
			{"sidecarProof", &cachedFile{sidecarProof: &sidecarReadProof{}}},
			{"ownedPin", &cachedFile{pinGeneration: "gen-1"}},
		} {
			if got := tc.f.SubreadSize(0); got != mib {
				t.Fatalf("%s: SubreadSize = %d, want %d", tc.name, got, mib)
			}
		}
	})

	t.Run("spool-read-file-uses-1mib", func(t *testing.T) {
		var nilSpool *spoolReadFile
		if got := nilSpool.SubreadSize(0); got != 0 {
			t.Fatalf("nil spoolReadFile.SubreadSize = %d, want 0", got)
		}
		spool, _ := newTestDrainer(t, DrainerConfig{})
		entry, err := spool.OpenWrite("spooled.mov")
		if err != nil {
			t.Fatal(err)
		}
		defer entry.ReleaseHandle()

		rf := &spoolReadFile{name: "spooled.mov", entry: entry}
		if got := rf.SubreadSize(0); got != mib {
			t.Fatalf("spoolReadFile.SubreadSize = %d, want %d", got, mib)
		}
		// cachedFile does not use spool lookup; it returns 0 without local proofs.
		h := &JuiceMountHandler{}
		h.spool.Store(spool)
		cf := &cachedFile{name: "spooled.mov", handler: h}
		if got := cf.SubreadSize(0); got != 0 {
			t.Fatalf("cachedFile.SubreadSize = %d, want 0", got)
		}
	})

	t.Run("has-chunk-mapping-alone-keeps-wan-256kib", func(t *testing.T) {
		addr := startChunkMapFakeRESP(t)
		rdb := redis.NewClient(&redis.Options{Addr: addr})
		t.Cleanup(func() { _ = rdb.Close() })
		cr := cache.NewReader(t.TempDir(), cache.DefaultBlockSize, rdb)
		t.Cleanup(cr.Stop)

		// Populate RAM chunk mapping for inode 42, chunk 0.
		_, _ = cr.ReadBlockWithMappingTimeout(context.Background(), 42, 0, make([]byte, 4096), time.Second)
		if !cr.HasChunkMapping(42, 0) {
			t.Fatal("precondition: expected HasChunkMapping(42, 0) == true")
		}

		f := &cachedFile{name: "wan.mov", cacheReader: cr, inode: 42}
		for _, cls := range []netprofile.LinkClass{netprofile.ClassSlow, netprofile.ClassMetered, netprofile.ClassMedium} {
			forceDefaultClass(t, cls)
			if got := f.SubreadSize(0); got != 0 {
				t.Fatalf("%s with HasChunkMapping=true: SubreadSize = %d, want 0 (preserve 256 KiB slicing)", cls, got)
			}
		}
	})

	t.Run("non-fuse-engine-classfast-only", func(t *testing.T) {
		eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
		eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
		h := &JuiceMountHandler{engine: eng}
		f := &cachedFile{name: "fast.mov", inode: 50, handler: h}

		forceDefaultClass(t, netprofile.ClassFast)
		if got := f.SubreadSize(0); got != mib {
			t.Fatalf("non-FUSE ClassFast SubreadSize = %d, want %d", got, mib)
		}
		for _, cls := range []netprofile.LinkClass{netprofile.ClassMedium, netprofile.ClassSlow, netprofile.ClassMetered} {
			forceDefaultClass(t, cls)
			if got := f.SubreadSize(0); got != 0 {
				t.Fatalf("non-FUSE %s SubreadSize = %d, want 0", cls, got)
			}
		}

		// UsesFUSE=true returns 0 (falls back to effectiveSubreadSize).
		eng.caps.UsesFUSE = true
		forceDefaultClass(t, netprofile.ClassFast)
		if got := f.SubreadSize(0); got != 0 {
			t.Fatalf("UsesFUSE ClassFast SubreadSize = %d, want 0", got)
		}
	})
}

func TestColdSubreadDurScaling(t *testing.T) {
	if got := coldSubreadDurFor(256 * 1024); got != 3*time.Millisecond {
		t.Fatalf("coldSubreadDurFor(256KiB) = %v, want 3ms", got)
	}
	if got := coldSubreadDurFor(512 * 1024); got != 6*time.Millisecond {
		t.Fatalf("coldSubreadDurFor(512KiB) = %v, want 6ms", got)
	}
	if got := coldSubreadDurFor(1 << 20); got != 12*time.Millisecond {
		t.Fatalf("coldSubreadDurFor(1MiB) = %v, want 12ms", got)
	}
	if got := coldSubreadDurFor(2 << 20); got != 12*time.Millisecond {
		t.Fatalf("coldSubreadDurFor(2MiB) = %v, want 12ms (monotonic)", got)
	}
	if got := coldSubreadDurFor(4096); got != 3*time.Millisecond {
		t.Fatalf("coldSubreadDurFor(4KiB) = %v, want 3ms", got)
	}
}

func TestReadQoSAndPendingReadKeyOneMiB(t *testing.T) {
	const mib = 1 << 20
	q := newReadQoS(1, 1, func() netprofile.LinkClass { return netprofile.ClassSlow })
	// Hold the interactive lane; a 1 MiB read at off=0 must use bulk, not wait on interactive.
	q.interactive <- struct{}{}
	defer func() { <-q.interactive }()

	rel := q.acquire(0, mib)
	rel()

	// pendingReadKey builds a valid 1 MiB key for non-sidecar regular files.
	f := &cachedFile{
		name:       "media/clip.mov",
		inode:      99,
		cachedInfo: &snapshotFileInfo{size: 10 << 20},
	}
	lease := &readHandleLease{h: &fuseReadHandle{ino: 99, epoch: 3}}
	key := f.pendingReadKey(lease, 0, mib)
	if key == nil || key.n != mib || key.off != 0 || key.ino != 99 || key.epoch != 3 {
		t.Fatalf("pendingReadKey(1MiB) = %+v, want ino=99 epoch=3 off=0 n=%d", key, mib)
	}
}
