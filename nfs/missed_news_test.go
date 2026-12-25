package nfs

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// A teammate wrote the file again in place: the same number, the same size, new
// blocks and a new date. This Mac missed the news, so its row, its list of blocks
// and its bytes are old together, and only the server can tell. 'B' is the old
// version, 'N' the new one (its block is on this disk too).
func teammateWritesInPlace(t *testing.T, x *boundCacheFixture) {
	t.Helper()
	writeBlock(t, x, 78, bytes.Repeat([]byte{'N'}, len(x.want)))
	setRedisList(t, x, boundChunkKey(0), 78, len(x.want))
	setRedisAttr(t, x, x.ino, meta.TypeFile, 2, uint64(len(x.want)), 1700000500)
}

// A pin that looks fine is asked about too, in its turn: with up to 64 pins that
// is the next pass on any link. Then it is not ready, also without a network.
func TestGuardFindsAPinWhoseOwnNewsWasMissed(t *testing.T) {
	x, pins, pf, provider := readyPin(t)
	teammateWritesInPlace(t, x)
	x.rc.ApplyEvent(folderEvent("create", "elsewhere", 9000, 1700000700)) // used to repair it by luck
	if e, _ := pins.Get(pinnedClipPath); !pins.IsPinnedReady(pinnedClipPath) || provider.PathOutdated(*e) {
		t.Fatal("this Mac cannot know yet: that is the state to find")
	}
	pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) }) // one pass, at once
	waitForPin(t, "the end of ready", func() bool { return !pins.IsPinnedReady(pinnedClipPath) })
	x.session.SetOnline(false)
	if got, n, err := readClip(x); n != 0 {
		t.Fatalf("%d bytes of %q without a network: %v", n, got[0], err)
	}
}

// The question costs a healthy pin nothing: the same generation, ready all the
// time, and nothing written. Without a server a ready pin stays ready.
func TestGuardLeavesAHealthyPinAlone(t *testing.T) {
	x, pins, _, provider := readyPin(t)
	before, _ := pins.Get(pinnedClipPath)
	writes := func() (n int) {
		if err := x.store.DB().QueryRow(`SELECT total_changes()`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	x.store.DB().SetMaxOpenConns(1) // total_changes counts one connection
	start := writes()
	if got := provider.ProvePaths(context.Background(), []pin.Entry{*before})[0]; got != pin.PathProven {
		t.Fatalf("answer %d", got)
	}
	if n := writes(); n != start {
		t.Fatalf("%d rows written for an answer that is no news", n-start)
	}
	x.session.SetOnline(false)
	if got := provider.ProvePaths(context.Background(), []pin.Entry{*before})[0]; got != pin.PathNoAnswer {
		t.Fatalf("answer %d without a server", got)
	}
	if after, _ := pins.Get(pinnedClipPath); !pins.IsPinnedReady(pinnedClipPath) || after.Generation != before.Generation {
		t.Fatal("not ready, or made again")
	}
}

// The route that answers every read of a small file from this disk. Its list of
// blocks has the age rule of the ordinary route when there is a server to ask.
func TestEndOfFileRouteAfterMissedNews(t *testing.T) {
	const used, notUsed = "used", "not used"
	for name, tc := range map[string]struct {
		changed bool
		offline string // "", "no link", or "the user's choice"
		aged    bool
		want    string
	}{
		"young list":                           {changed: true, want: used},
		"old list, changed file":               {changed: true, aged: true, want: notUsed},
		"old list, same file":                  {aged: true, want: used},
		"old list, no link":                    {changed: true, aged: true, offline: "no link", want: used},
		"old list, offline by choice":          {changed: true, aged: true, offline: "the user's choice", want: used},
		"old list, another volume":             {aged: true, offline: "another volume", want: "refused"},
		"old list, the server does not answer": {aged: true, offline: "silent", want: notUsed},
	} {
		for route, offset := range map[string]uint64{"whole file": 0, "at the end": 1 << 16} {
			t.Run(name+", "+route, func(t *testing.T) {
				x := newBoundCacheFixture(t)
				if got, n, err := readClip(x); n == 0 || got[0] != 'B' {
					t.Fatalf("first read: %v", err)
				}
				f := openBoundCacheFile(t, x)
				if tc.changed {
					teammateWritesInPlace(t, x)
				}
				if tc.aged {
					x.jfs.handler.cacheReader.Load().SetMappingMaxAge(200 * time.Millisecond)
					time.Sleep(250 * time.Millisecond)
				}
				switch tc.offline {
				case "no link":
					x.session.SetOnline(false)
				case "the user's choice":
					pin.SetOffline(true)
				case "another volume":
					if err := x.rdb.Set(context.Background(), "setting", `{"UUID":"other-volume","BlockSize":4096}`, 0).Err(); err != nil {
						t.Fatal(err)
					}
				case "silent":
					if err := x.rdb.RPush(context.Background(), boundChunkKey(0), "short").Err(); err != nil {
						t.Fatal(err)
					}
				}
				r, err := f.PrepareResidentRead(offset, uint32(len(x.want)+4096))
				got := notUsed
				switch {
				case err != nil:
					got = "refused"
				case r != nil:
					got = used
					if err := r.Check(); err != nil || offset == 0 && !bytes.Equal(r.Data, x.want) {
						t.Fatalf("check %v, %d bytes", err, len(r.Data))
					}
				}
				if got != tc.want || (x.jfs.handler.cacheBackendError() != nil) != (tc.want == "refused") {
					t.Fatalf("%s, want %s (%v)", got, tc.want, err)
				}
			})
		}
	}
}

// Between the compare of the fetched list and the new promise, another read
// publishes a newer list for the same size and date. The pin must not get "ready"
// with a list that nobody compared.
func TestGuardComparesTheListThatItPromises(t *testing.T) {
	x, pins, _, provider := readyPin(t)
	x.jfs.handler.invalidateReadCaches(pinnedClip)
	b := x.jfs.handler.cacheBinding.Load()
	b.beforeNewToken = func() {
		writeBlock(t, x, 78, bytes.Repeat([]byte{'N'}, len(x.want)))
		setRedisList(t, x, boundChunkKey(0), 78, len(x.want))
		x.jfs.handler.invalidateReadCaches(pinnedClip)
		if got, n, err := readClip(x); n == 0 || got[0] != 'N' {
			t.Fatalf("the other read: %v", err)
		}
	}
	if got := guard(t, provider, pins); got == pin.PathProven || pins.IsPinnedReady(pinnedClipPath) {
		t.Fatalf("answer %d, ready %v", got, pins.IsPinnedReady(pinnedClipPath))
	}
}

// A number that the server gives to another file. The size alone does not tell:
// a file of the same size with another date is another file too.
func TestDropOtherVersionComparesSizeAndDate(t *testing.T) {
	same := cache.ResidentAttr{Size: 1 << 16, MtimeNS: 1700000000*1e9 + 123, Valid: true}
	for name, tc := range map[string]struct {
		attr cache.ResidentAttr
		kept bool
	}{
		"the same":     {same, true},
		"another date": {cache.ResidentAttr{Size: same.Size, MtimeNS: same.MtimeNS + 1, Valid: true}, false},
		"another size": {cache.ResidentAttr{Size: same.Size - 1, MtimeNS: same.MtimeNS, Valid: true}, false},
		"unknown":      {cache.ResidentAttr{}, true},
	} {
		t.Run(name, func(t *testing.T) {
			x := newBoundCacheFixture(t)
			if _, n, err := readClip(x); n == 0 {
				t.Fatal(err)
			}
			r := x.jfs.handler.cacheReader.Load()
			if r.DropOtherVersion(x.ino, tc.attr); r.HasChunkMapping(x.ino, 0) != tc.kept {
				t.Fatalf("list kept %v", r.HasChunkMapping(x.ino, 0))
			}
		})
	}
}

// The cache reader starts before the pin store is open. "Not known yet" is not
// "no pins": a trim in between would drop lists that pins need.
func TestPinnedInodesBeforeThePinStoreIsOpen(t *testing.T) {
	x := newBoundCacheFixture(t)
	if _, err := x.jfs.handler.pinnedInodes(); err == nil {
		t.Fatal("said that there are no pins")
	}
	x, _, _, _ = readyPin(t) // without juicefs's own pins, which record the number
	pinned, err := x.jfs.handler.pinnedInodes()
	if _, there := pinned[x.ino]; err != nil || !there {
		t.Fatalf("the ready pin %d is not in %v (%v)", x.ino, pinned, err)
	}
}

// The server compacts the blocks of a ready pin: another list, the same size and
// date, and blocks that are not on this disk. The question of another file takes
// the pin's list along. "Ready" must go on to mean that the file opens.
func TestReadyPinOpensAfterACompactionAndANeighboursQuestion(t *testing.T) {
	const neighbour = 900001
	x, pins, _, _ := readyPin(t)
	r := x.jfs.handler.cacheReader.Load()
	setRedisAttr(t, x, neighbour, meta.TypeFile, 2, 4096, 1700000000)
	setRedisList(t, x, fmt.Sprintf("c%d_0", neighbour), 500, 4096)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := r.PrepareChunkMapping(ctx, neighbour, 0); err != nil {
		t.Fatal(err)
	}
	setRedisList(t, x, boundChunkKey(0), 79, len(x.want))
	r.SetMappingMaxAge(200 * time.Millisecond)
	time.Sleep(250 * time.Millisecond)
	if err := r.RenewMappings(neighbour, 0, 0, time.Second); err != nil {
		t.Fatal(err)
	}
	for _, online := range []bool{true, false} {
		x.session.SetOnline(online)
		buf := make([]byte, 4096)
		id, _ := x.store.LookupCachedFileIdentity(pinnedClip)
		token, err := r.ReadResidentRange(x.ino, 0, buf, cache.ResidentAttr{Size: id.Size, MtimeNS: id.MtimeNS, Valid: true})
		if ready := pins.IsPinnedReady(pinnedClipPath); !ready || err != nil || !token.Valid() || buf[0] != 'B' {
			t.Fatalf("online %v: ready %v, but the read gives %q (%v)", online, ready, buf[:1], err)
		}
	}
}

func TestChunksToEnd(t *testing.T) {
	const c = cache.ChunkSize
	for _, tc := range []struct {
		offset      uint64
		size        int64
		first, last int64
	}{
		{0, 0, 0, 0}, {0, 4096, 0, 0}, {4096, 4096, 0, 0}, {0, c, 0, 0}, {c - 1, c + 1, 0, 1}, {c, c + 1, 1, 1},
		{0, 3 * c, 0, 2}, {1 << 63, 3 * c, 2, 2},
	} {
		if first, last := chunksToEnd(tc.offset, tc.size); first != tc.first || last != tc.last {
			t.Errorf("read at %d of %d bytes: chunks %d to %d, want %d to %d", tc.offset, tc.size, first, last, tc.first, tc.last)
		}
	}
}
