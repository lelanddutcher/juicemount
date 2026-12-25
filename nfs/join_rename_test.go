package nfs

import (
	"context"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

// farClient is a helper whose every question takes one round trip.
type farClient struct {
	*pathMutClient
	trip time.Duration
}

func (c *farClient) Resolve(ctx context.Context, parent uint64, rel string) (wire.Attr, error) {
	time.Sleep(c.trip)
	return c.pathMutClient.Resolve(ctx, parent, rel)
}

func (c *farClient) Lookup(ctx context.Context, parent uint64, name string) (wire.Attr, error) {
	time.Sleep(c.trip)
	return c.pathMutClient.Lookup(ctx, parent, name)
}

func (c *farClient) RenameGuessed(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32, src, dst uint64, dstDir bool) error {
	time.Sleep(2 * c.trip) // it reads, and it writes
	return c.pathMutClient.RenameGuessed(ctx, parent, name, newParent, newName, flags, src, dst, dstDir)
}

func (c *farClient) Rename(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32) error {
	time.Sleep(4 * c.trip) // without a guess
	return c.pathMutClient.Rename(ctx, parent, name, newParent, newName, flags)
}

// A rename says to juicefs which file it may replace (rename_known.go). The questions for
// that travel beside the ones of the rename itself: three round trips on a far link, to a
// free name, over a file, and over a file that has another number here since a save in
// place (metadata/file_identity.go).
func TestKnownRenameTakesThreeRoundTrips(t *testing.T) {
	const trip = 150 * time.Millisecond
	for name, to := range map[string]string{"a free name": "deep/1/2/3/new", "over a file": "deep/1/2/3/old", "over a file saved in place": "deep/1/2/3/again"} {
		t.Run(name, func(t *testing.T) {
			p := newPathFixture(t)
			for ino, name := range map[uint64]string{81: "old", 82: "again"} {
				p.cl.attrs[ino] = wire.Attr{Inode: ino, Type: 1, Mode: 0o644, Nlink: 1, Size: 5, Mtime: 1700000000 * 1e9}
				p.cl.children[73][name] = ino
			}
			e := newDirectEngine(newDSource(&farClient{p.cl, trip}, enginehost.Status{State: enginehost.StateReady}))
			t.Cleanup(func() { _ = e.Close() })
			p.h.engine = e
			p.h.redisClient.Store(&metadata.RedisClient{})
			p.h.drainer.Store(&Drainer{ns: p.h})
			t.Cleanup(func() { p.h.redisClient.Store(nil); p.h.drainer.Store(nil) })
			tell, said := tellRename, []uint64(nil)
			t.Cleanup(func() { tellRename = tell })
			tellRename = func(_ *JuiceMountHandler, _ byte, fields ...uint64) error { said = fields; return nil }

			row := func(name string, ino uint64) *metadata.Entry {
				e := metadata.MakeEntry("deep/1/2/3/"+name, false, 5, time.Unix(1700000000, 0), ino)
				e.MtimeNsecKnown = true
				return e
			}
			guess, dest, over := renameGuess{src: 80}, shownFile{}, uint64(0)
			switch name {
			case "over a file":
				dest.entry, over = row("old", 81), 81
			case "over a file saved in place":
				p.h.store.NoteFileInode("deep/1/2/3/again", 4000, 82)
				dest.entry, over = row("again", 4000), 82
			}
			guess.dst = p.h.serverNumber(dest.entry)
			if guess.dst != over {
				t.Errorf("the guess is %d, want %d", guess.dst, over)
			}
			start := time.Now()
			if err := p.h.renameKnown("deep/1/2/3/clip", to, dest, guess); err != nil {
				t.Fatal(err)
			}
			if took := time.Since(start); took >= 4*trip {
				t.Errorf("%v, more than three round trips of %v", took, trip)
			}
			_, _, guesses := p.cl.calls()
			if len(guesses) != 1 || guesses[0].src != 80 || guesses[0].dst != over {
				t.Errorf("guesses %+v", guesses)
			}
			if over != 0 && (len(said) != 5 || said[0] != 80 || said[1] != over) {
				t.Errorf("juicefs was told %v", said)
			}
			if p.cl.has(73, "clip") {
				t.Error("the rename did not happen")
			}
		})
	}
}

// The numbers that a rename guesses are the server's, not the ones that this Mac gives
// to its programs.
func TestServerNumberOfARow(t *testing.T) {
	f := newPathFixture(t)
	f.h.store.NoteFileInode("x", 4000, 82)
	file := func(ino uint64) *metadata.Entry { return metadata.MakeEntry("x", false, 5, time.Now(), ino) }
	here := file(83)
	here.LocalOnly = true
	for want, e := range map[uint64]*metadata.Entry{82: file(4000), 83: file(83)} {
		if got := f.h.serverNumber(e); got != want {
			t.Errorf("%d, want %d", got, want)
		}
	}
	for _, e := range []*metadata.Entry{nil, here, file(1<<63 | 5)} {
		if got := f.h.serverNumber(e); got != 0 {
			t.Errorf("%d for a file that the server does not have", got)
		}
	}
}
