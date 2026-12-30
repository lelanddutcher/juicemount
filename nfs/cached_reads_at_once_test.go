package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A program that opens a project reads hundreds of small files at the same
// moment. All of them are in this Mac's cache; what they need from the server
// is the proof of their paths and their lists of blocks.

const projectFileSize = 40000 // a waveform: more than one READ may take without the file's size

func projectFile(i int) string { return fmt.Sprintf("project/peaks/f%03d.pek", i) }

func projectBytes(i int) []byte {
	return bytes.Repeat([]byte{byte(i), byte(i >> 8), 0x5a}, projectFileSize/3+1)[:projectFileSize]
}

// farRedis is the fixture's Redis behind a link with a delay, and a count of
// what goes over it. The delay is each way; set it after the fixture is up.
type farRedis struct {
	url    string
	oneWay atomic.Int64 // ns
	mute   atomic.Bool  // answers are held back while it is true
	trips  atomic.Int64 // packets of requests (a pipeline is one)
	bytes  atomic.Int64
	opened atomic.Int64
}

func newFarRedis(t *testing.T, raw string) *farRedis {
	t.Helper()
	at, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	host := at.Host
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	at.Host = ln.Addr().String()
	f := &farRedis{url: at.String()}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var conns []net.Conn
	pump := func(dst, src net.Conn, ask bool) {
		type part struct {
			at time.Time
			b  []byte
		}
		way := make(chan part, 4096)
		wg.Add(2)
		go func() {
			defer wg.Done()
			defer close(way)
			buf := make([]byte, 64<<10)
			for {
				n, err := src.Read(buf)
				if n > 0 {
					if ask {
						f.trips.Add(1)
						f.bytes.Add(int64(n))
					}
					way <- part{time.Now().Add(time.Duration(f.oneWay.Load())), bytes.Clone(buf[:n])}
				}
				if err != nil {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			for p := range way {
				time.Sleep(time.Until(p.at))
				for !ask && f.mute.Load() {
					time.Sleep(5 * time.Millisecond)
				}
				_, _ = dst.Write(p.b)
			}
			_ = dst.Close()
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			near, err := ln.Accept()
			if err != nil {
				return
			}
			far, err := net.Dial("tcp", host)
			if err != nil {
				_ = near.Close()
				continue
			}
			f.opened.Add(1)
			mu.Lock()
			conns = append(conns, near, far)
			mu.Unlock()
			pump(far, near, true)
			pump(near, far, false)
		}
	}()
	t.Cleanup(func() {
		f.mute.Store(false)
		_ = ln.Close()
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return f
}

// addProject puts n cached files on the volume that no read has proven yet.
func addProject(t *testing.T, x *boundCacheFixture, n int) {
	t.Helper()
	attr := func(typ uint8, parent, size uint64) []byte {
		return (&meta.Attr{Typ: typ, Parent: meta.Ino(parent), Length: size, Mtime: 1700000000, Mtimensec: 123}).Marshal()
	}
	edge := func(typ byte, inode uint64) []byte {
		return binary.BigEndian.AppendUint64([]byte{typ}, inode)
	}
	chunks, err := cache.VolumeCacheDir(x.volumeUUID)
	if err != nil {
		t.Fatal(err)
	}
	pipe := x.rdb.Pipeline()
	ctx := context.Background()
	const project, peaks = 9000001, 9000002
	pipe.HSet(ctx, "d1", "project", edge(meta.TypeDirectory, project))
	pipe.Set(ctx, fmt.Sprintf("i%d", project), attr(meta.TypeDirectory, 1, 0), 0)
	pipe.HSet(ctx, fmt.Sprintf("d%d", project), "peaks", edge(meta.TypeDirectory, peaks))
	pipe.Set(ctx, fmt.Sprintf("i%d", peaks), attr(meta.TypeDirectory, project, 0), 0)
	entries := []*metadata.Entry{metadata.MakeEntry("project", true, 0, time.Unix(1700000000, 123), project),
		metadata.MakeEntry("project/peaks", true, 0, time.Unix(1700000000, 123), peaks)}
	if err := os.MkdirAll(filepath.Join(x.fuseRoot, "project/peaks"), 0o700); err != nil {
		t.Fatal(err)
	}
	table := crc32.MakeTable(crc32.Castagnoli)
	for i := range n {
		body := projectBytes(i)
		backing := filepath.Join(x.fuseRoot, projectFile(i))
		// Other bytes than the cache has: a read that went to the mount shows.
		if err := os.WriteFile(backing, bytes.Repeat([]byte{'F'}, len(body)), 0o600); err != nil {
			t.Fatal(err)
		}
		ino, slice := inodeOfPath(t, backing), uint64(1000+i)
		var record [24]byte
		binary.BigEndian.PutUint64(record[4:12], slice)
		binary.BigEndian.PutUint32(record[12:16], uint32(len(body)))
		binary.BigEndian.PutUint32(record[20:24], uint32(len(body)))
		pipe.HSet(ctx, fmt.Sprintf("d%d", peaks), filepath.Base(backing), edge(meta.TypeFile, ino))
		pipe.Set(ctx, fmt.Sprintf("i%d", ino), attr(meta.TypeFile, peaks, uint64(len(body))), 0)
		pipe.RPush(ctx, fmt.Sprintf("c%d_0", ino), string(record[:]))
		entries = append(entries, metadata.MakeEntry(projectFile(i), false, int64(len(body)), time.Unix(1700000000, 123), ino))
		encoded := bytes.Clone(body)
		for start := 0; start < len(body); start += 32 << 10 {
			encoded = binary.BigEndian.AppendUint32(encoded, crc32.Checksum(body[start:min(start+32<<10, len(body))], table))
		}
		block := filepath.Join(chunks, fmt.Sprintf("0/%d/%d_0_%d", slice/1000, slice, len(body)))
		if err := errors.Join(os.MkdirAll(filepath.Dir(block), 0o700), os.WriteFile(block, encoded, 0o600)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		e.MtimeNsecKnown = true
		if err := x.store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
}

// proofCounter counts the questions for paths and the round trips they took.
type proofCounter struct{ questions, trips atomic.Int64 }

func countProofs(b *cacheBinding) *proofCounter {
	c := &proofCounter{}
	one, many := b.readProof, b.readProofs
	b.readProof = func(ctx context.Context, uuid, name string, ids []uint64) (metadata.RedisPathProof, error) {
		c.questions.Add(1)
		c.trips.Add(1)
		return one(ctx, uuid, name, ids)
	}
	b.readProofs = func(ctx context.Context, uuid string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
		c.questions.Add(int64(len(q)))
		c.trips.Add(1)
		return many(ctx, uuid, q)
	}
	return c
}

type atOnce struct {
	later, wrong, mount int
	all, median         time.Duration // until the last one ended; of one read
}

// readAtOnce reads each file once, all at the same moment, as a READ of the NFS
// server does it: the whole file in one request that goes over its end.
func readAtOnce(t *testing.T, x *boundCacheFixture, n int) atOnce {
	t.Helper()
	files := make([]*cachedFile, n)
	for i := range files {
		f, err := x.jfs.OpenFile(projectFile(i), os.O_RDONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		files[i] = f.(*cachedFile)
		files[i].memBuf, files[i].readahead = nil, nil
		defer files[i].Close()
	}
	var out atOnce
	var mu sync.Mutex
	var took []time.Duration
	var ready, done sync.WaitGroup
	begin := make(chan struct{})
	ready.Add(n)
	done.Add(n)
	var from time.Time
	for i, f := range files {
		go func() {
			defer done.Done()
			ready.Done()
			<-begin
			start := time.Now()
			got := make([]byte, projectFileSize)
			var r *nfslib.ResidentRead
			var err error
			if ask := f.ServerQuestion(0, 40960); ask != nil {
				err = ask()
			}
			if err == nil {
				r, err = f.PrepareResidentRead(0, 40960)
			}
			if err == nil && r != nil {
				copy(got, r.Data)
				err = r.Check()
			} else if err == nil {
				var at int
				at, err = f.ReadAt(got, 0)
				if errors.Is(err, io.EOF) && at == len(got) {
					err = nil
				}
			}
			mu.Lock()
			defer mu.Unlock()
			took = append(took, time.Since(start))
			switch {
			case errors.Is(err, syscall.EAGAIN):
				out.later++
			case err != nil:
				out.wrong++
				t.Logf("%s: %v", projectFile(i), err)
			case bytes.Equal(got, bytes.Repeat([]byte{'F'}, len(got))):
				out.mount++
			case !bytes.Equal(got, projectBytes(i)):
				out.wrong++
				t.Errorf("%s: bytes of another file", projectFile(i))
			}
		}()
	}
	ready.Wait()
	from = time.Now()
	close(begin)
	done.Wait()
	out.all = time.Since(from)
	slices.Sort(took)
	out.median = took[len(took)/2]
	return out
}

func TestManyCachedFilesAtOnce(t *testing.T) {
	counts := []int{64, 500}
	if raceEnabled {
		// Still >2x metadata.MaxPathProofs (64) to exercise multi-trip batching
		// without starving 500 goroutines past the 500 ms LAN silence limit under -race.
		counts = []int{64, 160}
	}
	for _, oneWay := range []time.Duration{0, 100 * time.Millisecond} {
		for _, n := range counts {
			t.Run(fmt.Sprintf("%d files, %s", n, 2*oneWay), func(t *testing.T) {
				far := newFarRedis(t, startBoundRedis(t))
				x := newBoundCacheFixtureWithRedis(t, far.url)
				addProject(t, x, n)
				// The app has talked to its server: a connection is there. A new one
				// costs a far Mac four more round trips.
				warm := make([]byte, 4096)
				if _, err := openBoundCacheFile(t, x).ReadAt(warm, 0); err != nil {
					t.Fatal(err)
				}
				asked := countProofs(x.jfs.handler.cacheBinding.Load())
				far.oneWay.Store(int64(oneWay))
				if oneWay > 0 {
					slow := netprofile.ClassSlow
					netprofile.Default().ForceClass(&slow)
					for range 20 {
						netprofile.Default().ObserveRTT(2 * oneWay)
					}
					t.Cleanup(func() { netprofile.Default().ForceClass(nil); netprofile.Default().ResetForTransportChange() })
				}
				trips := far.trips.Load()
				got := readAtOnce(t, x, n)
				t.Logf("RESULT %d files at %s: %d try later, %d from the mount, all after %s, median %s; %d questions for paths in %d trips, %d packets, %d connections", n, 2*oneWay,
					got.later, got.mount, got.all.Round(time.Millisecond), got.median.Round(time.Millisecond), asked.questions.Load(), asked.trips.Load(), far.trips.Load()-trips, far.opened.Load())
				if got.later != 0 || got.mount != 0 || got.wrong != 0 {
					t.Errorf("%d of %d got try later, %d were read from the mount, %d wrong", got.later, n, got.mount, got.wrong)
				}
			})
		}
	}
}
