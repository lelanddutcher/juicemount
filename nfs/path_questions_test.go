package nfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/gather"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A question on the way serves a second caller only with the very rows that the
// caller would find now.
func TestPathQuestionIsReusedOnlyWithTheSameRows(t *testing.T) {
	x := newBoundCacheFixture(t)
	b := x.jfs.handler.cacheBinding.Load()
	observed, err := x.paths.CaptureCachePathContext(context.Background(), "media/clip.mov")
	if err != nil {
		t.Fatal(err)
	}
	q := &pathQuestion{}
	if b.reusePathQuestion(q) != gather.AskAnew {
		t.Fatal("joined a question whose rows nobody has read yet")
	}
	q.State.observed.Store(&observed)
	if b.reusePathQuestion(q) != gather.Join {
		t.Fatal("the same rows did not join")
	}
	for i := range observed.Chain {
		other := observed
		other.Chain = append([]metadata.CachePathNode(nil), observed.Chain...)
		other.Chain[i].Token.Revision++
		q.State.observed.Store(&other)
		if b.reusePathQuestion(q) != gather.AskAnew {
			t.Fatalf("joined with another row of %s", other.Chain[i].Path)
		}
	}
}

// pathOnTheWay is the question for a file that the server has not answered yet.
func pathOnTheWay(b *cacheBinding, id metadata.CachedFileIdentity) *pathQuestion {
	return b.pathAsker.OnTheWay(func(k pathKey) bool { return k.current == id })
}

type projectAsk struct {
	x        *boundCacheFixture
	b        *cacheBinding
	selected metadata.CachePathBinding
	epoch    uint64
}

func newProjectAsk(t *testing.T, n int) *projectAsk {
	t.Helper()
	x := newBoundCacheFixture(t)
	addProject(t, x, n)
	b := x.jfs.handler.cacheBinding.Load()
	binding, _ := x.session.Reader().VolumeBinding()
	epoch, ready := b.session.RemoteObservation()
	if !ready {
		t.Fatal("no connection")
	}
	return &projectAsk{x, b, metadata.CachePathBinding{Digest: binding.Backend, FormatUUID: binding.UUID}, epoch}
}

func (p *projectAsk) identity(t *testing.T, i int) metadata.CachedFileIdentity {
	t.Helper()
	id, ok := p.x.store.LookupCachedFileIdentity(projectFile(i))
	if !ok {
		t.Fatalf("no row for %s", projectFile(i))
	}
	return id
}

// newFolderDate is what this Mac sees after a save beside the files.
func (p *projectAsk) newFolderDate(t *testing.T) {
	t.Helper()
	e := p.x.store.LookupByPath("project/peaks")
	fresh := metadata.MakeEntry(e.Path, true, e.Size, e.Mtime.Add(time.Second), e.Inode)
	fresh.MtimeNsecKnown = true
	if err := p.x.store.Insert(fresh); err != nil {
		t.Fatal(err)
	}
}

// all asks about the files 0 to n-1 in one round trip.
func (p *projectAsk) all(t *testing.T, n int) []error {
	t.Helper()
	questions := make([]*pathQuestion, n)
	for i := range questions {
		questions[i] = &pathQuestion{Key: pathKey{p.selected, p.identity(t, i), p.epoch}}
	}
	p.b.askPathsOf(p.selected, p.epoch, questions)
	errs := make([]error, n)
	for i, q := range questions {
		errs[i] = q.Err
	}
	return errs
}

// One round trip has the answers for many files. Each file is judged by its own.
func TestEachPathOfATripIsJudgedAlone(t *testing.T) {
	const n = 40
	changes := []struct {
		name  string
		want  error // nil: proven
		apply func(p *projectAsk, i int, id metadata.CachedFileIdentity)
	}{
		{"nothing", nil, func(*projectAsk, int, metadata.CachedFileIdentity) {}},
		{"a teammate renamed it", cache.ErrCacheMiss, func(p *projectAsk, i int, _ metadata.CachedFileIdentity) {
			p.x.rdb.HDel(context.Background(), "d9000002", strings.TrimPrefix(projectFile(i), "project/peaks/"))
		}},
		{"a teammate saved it again", cache.ErrCacheMiss, func(p *projectAsk, i int, id metadata.CachedFileIdentity) {
			raw, _ := p.x.rdb.Get(context.Background(), fmt.Sprintf("i%d", id.Inode)).Bytes()
			raw[30]++ // the seconds of its date
			p.x.rdb.Set(context.Background(), fmt.Sprintf("i%d", id.Inode), raw, 0)
		}},
		{"another file has its name", cache.ErrCacheMiss, func(p *projectAsk, i int, id metadata.CachedFileIdentity) {
			name := strings.TrimPrefix(projectFile(i), "project/peaks/")
			edge, _ := p.x.rdb.HGet(context.Background(), "d9000002", name).Bytes()
			edge[8] ^= 1
			p.x.rdb.HSet(context.Background(), "d9000002", name, edge)
		}},
	}
	p := newProjectAsk(t, n)
	for i, err := range p.all(t, n) {
		if err != nil {
			t.Fatalf("file %d: %v", i, err)
		}
	}
	for i := range n {
		changes[i%len(changes)].apply(p, i, p.identity(t, i))
	}
	p.newFolderDate(t) // now each path must be proven again; until then the old promise holds
	trips := countProofs(p.b)
	for i, err := range p.all(t, n) {
		c := changes[i%len(changes)]
		// A refused file loses the promise from before: a read offline would give its
		// old bytes.
		proven := p.x.paths.CachePathHolds(p.selected, p.identity(t, i))
		if !errors.Is(err, c.want) || proven != (c.want == nil) {
			t.Errorf("%s: %s: %v, proven %v", projectFile(i), c.name, err, proven)
		}
	}
	if trips.trips.Load() != 1 {
		t.Fatalf("%d trips", trips.trips.Load())
	}
}

// Answers that come in another order, or for another file, prove nothing.
func TestAnAnswerCountsOnlyForItsOwnFile(t *testing.T) {
	const n = 20
	p := newProjectAsk(t, n)
	ask := p.b.readProofs
	p.b.readProofs = func(ctx context.Context, uuid string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
		out, err := ask(ctx, uuid, q)
		out[3], out[4] = out[4], out[3]
		return out, err
	}
	for i, err := range p.all(t, n) {
		if swapped := i == 3 || i == 4; swapped != (err != nil) || swapped == p.x.paths.CachePathHolds(p.selected, p.identity(t, i)) {
			t.Errorf("file %d: %v", i, err)
		}
	}
	p = newProjectAsk(t, n)
	p.b.readProofs = func(ctx context.Context, uuid string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
		return make([]metadata.PathProofResult, len(q)-1), nil // fewer answers than questions
	}
	for i, err := range p.all(t, n) {
		if err == nil {
			t.Errorf("file %d is proven without an answer", i)
		}
	}
}

// What happens to one file, or to a folder above all, while the answers are on
// their way.
func TestAChangeWhileTheAnswersAreOnTheirWay(t *testing.T) {
	for _, tc := range []struct {
		name string
		do   func(t *testing.T, p *projectAsk)
		bad  func(i int) bool
	}{
		{"one file is replaced", func(t *testing.T, p *projectAsk) { replaceBoundCacheEntry(t, p.x, projectFile(5)) }, func(i int) bool { return i == 5 }},
		{"the folder is replaced", func(t *testing.T, p *projectAsk) { replaceBoundCacheEntry(t, p.x, "project") }, func(int) bool { return true }},
		{"the connection is another one", func(t *testing.T, p *projectAsk) {
			p.x.session.SetOnline(false)
			p.x.session.SetOnline(true)
		}, func(int) bool { return true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newProjectAsk(t, 12)
			ask := p.b.readProofs
			p.b.readProofs = func(ctx context.Context, uuid string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
				out, err := ask(ctx, uuid, q)
				tc.do(t, p)
				return out, err
			}
			ids := make([]metadata.CachedFileIdentity, 12)
			for i := range ids {
				ids[i] = p.identity(t, i)
			}
			for i, err := range p.all(t, 12) {
				if tc.bad(i) != errors.Is(err, syscall.EAGAIN) || !tc.bad(i) && err != nil {
					t.Errorf("file %d: %v", i, err)
				}
				if tc.bad(i) && p.x.paths.CachePathEligible(p.selected, ids[i]) {
					t.Errorf("file %d is proven", i)
				}
			}
		})
	}
}

// The connection breaks after the answers were judged: they are no proof any more.
func TestAConnectionThatBreaksBeforeTheRecord(t *testing.T) {
	p := newProjectAsk(t, 5)
	p.b.testBeforeRecord = func() {
		p.x.session.SetOnline(false)
		p.x.session.SetOnline(true)
	}
	for i, err := range p.all(t, 5) {
		if !errors.Is(err, syscall.EAGAIN) {
			t.Errorf("file %d: %v", i, err)
		}
	}
}

// Another volume under the same address ends all cached reads, not one.
func TestAnotherVolumeRefusesTheWholeTrip(t *testing.T) {
	p := newProjectAsk(t, 8)
	p.x.rdb.Set(context.Background(), "setting", `{"UUID":"another-volume","BlockSize":4096}`, 0)
	for i, err := range p.all(t, 8) {
		if !errors.Is(err, cache.ErrVolumeBinding) {
			t.Errorf("file %d: %v", i, err)
		}
	}
	if p.x.jfs.handler.cacheBackendError() == nil {
		t.Fatal("the backend is still trusted")
	}
}

// A stop waits for a round trip whose callers have all given up.
func TestStopWaitsForTheRoundTrip(t *testing.T) {
	p := newProjectAsk(t, 6)
	entered, release := make(chan struct{}, 9), make(chan struct{})
	p.b.readProof = func(context.Context, string, string, []uint64) (metadata.RedisPathProof, error) {
		entered <- struct{}{}
		<-release
		return metadata.RedisPathProof{}, errors.New("late")
	}
	p.b.readProofs = func(ctx context.Context, uuid string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
		_, err := p.b.readProof(ctx, uuid, "", nil)
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	for i := range 6 {
		id := p.identity(t, i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.b.qualifyPath(ctx, p.selected, id, p.epoch); err != syscall.EAGAIN {
				t.Errorf("a caller without time left: %v", err)
			}
		}()
	}
	<-entered
	wg.Wait()
	stopped := p.x.jfs.handler.beginBoundCacheStop()
	select {
	case <-stopped:
		t.Fatal("the stop did not wait")
	case <-time.After(50 * time.Millisecond):
	}
	if _, err := p.b.qualifyPath(context.Background(), p.selected, p.identity(t, 0), p.epoch); err != syscall.EAGAIN {
		t.Fatalf("a question after the stop: %v", err)
	}
	close(release)
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the stop never ended")
	}
}

// With a server that says nothing a READ ends as fast as before: after the time
// for one question, also with hundreds beside it.
func TestManyCachedFilesWithASilentServer(t *testing.T) {
	far := newFarRedis(t, startBoundRedis(t))
	x := newBoundCacheFixtureWithRedis(t, far.url)
	addProject(t, x, 300)
	far.mute.Store(true)
	got := readAtOnce(t, x, 300)
	if got.later != 300 || got.all > pathWait-100*time.Millisecond {
		t.Fatalf("%d of 300 told try later, all after %s", got.later, got.all)
	}
}

// READs of the same and of other files, a folder with a new date all the time, and
// files that are replaced: no READ ever gets bytes of another file or version.
func TestReadsAmongChanges(t *testing.T) {
	const n = 60
	p := newProjectAsk(t, n)
	end := time.Now().Add(2 * time.Second)
	var wg sync.WaitGroup
	var good, later atomic.Int64
	for range 24 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(end) {
				i := rand.IntN(n)
				id, ok := p.x.store.LookupCachedFileIdentity(projectFile(i))
				if !ok {
					continue
				}
				_, err := p.b.proveForRead(context.Background(), p.selected, id, p.epoch, 500*time.Millisecond)
				switch {
				case err == nil:
					good.Add(1)
				case errors.Is(err, syscall.EAGAIN) || errors.Is(err, cache.ErrCacheMiss):
					later.Add(1)
				default:
					t.Errorf("%v", err)
				}
			}
		}()
	}
	for time.Now().Before(end) {
		p.newFolderDate(t)
		time.Sleep(100 * time.Millisecond)
	}
	wg.Wait()
	if good.Load() < 20 {
		t.Fatalf("%d proven, %d not", good.Load(), later.Load())
	}
	select {
	case <-p.x.jfs.handler.beginBoundCacheStop():
	case <-time.After(5 * time.Second):
		t.Fatal("work was left behind")
	}
	t.Logf("%d proven, %d told try later or not proven", good.Load(), later.Load())
}

// The files are proven and their block lists are older than the limit. A server
// that says nothing costs a READ the time of one question for a list, as before,
// not of two: on a near link the READ's own time, on a far link the time of the
// connection (2 s).
func TestOldListsWithASilentServer(t *testing.T) {
	for _, tc := range []struct {
		name  string
		far   bool
		count uint32
		limit time.Duration
	}{
		{"near, inside the file", false, 4096, 750 * time.Millisecond},
		{"near, to its end", false, 40960, 750 * time.Millisecond},
		{"far, inside the file", true, 4096, 2500 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			far := newFarRedis(t, startBoundRedis(t))
			x := newBoundCacheFixtureWithRedis(t, far.url)
			addProject(t, x, 8)
			if got := readAtOnce(t, x, 8); got.later+got.mount+got.wrong != 0 {
				t.Fatalf("not read from the cache: %+v", got)
			}
			if tc.far {
				slow := netprofile.ClassSlow
				netprofile.Default().ForceClass(&slow)
				for range 20 {
					netprofile.Default().ObserveRTT(200 * time.Millisecond)
				}
				t.Cleanup(func() { netprofile.Default().ForceClass(nil); netprofile.Default().ResetForTransportChange() })
			}
			x.session.Reader().SetMappingMaxAge(30 * time.Millisecond)
			time.Sleep(60 * time.Millisecond)
			far.mute.Store(true)
			defer far.mute.Store(false)
			f, err := x.jfs.OpenFile(projectFile(3), os.O_RDONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			cf := f.(*cachedFile)
			cf.memBuf, cf.readahead = nil, nil
			defer cf.Close()
			began := time.Now()
			got := make([]byte, min(int(tc.count), projectFileSize))
			if ask := cf.ServerQuestion(0, tc.count); ask != nil {
				err = ask()
			}
			var r *nfslib.ResidentRead
			if err == nil {
				r, err = cf.PrepareResidentRead(0, tc.count)
			}
			if err == nil && r == nil {
				_, err = cf.ReadAt(got, 0)
			}
			took := time.Since(began)
			if err != nil && !errors.Is(err, io.EOF) || r != nil || got[0] != 'F' {
				t.Fatalf("not read from the mount: %v", err)
			}
			if took > tc.limit {
				t.Fatalf("the READ took %s, more than the time of one question", took.Round(time.Millisecond))
			}
		})
	}
}

// A READ that comes after the server has answered, while the answer is being
// recorded, asks the server itself: a teammate's save from the time between is
// found, and the READ does not get the bytes of the version before it.
func TestAnAnswerThatHasComeServesNoNewCaller(t *testing.T) {
	p := newProjectAsk(t, 3)
	id := p.identity(t, 1)
	asked := countProofs(p.b)
	recording, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	p.b.testBeforeRecord = func() {
		once.Do(func() {
			close(recording)
			<-release
		})
	}
	first := make(chan error, 1)
	go func() {
		_, err := p.b.proveForRead(context.Background(), p.selected, id, p.epoch, time.Second)
		first <- err
	}()
	<-recording
	// A teammate saves the file again.
	key := fmt.Sprintf("i%d", id.Inode)
	raw, _ := p.x.rdb.Get(context.Background(), key).Bytes()
	raw[30]++
	p.x.rdb.Set(context.Background(), key, raw, 0)
	_, err := p.b.proveForRead(context.Background(), p.selected, id, p.epoch, time.Second)
	if !errors.Is(err, cache.ErrCacheMiss) || asked.questions.Load() != 2 {
		t.Errorf("the READ that came after the save: %v, %d questions to the server", err, asked.questions.Load())
	}
	close(release)
	if err := <-first; err != nil {
		t.Errorf("the READ from before the save: %v", err)
	}
}
