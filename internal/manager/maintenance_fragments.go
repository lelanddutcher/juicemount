package manager

// Read-only estimate of what a Compact sweep (juicefs gc --compact) would
// repack. juicefs visits every chunk whose slice list holds 2 or more slices
// (pkg/meta/redis.go scanAllChunks: cnt > 1), then skips leading slices that
// are already big (pkg/meta/slice.go skipSome: at least 1 MiB and at least a
// fifth of what follows, and not overwritten later) and repacks the rest
// when 2 or more remain. The estimate applies the same rule to the raw slice
// list; it ignores the finer overlap checks of skipSome, so it can differ
// slightly for files edited in place. It reads the metadata only (SCAN
// c*_*, LLEN, LRANGE, as principal bg, which the sweep itself uses) and
// writes nothing.
//
// The bytes are the repacked ranges: what a Mac away from the NAS would
// download again, once, after the sweep, if it had those parts cached or
// pinned.

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/redis/go-redis/v9"
)

// compactEstimate is the API shape of GET /api/maintenance/compact-meta/estimate.
type compactEstimate struct {
	ChunksScanned    int64 `json:"chunks_scanned"`
	ChunksMultiSlice int64 `json:"chunks_multi_slice"` // slice count >= 2: the sweep looks at these
	ChunksRepack     int64 `json:"chunks_repack"`      // ... and repacks these
	SlicesRepack     int64 `json:"slices_repack"`      // slices it merges
	BytesRepack      int64 `json:"bytes_repack"`       // repacked ranges: the most a remote Mac re-downloads
	FilesRepack      int64 `json:"files_repack"`       // distinct files with one or more repacked chunks
	// Buckets of repacked chunks by slice count: "2-4", "5-19", "20-98", "99+".
	Buckets   map[string]int64 `json:"buckets"`
	ElapsedMS int64            `json:"elapsed_ms"`
}

const sliceRecordBytes = 24 // pos u32, id u64, size u32, off u32, len u32 (pkg/meta/slice.go)

func sliceBucket(n int64) string {
	switch {
	case n >= 99:
		return "99+"
	case n >= 20:
		return "20-98"
	case n >= 5:
		return "5-19"
	default:
		return "2-4"
	}
}

type sliceSpan struct{ pos, len int64 }

func decodeSlices(vals []string) []sliceSpan {
	out := make([]sliceSpan, 0, len(vals))
	for _, v := range vals {
		if len(v) != sliceRecordBytes {
			continue
		}
		b := []byte(v)
		out = append(out, sliceSpan{
			pos: int64(binary.BigEndian.Uint32(b[0:4])),
			len: int64(binary.BigEndian.Uint32(b[20:24])),
		})
	}
	return out
}

// extent is the range from the first byte to the last byte the slices cover.
func extent(ss []sliceSpan) (start, size int64) {
	if len(ss) == 0 {
		return 0, 0
	}
	start, end := ss[0].pos, ss[0].pos+ss[0].len
	for _, s := range ss[1:] {
		start = min(start, s.pos)
		end = max(end, s.pos+s.len)
	}
	return start, end - start
}

// repackPlan applies juicefs's skipSome rule (see the file comment) and
// returns how many slices the sweep merges and the size of the merged range;
// (0, 0) when it leaves the chunk alone.
func repackPlan(ss []sliceSpan) (slices int, size int64) {
	skipped := 0
	for skipped < len(ss) {
		rest := ss[skipped:]
		first := rest[0]
		_, sz := extent(rest)
		if first.len < 1<<20 || first.len*5 < sz || sz == 0 {
			break
		}
		overwritten := false
		for _, s := range rest[1:] {
			if s.pos < first.pos+first.len && first.pos < s.pos+s.len {
				overwritten = true
				break
			}
		}
		if overwritten {
			break
		}
		skipped++
	}
	rest := ss[skipped:]
	if len(rest) < 2 {
		return 0, 0
	}
	_, size = extent(rest)
	return len(rest), size
}

// estimateCompaction scans the volume's chunk keys. Read-only.
func estimateCompaction(ctx context.Context, rdb redis.UniversalClient) (compactEstimate, error) {
	start := time.Now()
	est := compactEstimate{Buckets: map[string]int64{"2-4": 0, "5-19": 0, "20-98": 0, "99+": 0}}
	files := make(map[uint64]struct{})
	var cursor uint64
	for {
		keys, next, err := rdb.Scan(ctx, cursor, "c*_*", 1000).Result()
		if err != nil {
			return est, fmt.Errorf("scan chunks: %w", err)
		}
		var inodes []uint64
		var chunkKeys []string
		for _, k := range keys {
			var ino uint64
			var indx uint32
			if n, err := fmt.Sscanf(k, "c%d_%d", &ino, &indx); err == nil && n == 2 {
				chunkKeys = append(chunkKeys, k)
				inodes = append(inodes, ino)
			}
		}
		if len(chunkKeys) > 0 {
			p := rdb.Pipeline()
			lens := make([]*redis.IntCmd, len(chunkKeys))
			for i, k := range chunkKeys {
				lens[i] = p.LLen(ctx, k)
			}
			if _, err := p.Exec(ctx); err != nil {
				return est, fmt.Errorf("count slices: %w", err)
			}
			p = rdb.Pipeline()
			var ranges []*redis.StringSliceCmd
			var rangeIno []uint64
			for i, c := range lens {
				est.ChunksScanned++
				if c.Val() < 2 {
					continue
				}
				est.ChunksMultiSlice++
				ranges = append(ranges, p.LRange(ctx, chunkKeys[i], 0, -1))
				rangeIno = append(rangeIno, inodes[i])
			}
			if len(ranges) > 0 {
				if _, err := p.Exec(ctx); err != nil {
					return est, fmt.Errorf("read slices: %w", err)
				}
				for i, r := range ranges {
					n, size := repackPlan(decodeSlices(r.Val()))
					if n == 0 {
						continue
					}
					est.ChunksRepack++
					est.SlicesRepack += int64(n)
					est.BytesRepack += size
					est.Buckets[sliceBucket(int64(n))]++
					files[rangeIno[i]] = struct{}{}
				}
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
		if err := ctx.Err(); err != nil {
			return est, err
		}
	}
	est.FilesRepack = int64(len(files))
	est.ElapsedMS = time.Since(start).Milliseconds()
	return est, nil
}

// bgRedisOptions: the sweep's own connection (principal bg, password from
// the env the juicefs subprocesses get).
func (mm *MaintenanceManager) bgRedisOptions() (*redis.Options, error) {
	opts, err := redisurl.Parse(mm.metaURL)
	if err != nil {
		return nil, err
	}
	for _, e := range mm.metaEnv {
		if v, ok := strings.CutPrefix(e, "META_PASSWORD="); ok {
			opts.Password = v
		}
	}
	opts.Protocol = 2
	opts.DisableIdentity = true
	opts.MaxRetries = 0
	opts.PoolSize = 2
	opts.DialTimeout = 5 * time.Second
	opts.ReadTimeout = 30 * time.Second
	opts.WriteTimeout = 30 * time.Second
	return opts, nil
}

// compactEstimateTTL is how long a finished estimate answers repeat requests.
const (
	compactEstimateTTL = 5 * time.Minute
	compactEstimateCap = 30 * time.Minute // one scan's limit, whoever waits
)

// estimateRunner makes the estimate cheap to ask for: at most one scan runs
// at a time (a second request joins it), and a successful result answers
// every request for compactEstimateTTL. The zero value is ready to use.
// The scan runs on its own context, so one caller that leaves does not stop
// it; the last caller to leave does.
type estimateRunner struct {
	mu           sync.Mutex
	cached       *compactEstimate
	cachedAt     time.Time
	flight       *estimateFlight
	scanOverride func(context.Context) (compactEstimate, error) // tests
	now          func() time.Time                               // tests
}

type estimateFlight struct {
	done    chan struct{}
	waiters int
	cancel  context.CancelFunc
	est     compactEstimate
	at      time.Time
	err     error
}

// get returns an estimate, whether it came from the cache, and when it was
// made. refresh skips the cache, but never starts a second scan: while one
// runs, the caller joins it. A failed scan is returned to every waiter and
// is not cached. A caller whose ctx ends returns at once with ctx.Err().
func (e *estimateRunner) get(ctx context.Context, refresh bool, scan func(context.Context) (compactEstimate, error)) (compactEstimate, time.Time, bool, error) {
	now := time.Now
	if e.now != nil {
		now = e.now
	}
	if err := ctx.Err(); err != nil { // already gone: start nothing
		return compactEstimate{}, time.Time{}, false, err
	}
	e.mu.Lock()
	f := e.flight
	if f == nil {
		if e.cached != nil && !refresh && now().Sub(e.cachedAt) < compactEstimateTTL {
			est, at := *e.cached, e.cachedAt
			e.mu.Unlock()
			return est, at, true, nil
		}
		scanCtx, cancel := context.WithTimeout(context.Background(), compactEstimateCap)
		f = &estimateFlight{done: make(chan struct{}), cancel: cancel}
		e.flight = f
		go func() {
			defer cancel()
			est, err := scan(scanCtx)
			e.mu.Lock()
			f.est, f.err, f.at = est, err, now()
			// Only the current scan may write the cache. One that every
			// waiter left was detached (and cancelled): its result, even a
			// clean one, must not replace a newer scan's.
			if e.flight == f {
				if err == nil && scanCtx.Err() == nil {
					e.cached, e.cachedAt = &est, f.at
				}
				e.flight = nil
			}
			e.mu.Unlock()
			close(f.done)
		}()
	}
	f.waiters++
	e.mu.Unlock()
	select {
	case <-f.done:
		return f.est, f.at, false, f.err
	case <-ctx.Done():
		e.mu.Lock()
		if f.waiters--; f.waiters == 0 {
			f.cancel()
			if e.flight == f { // the next request starts a fresh scan
				e.flight = nil
			}
		}
		e.mu.Unlock()
		return compactEstimate{}, time.Time{}, false, ctx.Err()
	}
}

// compactEstimateReply is the estimate plus where it came from (additive).
type compactEstimateReply struct {
	compactEstimate
	Cached   bool   `json:"cached"`
	CachedAt string `json:"cached_at"` // when the estimate was made
}

// handleCompactEstimate is GET /api/maintenance/compact-meta/estimate: how
// many chunks, files and bytes the next Compact sweep would repack. Scans
// the whole chunk keyspace; on a big volume it takes a while (30 min cap),
// so concurrent requests share one scan and a result is reused for 5
// minutes. ?refresh=1 asks for a new scan (it joins one already running).
func (a *API) handleCompactEstimate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET", http.StatusMethodNotAllowed)
		return
	}
	if a.maintenance == nil || a.maintenance.metaURL == "" {
		http.Error(w, "estimate requires metaURL", http.StatusNotImplemented)
		return
	}
	scan := a.compactEst.scanOverride
	if scan == nil {
		opts, err := a.maintenance.bgRedisOptions()
		if err != nil {
			http.Error(w, "metadata URL: "+err.Error(), http.StatusInternalServerError)
			return
		}
		scan = func(ctx context.Context) (compactEstimate, error) {
			rdb := redis.NewClient(opts)
			defer rdb.Close()
			return estimateCompaction(ctx, rdb)
		}
	}
	est, at, cached, err := a.compactEst.get(r.Context(), r.URL.Query().Get("refresh") == "1", scan)
	if err != nil {
		if r.Context().Err() != nil {
			return // the client left
		}
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	writeJSON(w, http.StatusOK, compactEstimateReply{est, cached, at.UTC().Format(time.RFC3339)})
}
