package nfs

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// OwnedPinProvider admits only app-owned FUSE materialization. Arbitrary
// external cache fills have no provenance and cannot use this handoff.
type OwnedPinProvider struct {
	h            *JuiceMountHandler
	pins         *pin.Store
	mu           sync.RWMutex
	live         map[string]pinLiveAuthority
	moveMu       sync.Mutex
	moves        []pinSubtreeMoveEvent
	rescanNeeded bool
	suspectRoots map[string]struct{}
	moveNotify   chan struct{}
	reconcileMu  sync.Mutex
}

type pinWitness struct {
	Version  int
	Binding  cache.VolumeBinding
	Observed metadata.CachePathObservation
	Inode    uint64
	Size     int64
	MtimeNS  int64
	Digest   [sha256.Size]byte
}

type pinLiveAuthority struct {
	generation       string
	witness          pinWitness
	authorityDigest  [sha256.Size]byte
	identity         metadata.CachedFileIdentity
	writerGeneration uint64
	reader           *cache.Reader
	token            cache.ResidentToken
	blocks           string // digest of the file's block list, "" when unknown
}

type ownedPinJob struct {
	provider         *OwnedPinProvider
	b                *cacheBinding
	name             string
	entry            pin.Entry
	identity         metadata.CachedFileIdentity
	observed         metadata.CachePathObservation
	binding          cache.VolumeBinding
	writerGeneration uint64
	reader           *cache.Reader
	token            cache.ResidentToken
	tokenSet         bool
	blocks           string
	releaseOnce      sync.Once
	admission        *readAdmission
}

func NewOwnedPinProvider(h *JuiceMountHandler, pins *pin.Store) *OwnedPinProvider {
	p := &OwnedPinProvider{
		h:          h,
		pins:       pins,
		live:       make(map[string]pinLiveAuthority),
		moveNotify: make(chan struct{}, 1),
	}
	if h != nil {
		h.pinProvider.Store(p)
	}
	return p
}

func (p *OwnedPinProvider) DiscardReady(e pin.Entry) { p.Revoke(e.Path, e.Generation) }

// Revoke drops only the retired incarnation. It never touches the pin store
// and is safe after Store releases readyMu even when a pin mutation holds s.mu.
func (p *OwnedPinProvider) Revoke(path, generation string) {
	p.mu.Lock()
	delete(p.live, path+"\x00"+generation)
	p.mu.Unlock()
}

func (p *OwnedPinProvider) inMount(canonical string) (string, bool) {
	if p == nil || p.h == nil {
		return "", false
	}
	mp := p.h.mountPoint.Load()
	if mp == nil || *mp == "" {
		return "", false
	}
	prefix := strings.TrimRight(*mp, "/") + "/"
	if !strings.HasPrefix(canonical, prefix) {
		return "", false
	}
	name := strings.TrimPrefix(canonical, prefix)
	return name, name != "" && !strings.HasPrefix(name, "/")
}

func (p *OwnedPinProvider) writerSnapshot(name string) (uint64, bool) {
	p.h.activeWritersMu.Lock()
	defer p.h.activeWritersMu.Unlock()
	return p.h.activeWriterGen[name], p.h.activeWriters[name] == 0
}

func (p *OwnedPinProvider) noPendingWrites(name string, size int64) bool {
	if contiguous, written, writer, tracked := p.h.inPlaceHoles.routing(name); tracked && (writer || written > contiguous) {
		return false
	}
	p.h.writeSizeMu.Lock()
	high := p.h.writeSizes[name]
	p.h.writeSizeMu.Unlock()
	if high > size {
		return false
	}
	if spool := p.h.spool.Load(); spool != nil && spool.HasPending(name) {
		return false
	}
	return true
}

// errPinPathGone is what the pin list shows for a file that a teammate moved,
// renamed (or a folder above it) or deleted. ENOENT ends its retries after a few.
var errPinPathGone = fmt.Errorf("the file is not at this path any more (moved, renamed or deleted): %w: %w", syscall.ENOENT, pin.ErrAuthorityUnavailable)

// errPinUploadWaits is what the pin list shows for this Mac's own save that the
// server does not have yet.
var errPinUploadWaits = fmt.Errorf("the upload of this file is still waiting: %w", pin.ErrAuthorityUnavailable)

func (p *OwnedPinProvider) Capture(ctx context.Context, e pin.Entry) (pin.OwnedAuthorityJob, error) {
	name, ok := p.inMount(e.Path)
	if !ok || ctx.Err() != nil {
		return nil, pin.ErrAuthorityUnavailable
	}
	b := p.h.cacheBinding.Load()
	if b == nil || b.paths == nil || b.session == nil || b.workCtx.Err() != nil || p.h.cacheBackendError() != nil {
		return nil, pin.ErrAuthorityUnavailable
	}
	if !b.beginWork() {
		return nil, pin.ErrAuthorityUnavailable
	}
	j := &ownedPinJob{provider: p, b: b, name: name, entry: e}
	fail := func(err error) (pin.OwnedAuthorityJob, error) { j.Release(); return nil, err }
	admission, err := p.h.namespace.admitRead(name)
	if err != nil {
		return fail(err)
	}
	j.admission = admission
	identity, found := p.h.store.LookupCachedFileIdentity(name)
	if spool := p.h.spool.Load(); spool != nil && spool.HasPending(name) {
		return fail(errPinUploadWaits)
	}
	if !found {
		switch row := p.h.store.LookupByPath(name); {
		case row == nil:
			return fail(errPinPathGone)
		case row.LocalOnly:
			return fail(errPinUploadWaits)
		}
		return fail(pin.ErrAuthorityUnavailable) // for example a row without an exact date
	}
	if identity.Size != e.Size || p.h.namespace.servingError(name) != nil {
		return fail(pin.ErrAuthorityUnavailable)
	}
	if !p.noPendingWrites(name, identity.Size) {
		return fail(pin.ErrAuthorityUnavailable)
	}
	writerGen, noWriter := p.writerSnapshot(name)
	if !noWriter {
		return fail(pin.ErrAuthorityUnavailable)
	}
	binding, valid := b.session.SnapshotBinding()
	if !valid {
		return fail(pin.ErrAuthorityUnavailable)
	}
	observed, err := b.paths.CaptureCachePathContext(ctx, name)
	if err != nil {
		return fail(err)
	}
	p.recordRootInodeFromChain(e.PinRoot, observed.Chain)
	j.identity, j.observed, j.binding, j.writerGeneration = identity, observed, binding, writerGen
	return j, nil
}

func (j *ownedPinJob) Release() {
	j.releaseOnce.Do(func() {
		if j.admission != nil {
			j.admission.release()
		}
		j.b.endWork()
	})
}

func (j *ownedPinJob) Expected() pin.ExpectedFile {
	return pin.ExpectedFile{Inode: j.identity.Inode, Size: j.identity.Size, MtimeNS: j.identity.MtimeNS}
}

func (j *ownedPinJob) SourceCurrent() bool {
	p := j.provider
	if j.admission != nil && j.admission.check() != nil {
		return false
	}
	if j.b.workCtx.Err() != nil || p.h.namespace.servingError(j.name) != nil {
		return false
	}
	if !p.noPendingWrites(j.name, j.identity.Size) {
		return false
	}
	gen, clear := p.writerSnapshot(j.name)
	if !clear || gen != j.writerGeneration {
		return false
	}
	live, ok := p.h.store.LookupCachedFileIdentity(j.name)
	return ok && live == j.identity && j.b.paths.CachePathObservationCurrent(j.observed)
}

func (j *ownedPinJob) current() bool {
	p := j.provider
	if !j.SourceCurrent() || p.h.cacheBackendError() != nil {
		return false
	}
	live := j.identity
	selected := metadata.CachePathBinding{Digest: j.binding.Backend, FormatUUID: j.binding.UUID}
	if !j.b.paths.CachePathHolds(selected, live) {
		return false
	}
	binding, valid := j.b.session.SnapshotBinding()
	return valid && binding == j.binding && (j.reader == nil || j.reader == p.h.cacheReader.Load()) && (!j.tokenSet || j.token.Valid())
}

// The prefetcher persists Complete's error text as last_error. A stage names
// the first observed rejection without repeating authority probes for logging.
func pinCompleteFailure(stage string, cause error) error {
	return fmt.Errorf("pin authority %s: %w", stage, cause)
}

// pinProofWaits are the pauses between the tries of provePath.
var pinProofWaits = []time.Duration{50 * time.Millisecond, 150 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second}

// provePath asks the server whether the file that was read still is the file at
// this path. It returns the stage that refused, or "".
//
// A new row of this path between the question and the answer refuses the proof,
// also when only the date of a folder above the file is new. A refused pin waits
// at least 30 s for its next turn. So it asks again, but only while the file is
// the one that was read.
func (j *ownedPinJob) provePath(ctx context.Context, selected metadata.CachePathBinding) string {
	for try := 0; ; try++ {
		epoch, ready := j.b.session.RemoteObservation()
		if !ready {
			return "remote_observation"
		}
		proofCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		observed, err := j.b.qualifyPathOwned(proofCtx, selected, j.identity, epoch)
		cancel()
		if err == nil && metadata.SameCachePath(observed, j.observed) {
			return ""
		}
		if err == nil || try == len(pinProofWaits) || errors.Is(err, cache.ErrVolumeBinding) || !j.SourceCurrent() {
			return "path_qualification"
		}
		select {
		case <-ctx.Done():
			return "path_qualification"
		case <-time.After(pinProofWaits[try]):
		}
	}
}

func (j *ownedPinJob) Complete(ctx context.Context, digest [sha256.Size]byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, pinCompleteFailure("context_entry", err)
	}
	if !j.provider.h.cacheReaderServeReady(j.binding) {
		return nil, pinCompleteFailure("reader_binding", pin.ErrAuthorityUnavailable)
	}
	selected := metadata.CachePathBinding{Digest: j.binding.Backend, FormatUUID: j.binding.UUID}
	if !j.b.paths.CachePathEligible(selected, j.identity) {
		if stage := j.provePath(ctx, selected); stage != "" {
			return nil, pinCompleteFailure(stage, pin.ErrAuthorityUnavailable)
		}
	}
	if !j.current() {
		return nil, pinCompleteFailure("current_before_mapping", pin.ErrAuthorityUnavailable)
	}
	r := j.b.session.Reader()
	if r == nil || r != j.provider.h.cacheReader.Load() {
		return nil, pinCompleteFailure("reader_selected", pin.ErrAuthorityUnavailable)
	}
	j.reader = r
	last := int64(0)
	if j.identity.Size > 0 {
		last = (j.identity.Size - 1) / cache.ChunkSize
	}
	for chunk := int64(0); chunk <= last; chunk++ {
		if ctx.Err() != nil || !j.current() {
			return nil, pinCompleteFailure("current_during_mapping", pin.ErrAuthorityUnavailable)
		}
		mappingCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := r.PrepareChunkMapping(mappingCtx, j.identity.Inode, chunk)
		cancel()
		if err != nil {
			return nil, pinCompleteFailure("mapping_prepare", err)
		}
	}
	expected := cache.ResidentAttr{Size: j.identity.Size, MtimeNS: j.identity.MtimeNS, Valid: true}
	token, err := r.ResidentEOF(j.identity.Inode, expected)
	if err != nil || !token.Valid() {
		return nil, pinCompleteFailure("resident_eof", pin.ErrAuthorityUnavailable)
	}
	j.token = token
	j.tokenSet = true
	image, err := r.FlushResidentImage(ctx, j.identity.Inode, expected, digest)
	if err != nil {
		if errors.Is(err, cache.ErrResidentDigest) {
			return nil, pinCompleteFailure("resident_bytes", pinCompleteFailure("bytes_digest", pin.ErrAuthorityUnavailable))
		}
		return nil, pinCompleteFailure("resident_flush", errors.Join(pin.ErrAuthorityUnavailable, err))
	}
	j.blocks = image.Digest
	if !j.current() {
		return nil, pinCompleteFailure("current_after_flush", pin.ErrAuthorityUnavailable)
	}
	w := pinWitness{Version: 1, Binding: j.binding, Observed: j.observed, Inode: j.identity.Inode, Size: j.identity.Size, MtimeNS: j.identity.MtimeNS, Digest: digest}
	authority, err := json.Marshal(w)
	if err != nil {
		return nil, pinCompleteFailure("witness_encode", err)
	}
	return authority, nil
}

func verifyOwnedPinBytes(ctx context.Context, r *cache.Reader, id metadata.CachedFileIdentity, want [sha256.Size]byte, baseline cache.ResidentToken) error {
	expected := cache.ResidentAttr{Size: id.Size, MtimeNS: id.MtimeNS, Valid: true}
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for off := int64(0); off < id.Size; {
		if err := ctx.Err(); err != nil {
			return pinCompleteFailure("bytes_context", err)
		}
		if !baseline.Valid() {
			return pinCompleteFailure("bytes_baseline_token", pin.ErrAuthorityUnavailable)
		}
		n := int(min(int64(len(buf)), id.Size-off))
		token, err := r.ReadResidentRange(id.Inode, off, buf[:n], expected)
		if err != nil || !token.Valid() {
			return pinCompleteFailure("bytes_range", pin.ErrAuthorityUnavailable)
		}
		_, _ = h.Write(buf[:n])
		off += int64(n)
	}
	eof, err := r.ResidentEOF(id.Inode, expected)
	if err != nil || !eof.Valid() || !baseline.Valid() {
		return pinCompleteFailure("bytes_eof", pin.ErrAuthorityUnavailable)
	}
	var got [sha256.Size]byte
	copy(got[:], h.Sum(nil))
	if got != want {
		return pinCompleteFailure("bytes_digest", pin.ErrAuthorityUnavailable)
	}
	return nil
}

func (h *JuiceMountHandler) cacheReaderServeReady(binding cache.VolumeBinding) bool {
	r := h.cacheReader.Load()
	if r == nil {
		return false
	}
	selected, ok := r.VolumeBinding()
	return ok && selected == binding
}

func (j *ownedPinJob) Finalize(ctx context.Context, e pin.Entry) (bool, error) {
	if ctx.Err() != nil || !j.current() {
		return false, nil
	}
	var witness pinWitness
	if json.Unmarshal(e.Authority, &witness) != nil || witness.Version != 1 || witness.Binding != j.binding || witness.Inode != j.identity.Inode {
		return false, nil
	}
	p := j.provider
	p.mu.Lock()
	p.live[e.Path+"\x00"+e.Generation] = pinLiveAuthority{generation: e.Generation, witness: witness, authorityDigest: sha256.Sum256(e.Authority), identity: j.identity, writerGeneration: j.writerGeneration, reader: j.reader, token: j.token, blocks: j.blocks}
	p.mu.Unlock()
	admitted, err := p.pins.AdmitReady(e)
	if err != nil || !admitted || !j.current() {
		p.pins.RevokeReadyIfGeneration(e.Path, e.Generation)
		p.mu.Lock()
		delete(p.live, e.Path+"\x00"+e.Generation)
		p.mu.Unlock()
		return false, err
	}
	p.recordRootInodeFromChain(e.PinRoot, j.observed.Chain)
	return true, nil
}

func (p *OwnedPinProvider) Current(e pin.Entry) bool {
	live, ok := p.authority(e)
	return ok && p.holds(e, live)
}

func (p *OwnedPinProvider) authority(e pin.Entry) (pinLiveAuthority, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	live, ok := p.live[e.Path+"\x00"+e.Generation]
	return live, ok && live.generation == e.Generation && sha256.Sum256(e.Authority) == live.authorityDigest
}

// holds reports that the authority still counts. RAM only.
func (p *OwnedPinProvider) holds(e pin.Entry, live pinLiveAuthority) bool {
	return p.unchanged(e, live) && p.h.cacheBinding.Load().paths.CachePathHolds(live.pathBinding(), live.identity)
}

func (l pinLiveAuthority) pathBinding() metadata.CachePathBinding {
	return metadata.CachePathBinding{Digest: l.witness.Binding.Backend, FormatUUID: l.witness.Binding.UUID}
}

// unchanged is holds without the record of the path.
func (p *OwnedPinProvider) unchanged(e pin.Entry, live pinLiveAuthority) bool {
	return p.settled(e, live) && p.sameFile(live)
}

// settled reports that nothing of this Mac's own is under way with the file, and
// that the volume and its cache are the ones of the authority.
func (p *OwnedPinProvider) settled(e pin.Entry, live pinLiveAuthority) bool {
	name, good := p.inMount(e.Path)
	if !good || live.reader != p.h.cacheReader.Load() || p.h.cacheBackendError() != nil || p.h.namespace.servingError(name) != nil {
		return false
	}
	if _, clear := p.writerSnapshot(name); !clear || !p.noPendingWrites(name, live.identity.Size) {
		return false
	}
	b := p.h.cacheBinding.Load()
	if b == nil || b.workCtx.Err() != nil {
		return false
	}
	binding, valid := b.session.SnapshotBinding()
	return valid && binding == live.witness.Binding
}

// sameFile is sameRow, and nothing has dropped the file's list of blocks.
func (p *OwnedPinProvider) sameFile(live pinLiveAuthority) bool {
	return live.token.Valid() && p.sameRow(live)
}

// sameRow reports that the mirror has the same row of the file in the same
// folders, and that nobody has written the file here.
func (p *OwnedPinProvider) sameRow(live pinLiveAuthority) bool {
	name := live.identity.Path
	gen, _ := p.writerSnapshot(name)
	id, found := p.h.store.LookupCachedFileIdentity(name)
	return found && id == live.identity && gen == live.writerGeneration &&
		p.h.cacheBinding.Load().paths.CachePathObservationCurrent(live.witness.Observed)
}

// ValidateReady gives a pin that was ready at the last start its authority back,
// from this disk alone. It reads the whole file, so everything else comes first.
func (p *OwnedPinProvider) ValidateReady(ctx context.Context, e pin.Entry) bool {
	if len(e.Authority) == 0 || ctx.Err() != nil {
		return false
	}
	var w pinWitness
	if json.Unmarshal(e.Authority, &w) != nil || w.Version != 1 || w.Size != e.Size || w.Inode == 0 {
		return false
	}
	name, ok := p.inMount(e.Path)
	if !ok {
		return false
	}
	b := p.h.cacheBinding.Load()
	if b == nil || b.paths == nil || b.session == nil || b.workCtx.Err() != nil {
		return false
	}
	id, found := p.h.store.LookupCachedFileIdentity(name)
	if !found || id.Inode != w.Inode || id.Size != w.Size || id.MtimeNS != w.MtimeNS {
		return false
	}
	// The rows in RAM are the ones on the disk; holds compares them.
	if _, err := b.paths.CaptureCachePathContext(ctx, name); err != nil {
		return false
	}
	gen, clear := p.writerSnapshot(name)
	r := b.session.Reader()
	if !clear || r == nil {
		return false
	}
	token, err := r.ResidentEOF(id.Inode, cache.ResidentAttr{Size: id.Size, MtimeNS: id.MtimeNS, Valid: true})
	if err != nil {
		return false
	}
	live := pinLiveAuthority{generation: e.Generation, witness: w, authorityDigest: sha256.Sum256(e.Authority), identity: id, writerGeneration: gen, reader: r, token: token}
	if image, err := r.ExportContentGraph(id.Inode, cache.ResidentAttr{Size: id.Size, MtimeNS: id.MtimeNS, Valid: true}); err == nil {
		live.blocks = image.Digest
	}
	if !p.holds(e, live) || verifyOwnedPinBytes(ctx, r, id, w.Digest, token) != nil {
		return false
	}
	p.mu.Lock()
	p.live[e.Path+"\x00"+e.Generation] = live
	p.mu.Unlock()
	if !p.Current(e) {
		p.DiscardReady(e)
		return false
	}
	p.recordRootInodeFromChain(e.PinRoot, w.Observed.Chain)
	return true
}

var _ pin.OwnedAuthorityProvider = (*OwnedPinProvider)(nil)
var _ pin.OwnedAuthorityJob = (*ownedPinJob)(nil)
