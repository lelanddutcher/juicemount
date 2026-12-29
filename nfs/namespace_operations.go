package nfs

import (
	"errors"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// namespaceCoordinator owns names until the backing mutation and mirror
// publication have both finished. RPC timeout does not cancel a filesystem
// syscall, so ownership belongs to the worker, never the waiting RPC.
// Its mutex is only used for admission/retirement, before all store/spool locks.
type namespaceCoordinator struct {
	mu       sync.Mutex
	active   map[*namespaceOperation][]string
	reads    map[string]*readEpoch
	stopping bool
	changed  chan struct{}
	quit     chan struct{} // closed by stop; ends the settle loops
	// settle makes the mirror agree with the volume at names whose operation
	// ended failed (namespace_settle.go). nil: such names stay held.
	settle func(names []string) error
	// away reports that nobody can ask the server now, because the engine helper is
	// not there. nil: with a mount that cannot be.
	away  func() bool
	turns *continuationGate // of the WRITEs in place; nil: no request waits (write_turn.go)
	work  *ownWork          // counts the operations that are under way (fresh_folder.go); nil: nobody asks
	// linkBack is when the app was last offline; nil: pin.OfflineEnded. Guarded by mu.
	linkBack func() time.Time
	// Tests install immutable phase barriers before starting any operations.
	phase func(string, string)
}

type readEpoch struct {
	generation uint64
	refs       int
}

type readAdmission struct {
	owner      *namespaceCoordinator
	name       string
	epoch      *readEpoch
	generation uint64
}

func cleanNamespaceName(name string) string {
	name = path.Clean("/" + name)[1:]
	if name == "" {
		return "."
	}
	return name
}

func (c *namespaceCoordinator) readErrorLocked(name string, allActive bool) error {
	active, shown, later := false, !allActive, false
	for op, names := range c.active {
		if !allActive && !op.failed && !op.blocksReads {
			continue
		}
		for _, held := range names {
			if op.failed && op.tryLaterLocked() {
				if namespaceCovers(name, held, op.shallow) {
					later = true
				}
				continue
			}
			if op.failed {
				// A failed operation leaves only its own names (and what lies
				// beneath them) in doubt. Its ancestors are not: answering EIO
				// for them made one failed save of w/a/b.prproj fail every
				// GETATTR of the volume root, and the Mac then reports the
				// whole volume dead (laptop B1, 2026-11-14).
				if namespaceCovers(name, held, op.shallow) {
					return syscall.EIO
				}
				continue
			}
			if !allActive {
				// Serving (GETATTR, LOOKUP, open) while a content mutation
				// blocks reads: the same scope. An in-place WRITE of
				// w/a/b.prproj does not change w or w/a, and refusing them
				// made LOOKUP answer NOENT for every folder above the file
				// for the 4–9 s an abroad save takes (StatCacheOnly).
				if namespaceCovers(name, held, op.shallow) {
					active, shown = true, shown && op.keepsSize
				}
				continue
			}
			if namespaceConflict(name, false, held, op.shallow) {
				active = true
			}
		}
	}
	if (active || later) && !allActive {
		metrics.Default().IncAdmissionRefusal(metrics.AdmissionNamespaceServingBlocked)
	}
	switch {
	case later:
		return busyNamespace{msg: "nfs: waiting to settle " + name} // not busyName: the server can be away for long
	case active:
		return c.busy(name, shown)
	}
	return nil
}

// admitRead records only live readers. Namespace admission invalidates every
// overlapping ticket, including a read waiting on QoS or a later subread.
func (c *namespaceCoordinator) admitRead(name string) (*readAdmission, error) {
	name = cleanNamespaceName(name)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.readErrorLocked(name, true); err != nil {
		return nil, err
	}
	if c.reads == nil {
		c.reads = make(map[string]*readEpoch)
	}
	e := c.reads[name]
	if e == nil {
		e = &readEpoch{}
		c.reads[name] = e
	}
	e.refs++
	return &readAdmission{owner: c, name: name, epoch: e, generation: e.generation}, nil
}

func (r *readAdmission) checkLocked() error {
	if err := r.owner.readErrorLocked(r.name, true); err != nil {
		return err
	}
	if r.epoch.generation != r.generation {
		return r.owner.busy(r.name, false)
	}
	return nil
}

func (r *readAdmission) check() error {
	r.owner.mu.Lock()
	defer r.owner.mu.Unlock()
	return r.checkLocked()
}

func (r *readAdmission) release() {
	r.owner.mu.Lock()
	defer r.owner.mu.Unlock()
	r.epoch.refs--
	if r.epoch.refs == 0 {
		delete(r.owner.reads, r.name)
	}
}

func (r *readAdmission) finishBytes(p []byte, n *int, err *error) {
	if refusal := r.check(); refusal != nil {
		clear(p)
		*n, *err = 0, refusal
	}
	r.release()
}

type namespaceOperation struct {
	owner    *namespaceCoordinator
	mutated  bool
	cut      bool // a truncate changed the file; stays set when the change is settled
	poison   bool
	failed   bool      // guarded by owner.mu
	counted  bool      // guarded by owner.mu; owner.work counts it as under way
	settling bool      // guarded by owner.mu; a settle loop works on the names
	failedAt time.Time // the first time: the drainer can fail to settle it, and try again
	// noHelper: the engine helper was not there when it failed, or later. backAt is
	// when a caller first saw the next one (graceLeftLocked). Guarded by owner.mu.
	noHelper bool
	backAt   time.Time
	// what names the operation in the log.
	what string
	// inPlaceWrite marks an active in-place WRITE or truncate so a concurrent
	// metadata operation (e.g. RENAME) can wait briefly for the write to finish
	// rather than bouncing the client with JUKEBOX immediately. drainOp marks a
	// spool drain admission, which may briefly overlap another name of the same
	// rename while an in-place write is finishing. Guarded by owner.mu.
	inPlaceWrite bool
	drainOp      bool
	// step is what the worker does now, for the log of a call that takes too long.
	step atomic.Pointer[string]
	// settle, set by the worker, replaces the coordinator's settle for this
	// operation.
	settle      func() error
	blocksReads bool // guarded by owner.mu
	keepsSize   bool // guarded by owner.mu; a WRITE inside the file (write_turn.go)
	// settles marks a failed in-place write that the drainer may take over
	// (reclaim) and settle from the server's file.
	settles bool // guarded by owner.mu
	// shallow owns only its names and their ancestors, not what lies beneath
	// them. The drainer creates a spooled folder on the volume this way, so
	// creating, reading or removing entries inside the folder (all local while
	// it is pending) is not refused with JUKEBOX for the server round trip.
	// Set at admission; never changes.
	shallow bool
	// completed, set by a successful work function, runs only when the RPC
	// already returned JUKEBOX, while the names are still owned. It lets the
	// operation remember the outcome for the client's resend.
	completed func()
	// inDoubtWait is true while work(op) waits inside askAgainOn for
	// liveness.InDoubt() to settle; extended signals runNamespaceOperationUntil
	// to grant a fresh nameChangeTimeout() once doubt ends.
	inDoubtWait atomic.Bool
	extended    chan struct{}
}

func (op *namespaceOperation) beginDoubtWait() {
	if op != nil {
		op.inDoubtWait.Store(true)
	}
}

func (op *namespaceOperation) endDoubtWait() {
	if op == nil {
		return
	}
	op.inDoubtWait.Store(false)
	if op.extended != nil {
		select {
		case op.extended <- struct{}{}:
		default:
		}
	}
}

func (op *namespaceOperation) blockReads() { op.blockReadsOf(false) }

func (op *namespaceOperation) blockReadsOf(keepsSize bool) {
	op.owner.mu.Lock()
	op.blocksReads, op.keepsSize = true, keepsSize
	op.owner.mu.Unlock()
}

func (c *namespaceCoordinator) servingError(name string) error {
	name = cleanNamespaceName(name)
	if err := closedToPrograms(name); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readErrorLocked(name, false)
}

// namespaceCovers reports whether a read of name touches what an operation
// holding held changes or left uncertain: held itself, or (unless the hold was
// shallow) a path beneath it. Never an ancestor of held.
func namespaceCovers(name, held string, shallow bool) bool {
	if name == held || held == "." {
		return true
	}
	return !shallow && strings.HasPrefix(name, held+"/")
}

// ownsForBackground reports whether a foreground operation that is live or
// being settled owns path: path is a name it holds, or lies beneath one (unless shallow).
// The metadata Store calls it under its writer lock before a background feed
// publishes path (metadata/foreground_owner.go). It takes only c.mu, which is
// never held while calling into the Store, so the lock order is Store → c.mu.
// While a failed operation is settled, the settle loop looks at the volume and
// writes what it saw; a teammate's newer event must not land between the two
// (metadata/owned_deferral.go keeps it for later). A failed operation that is
// not settled does not own: its names already answer EIO, and the background
// feeds then converge the mirror to the backend.
func (c *namespaceCoordinator) ownsForBackground(p string) bool {
	p = cleanNamespaceName(p)
	c.mu.Lock()
	defer c.mu.Unlock()
	for op, names := range c.active {
		if op.failed && !op.settling {
			continue
		}
		for _, held := range names {
			if namespaceCovers(p, held, op.shallow) {
				return true
			}
		}
	}
	return false
}

// listingError is servingError for a READDIR of dir. A listing carries each
// child's attributes, so it also fails while a failed operation holds a
// direct child of dir: that child's attributes are in doubt. GETATTR and
// LOOKUP of dir itself stay served (servingError).
func (c *namespaceCoordinator) listingError(dir string) error {
	dir = cleanNamespaceName(dir)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.readErrorLocked(dir, false); err != nil {
		return err
	}
	later := false
	for op, names := range c.active {
		if !op.failed {
			continue
		}
		for _, held := range names {
			if held != "." && path.Dir(held) == dir {
				if !op.tryLaterLocked() {
					return syscall.EIO
				}
				later = true
			}
		}
	}
	if later {
		return busyNamespace{msg: "nfs: waiting to settle " + dir}
	}
	return nil
}

func namespaceOverlap(a, b string) bool {
	return a == "." || b == "." || a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// namespaceShallowOverlap reports whether other conflicts with a shallow hold
// on held: other is held itself or one of its ancestors.
func namespaceShallowOverlap(other, held string) bool {
	return other == "." || other == held || strings.HasPrefix(held, other+"/")
}

func namespaceConflict(a string, aShallow bool, b string, bShallow bool) bool {
	switch {
	case aShallow == bShallow:
		return namespaceOverlap(a, b)
	case bShallow:
		return namespaceShallowOverlap(a, b)
	default:
		return namespaceShallowOverlap(b, a)
	}
}

func (c *namespaceCoordinator) begin(names []string) *namespaceOperation {
	return c.beginScoped(names, false, false, false)
}

// beginInPlaceWrite admits an in-place WRITE or truncate operation.
func (c *namespaceCoordinator) beginInPlaceWrite(names []string) *namespaceOperation {
	return c.beginScoped(names, false, true, false)
}

// beginDrain admits a spool drain upload operation.
func (c *namespaceCoordinator) beginDrain(names []string) *namespaceOperation {
	return c.beginScoped(names, false, false, true)
}

// onlyInPlaceWritesHold reports whether at least one conflicting active
// operation is an in-place write and every conflicting active operation is a
// non-failed in-place write or drain upload, along with the channel closed
// when active operations change.
func (c *namespaceCoordinator) onlyInPlaceWritesHold(names []string) (bool, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopping {
		return false, nil
	}
	clean := make([]string, len(names))
	for i, name := range names {
		clean[i] = cleanNamespaceName(name)
	}
	hasInPlace := false
	for op, held := range c.active {
		conflicts := false
		for _, n := range clean {
			for _, h := range held {
				if namespaceConflict(n, false, h, op.shallow) {
					conflicts = true
					break
				}
			}
			if conflicts {
				break
			}
		}
		if !conflicts {
			continue
		}
		if op.failed || (!op.inPlaceWrite && !op.drainOp) {
			return false, nil
		}
		if op.inPlaceWrite {
			hasInPlace = true
		}
	}
	if !hasInPlace {
		return false, nil
	}
	if c.changed == nil {
		c.changed = make(chan struct{})
	}
	return true, c.changed
}

// beginShallow admits a shallow operation (see namespaceOperation.shallow).
func (c *namespaceCoordinator) beginShallow(names []string) *namespaceOperation {
	return c.beginScoped(names, true, false, false)
}

func (c *namespaceCoordinator) beginScoped(names []string, shallow, inPlaceWrite, drainOp bool) *namespaceOperation {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Failed operations stay until they are settled (namespace_settle.go) but take no slot: after a failed
	// save the volume keeps working, so failures could pile up to the cap
	// and refuse every later mutation (review L1 of #100). They still block
	// their own names below.
	live := 0
	for op := range c.active {
		if !op.failed {
			live++
		}
	}
	if c.stopping || live >= 24 {
		// Preserve original priority when both refusal conditions hold.
		if c.stopping {
			metrics.Default().IncAdmissionRefusal(metrics.AdmissionNamespaceStopping)
		} else {
			metrics.Default().IncAdmissionRefusal(metrics.AdmissionNamespaceActiveCap)
		}
		return nil
	}
	clean := make([]string, len(names))
	for i, name := range names {
		clean[i] = cleanNamespaceName(name)
		for heldOp, held := range c.active {
			for _, other := range held {
				if namespaceConflict(clean[i], shallow, other, heldOp.shallow) {
					metrics.Default().IncAdmissionRefusal(metrics.AdmissionNamespaceOverlap)
					return nil
				}
			}
		}
	}
	if c.active == nil {
		c.active = make(map[*namespaceOperation][]string)
		c.changed = make(chan struct{})
	}
	if c.quit == nil {
		c.quit = make(chan struct{})
	}
	op := &namespaceOperation{owner: c, shallow: shallow, inPlaceWrite: inPlaceWrite, drainOp: drainOp, extended: make(chan struct{}, 1)}
	c.active[op] = clean
	if c.work != nil {
		c.work.begin()
		op.counted = true
	}
	for name, epoch := range c.reads {
		for _, held := range clean {
			if namespaceConflict(name, false, held, shallow) {
				epoch.generation++
				break
			}
		}
	}
	return op
}

// setSettles lets the drainer reclaim op once it has failed.
func (op *namespaceOperation) setSettles() {
	op.owner.mu.Lock()
	defer op.owner.mu.Unlock()
	op.settles = true
}

// reclaim hands the caller the failed in-place write that seals name, or nil.
// The name stays owned without a gap; the caller must finish the operation.
// While a settle loop still works on the operation it is not handed over: the
// loop would go on with names that a later operation may own by then. It leaves
// such a write at its first look, because the journal holds the name.
func (c *namespaceCoordinator) reclaim(name string) *namespaceOperation {
	name = cleanNamespaceName(name)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopping {
		return nil
	}
	for op, names := range c.active {
		if op.failed && !op.settling && op.settles && len(names) == 1 && names[0] == name {
			op.failed, op.poison, op.mutated = false, false, false
			return op
		}
	}
	return nil
}

func (op *namespaceOperation) checkpoint(phase, name string) {
	op.step.Store(&phase)
	if op.owner.phase != nil {
		op.owner.phase(phase, name)
	}
}

func (op *namespaceOperation) finish(err error) {
	c := op.owner
	c.mu.Lock()
	if op.counted {
		op.counted = false
		c.work.end()
	}
	names, held := c.active[op]
	// A failed publication after a mutation has no safe retry by name. The
	// names stay held until the volume shows what they are (H8).
	failed := held && (op.poison || (op.mutated && err != nil))
	var settle func() error
	if failed {
		op.failed = true
		if op.failedAt.IsZero() {
			op.failedAt = time.Now()
		}
		if c.away != nil && c.away() {
			op.noHelper = true
		}
		if settle = op.settle; settle == nil && c.settle != nil {
			settle = func() error { return c.settle(names) }
		}
		op.settling = settle != nil
	} else {
		delete(c.active, op)
	}
	c.signalLocked()
	c.mu.Unlock()
	if failed {
		c.settleFailed(op, names, err, settle)
	}
}

// changes returns the channels that the next change of the active set and the
// stop of the handler close.
func (c *namespaceCoordinator) changes() (changed, quit <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.changed == nil {
		c.changed = make(chan struct{})
	}
	if c.quit == nil {
		c.quit = make(chan struct{})
	}
	return c.changed, c.quit
}

// signalLocked wakes everyone who waits for a change of the active set.
func (c *namespaceCoordinator) signalLocked() {
	if c.changed != nil {
		close(c.changed)
	}
	c.changed = make(chan struct{})
}

func (c *namespaceCoordinator) stop(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		c.mu.Lock()
		c.stopping = true
		if c.quit == nil {
			c.quit = make(chan struct{})
		}
		select {
		case <-c.quit:
		default:
			close(c.quit)
		}
		done := true
		for op := range c.active {
			if op.failed && !op.settling {
				if op.settles && pin.IsOffline() {
					// Failed in-place write or truncate whose intent row is
					// durably recorded in online_mutations; while offline the
					// server cannot settle it now and next boot settles it when
					// the link returns. Online unresolved mutations still fail closed.
					continue
				}
				c.mu.Unlock()
				return false
			}
			done = false
		}
		if done {
			c.mu.Unlock()
			return true
		}
		changed := c.changed
		c.mu.Unlock()
		rem := time.Until(deadline)
		if rem <= 0 {
			return false
		}
		timer := time.NewTimer(rem)
		select {
		case <-changed:
			timer.Stop()
		case <-timer.C:
			return false
		}
	}
}

// The result channel transfers ownership of a returned file only if the RPC
// is still waiting. A late file is closed while the namespace is still owned.
func runNamespaceOperation[T any](h *JuiceMountHandler, names []string, work func(*namespaceOperation) (T, error), abandon func(T) error) (T, error) {
	return runNamespaceOperationUntil(h, names, time.Now().Add(nameChangeTimeout()), work, abandon)
}

// offlineChangeTimeout: without a link a change of a name is done on this Mac alone, and
// only its disk can be slow. A client that is told to try later comes back after 4 to 5
// seconds, so a shorter limit makes a call of one second a call of six.
const offlineChangeTimeout = 4 * time.Second

func nameChangeTimeout() time.Duration {
	if pin.IsOffline() {
		return max(offlineChangeTimeout, mutationOpTimeout())
	}
	return mutationOpTimeout()
}

func runNamespaceOperationUntil[T any](h *JuiceMountHandler, names []string, deadline time.Time, work func(*namespaceOperation) (T, error), abandon func(T) error) (T, error) {
	var zero T
	for _, name := range names {
		if err := closedToPrograms(cleanNamespaceName(name)); err != nil {
			return zero, err
		}
	}
	if time.Until(deadline) <= 0 {
		metrics.Default().IncAdmissionRefusal(metrics.AdmissionNamespacePreDeadline)
		return zero, errFUSETimeout
	}
	hold := h.holdAnswer()
	defer hold.end()
	const inPlaceWriteWait = time.Second
	inPlaceDeadline := time.Now().Add(inPlaceWriteWait)
	if deadline.Before(inPlaceDeadline) {
		inPlaceDeadline = deadline
	}
	op := h.namespace.begin(names)
	for op == nil {
		err := h.namespace.refusal(names...)
		if !errors.Is(err, errFUSETimeout) {
			return zero, err
		}
		if hold.wait() {
			if op = h.namespace.begin(names); op != nil {
				deadline = time.Now().Add(max(time.Until(deadline), nameChangeTimeout()))
			}
			continue
		}
		if !pin.IsOffline() && !liveness.InDoubt() {
			if ok, ch := h.namespace.onlyInPlaceWritesHold(names); ok {
				if rem := time.Until(inPlaceDeadline); rem > 0 {
					timer := time.NewTimer(rem)
					select {
					case <-ch:
						timer.Stop()
						if op = h.namespace.begin(names); op != nil {
							deadline = time.Now().Add(max(time.Until(deadline), nameChangeTimeout()))
						}
						continue
					case <-timer.C:
					}
				}
			}
		}
		return zero, err
	}
	if time.Until(deadline) <= 0 {
		op.finish(nil)
		metrics.Default().IncAdmissionRefusal(metrics.AdmissionNamespacePostDeadline)
		return zero, errFUSETimeout
	}
	type result struct {
		value T
		err   error
	}
	results := make(chan result)
	abandoned := make(chan struct{})
	done := make(chan struct{})
	go func() {
		value, err := work(op)
		select {
		case results <- result{value, err}:
		case <-abandoned:
			if abandon != nil {
				if closeErr := abandon(value); closeErr != nil {
					op.poison = true
				}
			}
			if err == nil && !op.poison && op.completed != nil {
				op.completed()
			}
		}
		op.finish(err)
		close(done)
	}()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	for {
		select {
		case result := <-results:
			<-done
			if hold.lostAnswer(result.err) {
				return result.value, errFUSETimeout
			}
			return result.value, h.heldUploads.refusal(result.err)
		case <-op.extended:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(nameChangeTimeout())
		case <-timer.C:
			select {
			case <-op.extended:
				timer.Reset(nameChangeTimeout())
				continue
			default:
			}
			if op.inDoubtWait.Load() && hold.pause() {
				timer.Reset(holdLook)
				continue
			}
			close(abandoned)
			op.tellLateOffline(names)
			metrics.Default().IncAdmissionRefusal(metrics.AdmissionNamespaceWorkerDeadline)
			return zero, errFUSETimeout
		}
	}
}

// tellLateOffline writes down a call that is told to try later without a link. Nothing
// of it needs the server, so something on this Mac was slow; step says what.
func (op *namespaceOperation) tellLateOffline(names []string) {
	if !pin.IsOffline() {
		return
	}
	step := "start"
	if s := op.step.Load(); s != nil {
		step = *s
	}
	jmlog.Warn("offline: a change of a name took too long and is told to try later", "path", strings.Join(names, " to "), "step", step)
}

func closeNamespaceFile(f billy.File) error {
	if wf, ok := f.(*writeFile); ok {
		// The abandoned result was never exposed to a caller. Its creating
		// worker still owns the namespace, so release without nested admission.
		wf.release()
		return nil
	}
	if f != nil {
		return f.Close()
	}
	return nil
}

func (jfs *juiceFS) namespaceMutation(names []string, work func(*namespaceOperation) error) error {
	if err := jfs.handler.movesFirst(names...); err != nil {
		return err
	}
	if err := jfs.handler.hiddenFirst(names...); err != nil {
		return err
	}
	_, err := runNamespaceOperation(jfs.handler, names, func(op *namespaceOperation) (struct{}, error) {
		return struct{}{}, work(op)
	}, nil)
	return err
}
