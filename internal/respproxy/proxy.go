package respproxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/auditlog"
)

// Proxy-owned keys in the volume DB (plan §1.2).
const (
	SingletonKey = "jmlease:v1:proxy" // SET NX PX 30000, renewed every 3 s
	ConfigKey    = "jmlease:v1:cfg"   // HASH; field "mode" overrides Config.Mode
)

const (
	singletonTTL          = 30 * time.Second
	singletonRenew        = 3 * time.Second
	sideTimeout           = 5 * time.Second
	minRenewRetry         = 250 * time.Millisecond
	defaultPanicExitGrace = 2 * time.Second
)

// Config configures a Proxy.
//
// Upstream ACL (Redis 7): the jm-proxy user needs `on >pw ~* &* +@all`.
// The `&*` (allchannels) is REQUIRED: Redis 7 defaults new users to
// resetchannels (acl-pubsub-default), so `+@all ~*` alone makes every
// SUBSCRIBE/PSUBSCRIBE fail with -NOPERM and the keyspace push and
// juicemount:metadata consumers never receive a message.
type Config struct {
	Upstream         string // Redis host:port
	UpstreamUser     string // Redis ACL user the proxy authenticates as (jm-proxy); empty = none
	UpstreamPassword string
	Principals       *Principals
	Mode             Mode  // initial mode; jmlease:v1:cfg "mode" overrides it while set
	VolumeDB         int   // DB holding jmlease:* (the JuiceFS volume DB); default 1
	AllowedDBs       []int // DBs a non-admin principal may SELECT; default [VolumeDB]
	Singleton        bool  // hold jmlease:v1:proxy; refuse to start if another proxy does
	ModePoll         time.Duration
	// StageBirth explicitly enables custody receipts for recoverable stages.
	// It requires enforcing mode and singleton ownership; default false.
	StageBirth bool
	// SingletonTTL / SingletonRenew default to 30 s / 3 s.
	SingletonTTL   time.Duration
	SingletonRenew time.Duration
	// PreAuthTimeout bounds how long a connection may stay
	// unauthenticated; default 10 s.
	PreAuthTimeout time.Duration
	// MaxConns caps client connections (default 4096).
	//
	// MaxPreAuthPerIP (default 16) bounds how many connections from one IP
	// may be actively AUTHENTICATING at once (holding a slot only after
	// sending AUTH or HELLO AUTH, so silent/half-open sockets from one dead
	// client behind shared NAT cannot starve another client's login);
	// further ones WAIT (up to PreAuthTimeout) in a queue of
	// MaxPreAuthQueuePerIP (default 256, strictly below MaxPreAuthTotal so
	// one IP cannot starve other IPs) and are refused only when that queue
	// is full. A queue, not a refusal: a juicefs mount or several containers
	// behind one NAT IP open their whole go-redis pool at once (default pool
	// 10 x GOMAXPROCS), and juicefs with io-retries=0 does not retry a
	// refused dial (review H8B-L1c #6: a burst of 64 lost 38). AUTH of a
	// cached credential takes microseconds, so a waiting connection is
	// served almost at once; the argon2 cost per unknown credential still
	// bounds a flood.
	MaxConns             int
	MaxPreAuthPerIP      int
	MaxPreAuthQueuePerIP int
	// MaxPreAuthTotal (default 512) caps unauthenticated connections,
	// waiting or authenticating, across ALL IPs, so a few IPs cannot hold
	// the global MaxConns with idle unauthenticated sockets (review
	// H8B-L1d #7). Strictly above MaxPreAuthQueuePerIP (256) so no single IP
	// can exhaust all pre-auth capacity; each holds at most PreAuthTimeout.
	MaxPreAuthTotal int
	// MaxPendingBytes / MaxPendingReplies cap one connection's queue of
	// replies the client has not read yet (defaults 64 MiB / 1,000,000). A
	// client over either is disconnected (review H8B-L1b #4: a non-reading
	// client held 385 MB). Each slot is costed at slotCost plus the size of
	// a proxy-made reply; forwarded replies wait in Redis's output buffer.
	MaxPendingBytes   int64
	MaxPendingReplies int
	// MaxTxnBytes / MaxTxnPerPrincipal / MaxTxnTotal bound held transaction
	// memory: one transaction (default 128 MiB; read-only capped at 32 KiB),
	// one login across all its connections (default MaxTxnBytes), and all
	// logins together (default 256 MiB). The first 32 KiB of each transaction
	// are uncharged so small metadata writes go on when the budgets are full.
	MaxTxnBytes        int64
	MaxTxnPerPrincipal int64
	MaxTxnTotal        int64
	// MaxTxnReads / MaxTxnHeavyReads bound reads inside one non-admin MULTI
	// (defaults 64 / 4). Scans are always refused inside MULTI for non-admin.
	MaxTxnReads      int
	MaxTxnHeavyReads int
	// MaxHeavyReadsPerPrincipal bounds concurrent O(N)/scan reads in flight
	// to Redis per non-admin login (default 4; negative disables).
	// HeavyReadWaitTimeout (default 10 s) disconnects a wedged connection
	// that cannot acquire a heavy-read slot in time.
	MaxHeavyReadsPerPrincipal int
	HeavyReadWaitTimeout      time.Duration
	Policy                    Policy // nil = AllowProjectWrites (L1)
	// BeforeSideClose retires caller-owned dependencies after all admitted
	// clients/background work join, while the side pool is still usable.
	// It runs once and must not wait for this proxy's Close or Done.
	BeforeSideClose func()
	Logf            func(format string, args ...any)
	// Audit, if set, receives the per-person mutation log (audit.go). The
	// caller owns it and closes it after Done.
	Audit *auditlog.Writer
	// AuditWindow is how long content writes of one inode by one principal
	// are collapsed into one record; default 10 s.
	AuditWindow time.Duration
	// AuditSyncTimeout bounds the wait for a Mac's intent to be on disk
	// while grants are in force (audit.go); the unit is refused after it.
	// Default 2 s.
	AuditSyncTimeout time.Duration

	// Test hooks (unexported).
	exit           func()        // fatal panic exit; defaults to os.Exit(2)
	panicExitGrace time.Duration // grace for logging before forced exit; defaults to 2 s
	onClassify     func(name string)
}

// Proxy is the enforcing RESP proxy. One upstream connection per client.
type Proxy struct {
	cfg   Config
	Logf  func(format string, args ...any)
	Stats *Stats
	Auth  *Authenticator
	Guard *Guard

	stageBirth atomic.Bool // initialized from Config; creation only
	policy     Policy
	mode       atomic.Value // Mode
	side       *SidePool
	audit      *auditSink // nil: no audit log

	// inodeOwners is Guard.inodes; inodeMark caches InodeMarkKey once read
	// (it is set once and never changes).
	inodeOwners    *redisRanges
	inodeMarkMu    sync.Mutex
	inodeMarkV     uint64
	inodeMarkOK    bool
	crashFenceMu   sync.Mutex
	fencedRunID    string      // last Redis run_id durably recorded in VolumeDB
	fenceCheckedAt time.Time   // last successful crash-fence INFO check
	fenceDirty     atomic.Bool // set on upstream transport failure; triggers re-check
	fenceBlocked   atomic.Bool // set when live run_id fencing failed; blocks ID allocs

	mu           sync.Mutex
	preAuth      map[string]*ipGate // client IP -> unauthenticated connections
	preAuthTotal int                // unauthenticated connections, all IPs
	ln           net.Listener
	conns        map[net.Conn]struct{}
	wg           sync.WaitGroup
	closed       atomic.Bool
	stop         chan struct{}
	closeDone    chan struct{}
	connID       atomic.Uint64

	incarnation   string
	lastRenew     atomic.Pointer[time.Time] // request start, retaining its monotonic clock
	singletonLost atomic.Bool               // irreversible for this proxy instance
	broken        atomic.Bool               // shared-state panic occurred: fence every write/lease
	started       atomic.Bool
	bgwg          sync.WaitGroup

	heavyMu    sync.Mutex
	heavyReads map[string]*heavyGate

	txnBudgetMu        sync.Mutex
	txnHeld            int64
	txnHeldByPrincipal map[string]int64
}

// New builds a proxy. Call Start (singleton + mode poll), then Serve.
func New(cfg Config) (*Proxy, error) {
	if cfg.Upstream == "" {
		return nil, errors.New("respproxy: no upstream")
	}
	if cfg.Mode == "" {
		cfg.Mode = ModeEnforce
	}
	if _, ok := ParseMode(string(cfg.Mode)); !ok {
		return nil, fmt.Errorf("respproxy: bad mode %q", cfg.Mode)
	}
	if cfg.StageBirth && (cfg.Mode != ModeEnforce || !cfg.Singleton) {
		return nil, errors.New("respproxy: stage_birth requires enforce mode and singleton ownership")
	}
	if cfg.ModePoll <= 0 {
		cfg.ModePoll = 2 * time.Second
	}
	if cfg.Logf == nil {
		cfg.Logf = log.Printf
	}
	if cfg.Policy == nil {
		cfg.Policy = AllowProjectWrites{}
	}
	if cfg.SingletonTTL <= 0 {
		cfg.SingletonTTL = singletonTTL
	}
	if cfg.SingletonRenew <= 0 {
		cfg.SingletonRenew = singletonRenew
	}
	if cfg.PreAuthTimeout <= 0 {
		cfg.PreAuthTimeout = preAuthTimeout
	}
	if cfg.MaxConns == 0 {
		cfg.MaxConns = 4096
	}
	if cfg.MaxPreAuthPerIP == 0 {
		cfg.MaxPreAuthPerIP = 16
	}
	if cfg.MaxPreAuthQueuePerIP == 0 {
		cfg.MaxPreAuthQueuePerIP = 256
	}
	if cfg.MaxPreAuthTotal == 0 {
		cfg.MaxPreAuthTotal = 512
	}
	if cfg.MaxPendingBytes == 0 {
		cfg.MaxPendingBytes = 64 << 20
	}
	if cfg.MaxPendingReplies == 0 {
		cfg.MaxPendingReplies = 1_000_000
	}
	if cfg.MaxTxnBytes <= 0 {
		cfg.MaxTxnBytes = defaultMaxTxnBytes
	}
	if cfg.MaxTxnPerPrincipal <= 0 {
		cfg.MaxTxnPerPrincipal = cfg.MaxTxnBytes
	}
	if cfg.MaxTxnTotal <= 0 {
		cfg.MaxTxnTotal = defaultMaxTxnTotal
	}
	if cfg.MaxTxnReads <= 0 {
		cfg.MaxTxnReads = defaultMaxTxnReads
	}
	if cfg.MaxTxnHeavyReads <= 0 {
		cfg.MaxTxnHeavyReads = defaultMaxTxnHeavyReads
	}
	if cfg.MaxHeavyReadsPerPrincipal == 0 {
		cfg.MaxHeavyReadsPerPrincipal = defaultMaxHeavyReadsPerPrincipal
	}
	if cfg.HeavyReadWaitTimeout <= 0 {
		cfg.HeavyReadWaitTimeout = defaultHeavyReadWaitTimeout
	}
	if cfg.exit == nil {
		cfg.exit = func() { os.Exit(2) }
	}
	if cfg.panicExitGrace <= 0 {
		cfg.panicExitGrace = defaultPanicExitGrace
	}
	if len(cfg.AllowedDBs) == 0 {
		cfg.AllowedDBs = []int{cfg.VolumeDB}
	}
	st := NewStats()
	st.Logf = cfg.Logf
	p := &Proxy{
		cfg:                cfg,
		Logf:               cfg.Logf,
		Stats:              st,
		Auth:               NewAuthenticator(cfg.Principals),
		policy:             cfg.Policy,
		conns:              map[net.Conn]struct{}{},
		preAuth:            map[string]*ipGate{},
		stop:               make(chan struct{}),
		closeDone:          make(chan struct{}),
		heavyReads:         map[string]*heavyGate{},
		txnHeldByPrincipal: map[string]int64{},
	}
	p.side = &SidePool{dialWithCtx: p.dialUpstreamContext, max: sideIdle, onTransportErr: p.markCrashFenceDirty}
	p.Guard = NewGuard(&redisSessions{p: p, cache: map[uint64]string{}}, sideChunks{p})
	p.Guard.maxTxnReads = cfg.MaxTxnReads
	p.Guard.maxTxnHeavyReads = cfg.MaxTxnHeavyReads
	p.Guard.slices = &redisSlices{redisRanges: redisRanges{p: p, key: SliceOwnersKey}}
	p.inodeOwners = &redisRanges{p: p, key: InodeOwnersKey}
	p.Guard.inodes = p.inodeOwners
	p.Guard.logf = p.Logf
	p.Guard.counters = sideCounters{p}
	p.Guard.side = p.side
	p.stageBirth.Store(cfg.StageBirth)
	p.setMode(cfg.Mode, "config")
	if cfg.Audit != nil {
		p.audit = newAuditSink(cfg.Audit, cfg.AuditWindow, cfg.AuditSyncTimeout, func() bool {
			t := p.Auth.table.Load()
			return t.HasPeople() || t.GrantsInForce()
		}, cfg.Logf)
	}
	return p, nil
}

// Side is the proxy-owned upstream pool for side reads (L2's ancestry and
// lease reads). Never use a client's connection for these.
func (p *Proxy) Side() *SidePool { return p.side }

// SetPolicy replaces the policy. Call before Serve.
func (p *Proxy) SetPolicy(pol Policy) { p.policy = pol }

// Mode is the current enforcement mode.
func (p *Proxy) Mode() Mode { return p.mode.Load().(Mode) }

func (p *Proxy) setMode(m Mode, source string) {
	old, _ := p.mode.Load().(Mode)
	if old == m {
		return
	}
	p.mode.Store(m)
	p.Stats.setMode(m)
	p.Logf("respproxy: mode %s -> %s (%s)", old, m, source)
}

// Incarnation is this proxy's singleton value ("" when not a singleton).
func (p *Proxy) Incarnation() string { return p.incarnation }

// Start acquires the singleton key (if configured) and starts the mode poll.
func (p *Proxy) Start() error {
	if p.closed.Load() || p.started.Swap(true) {
		return errors.New("respproxy: Start requires a fresh proxy instance")
	}
	if p.cfg.Singleton {
		host, _ := os.Hostname()
		var nonce [8]byte
		rand.Read(nonce[:])
		p.incarnation = fmt.Sprintf("%s:%d:%x:%d", host, os.Getpid(), nonce, time.Now().UnixMilli())
		start := time.Now()
		proofWindow := p.cfg.SingletonTTL - p.cfg.SingletonTTL/5
		acqTimeout := min(proofWindow, max(sideTimeout, p.cfg.SingletonTTL/2))
		if acqTimeout <= 0 {
			acqTimeout = sideTimeout
		}
		failAcquire := func(err error) error {
			if p.cfg.StageBirth {
				_ = p.Close()
			}
			return err
		}
		v, err := p.side.DoTimeout(p.cfg.VolumeDB, acqTimeout, strArgs("SET", SingletonKey, p.incarnation, "NX", "PX", strconv.FormatInt(p.cfg.SingletonTTL.Milliseconds(), 10))...)
		if err != nil {
			return failAcquire(fmt.Errorf("respproxy: singleton: %w", err))
		}
		if v.Null {
			cur, _ := p.side.Do(p.cfg.VolumeDB, strArgs("GET", SingletonKey)...)
			return failAcquire(fmt.Errorf("respproxy: another proxy holds %s (incarnation %q); refusing to start", SingletonKey, cur.Str))
		}
		if err := v.Err(); err != nil {
			return failAcquire(fmt.Errorf("respproxy: singleton: %w", err))
		}
		if v.Type != '+' || string(v.Str) != "OK" {
			return failAcquire(fmt.Errorf("respproxy: singleton: %w", errProtocol))
		}
		p.lastRenew.Store(&start)
		if p.fenced() {
			return failAcquire(errors.New("respproxy: singleton acquisition exceeded ownership proof lifetime"))
		}
		if !p.cfg.StageBirth {
			p.bgwg.Add(1)
			go p.renewLoop()
		}
	}
	p.pollMode()
	if p.cfg.StageBirth {
		// No background owner exists yet. Refuse an effective mode override
		// or a slow poll that exhausted the acquired ownership proof.
		if p.Mode() != ModeEnforce || p.fenced() {
			_ = p.Close()
			return errors.New("respproxy: stage_birth startup requires current enforcing singleton ownership")
		}
		p.bgwg.Add(1)
		go p.renewLoop()
	}
	if !p.fenced() {
		_ = p.checkCrashFence()
	}
	p.bgwg.Add(1)
	go func() {
		defer p.bgwg.Done()
		t := time.NewTicker(p.cfg.ModePoll)
		defer t.Stop()
		for {
			select {
			case <-p.stop:
				return
			case <-t.C:
				p.pollMode()
				if !p.fenced() {
					_ = p.checkCrashFence()
				}
			}
		}
	}()
	return nil
}

func (p *Proxy) pollMode() {
	v, err := p.side.Do(p.cfg.VolumeDB, strArgs("HGET", ConfigKey, "mode")...)
	if err != nil || v.Err() != nil || v.Null {
		return
	}
	m, ok := ParseMode(string(v.Str))
	if !ok {
		p.Logf("respproxy: ignoring bad %s mode %q", ConfigKey, v.Str)
		return
	}
	p.setMode(m, ConfigKey)
}

// renew returns 1 if renewed, 0 if the key is gone, -1 if another
// incarnation holds it.
const renewLua = `local v = redis.call('GET', KEYS[1])
if v == ARGV[1] then redis.call('PEXPIRE', KEYS[1], ARGV[2]) return 1 end
if v == false then return 0 end
return -1`

const releaseLua = `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0`

// fenced refuses new write and lease admissions once ownership proof expires.
// Losing that proof is irreversible: a later successful renewal cannot make
// this instance's old in-memory leases authoritative again. A fresh proxy must
// acquire a new identity and reload coherent persisted state.
// This admission check does not revoke work already forwarded to Redis.
func (p *Proxy) fenced() bool {
	if p.broken.Load() {
		return true
	}
	if !p.cfg.Singleton {
		return false
	}
	if p.singletonLost.Load() || p.closed.Load() {
		return true
	}
	last := p.lastRenew.Load()
	if last == nil {
		return true // Start has not established ownership yet.
	}
	// Include the complete RPC duration and use monotonic elapsed time.
	if time.Since(*last) >= p.cfg.SingletonTTL-p.cfg.SingletonTTL/5 {
		p.singletonLost.Store(true)
		return true
	}
	return false
}

func (p *Proxy) renewLoop() {
	defer p.bgwg.Done()
	proofWindow := p.cfg.SingletonTTL - p.cfg.SingletonTTL/5
	retryDelay := min(p.cfg.SingletonRenew, minRenewRetry)
	if retryDelay <= 0 {
		retryDelay = p.cfg.SingletonRenew
	}
	t := time.NewTimer(p.cfg.SingletonRenew)
	defer t.Stop()
	ttl := strconv.FormatInt(p.cfg.SingletonTTL.Milliseconds(), 10)
	for {
		select {
		case <-p.stop:
			return
		case <-t.C:
		}
		if p.fenced() {
			break
		}
		last := p.lastRenew.Load()
		remaining := proofWindow - time.Since(*last)
		if remaining <= 0 {
			p.singletonLost.Store(true)
			break
		}
		// Bound attemptTimeout to the remaining proof window so a stalled
		// socket cannot delay Close() past proofWindow expiry, while using
		// remaining*2/3 (with floor minRenewRetry) when enough time remains so
		// a dead pooled socket can retry on a fresh dial before expiry.
		attemptTimeout := remaining * 2 / 3
		if attemptTimeout < minRenewRetry {
			attemptTimeout = min(remaining, minRenewRetry)
		}
		start := time.Now()
		v, err := p.side.DoTimeoutCancel(p.cfg.VolumeDB, attemptTimeout, p.stop, strArgs("EVAL", renewLua, "1", SingletonKey, p.incarnation, ttl)...)
		select {
		case <-p.stop:
			return
		default:
		}
		// Check the OLD proof before publishing a renewal. A delayed reply
		// cannot bridge an interval in which ownership was unproven.
		if p.fenced() {
			break
		}
		if err != nil || v.Err() != nil {
			p.Logf("respproxy: singleton renew failed: %v %v", err, v.Err())
			t.Reset(retryDelay)
			continue
		}
		if v.Type != ':' || v.Int != 1 {
			// Missing, foreign, or malformed is not permission to reacquire
			// the key with this identity and its old in-memory state.
			p.singletonLost.Store(true)
			break
		}
		p.lastRenew.Store(&start)
		next := p.cfg.SingletonRenew - time.Since(start)
		if next < retryDelay {
			next = retryDelay
		}
		t.Reset(next)
	}
	p.Logf("respproxy: singleton %s ownership proof lost; shutting down (fresh instance required)", SingletonKey)
	// Publish the fence before asynchronous Close retires the transports.
	p.singletonLost.Store(true)
	go p.Close()
}

// Serve accepts clients on ln until Close.
func (p *Proxy) Serve(ln net.Listener) error {
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	if p.closed.Load() {
		ln.Close()
		return nil
	}
	for {
		c, err := ln.Accept()
		if err != nil {
			if p.closed.Load() {
				return nil
			}
			return err
		}
		if int(p.Stats.conns.Load()) >= p.cfg.MaxConns {
			p.Stats.connRefused.Add(1)
			c.Close()
			continue
		}
		ip := clientIP(c.RemoteAddr().String())
		p.mu.Lock()
		if p.closed.Load() {
			p.mu.Unlock()
			c.Close()
			return nil
		}
		gate := p.preAuth[ip]
		if gate == nil {
			gate = &ipGate{sem: make(chan struct{}, p.cfg.MaxPreAuthPerIP)}
			p.preAuth[ip] = gate
		}
		over := gate.queued >= p.cfg.MaxPreAuthQueuePerIP || p.preAuthTotal >= p.cfg.MaxPreAuthTotal
		if !over {
			gate.queued++
			p.preAuthTotal++
			p.Stats.conns.Add(1)
			p.wg.Add(1) // Admission and Close's snapshot share p.mu.
		} else if gate.queued == 0 {
			delete(p.preAuth, ip)
		}
		p.mu.Unlock()
		if over {
			p.Stats.connRefused.Add(1)
			c.Close()
			continue
		}
		go func() {
			defer p.wg.Done()
			p.handle(c, ip)
		}()
	}
}

// Closing reports admission shutdown; it is not completion.
func (p *Proxy) Closing() bool { return p.closed.Load() }

// Done closes only after the original Close finishes dependency retirement,
// singleton release and side-pool shutdown. Concurrent Close calls may return
// before that work is complete; callers that own the process must join Done.
func (p *Proxy) Done() <-chan struct{} { return p.closeDone }

// Close stops accepting, closes every connection, releases the singleton.
func (p *Proxy) Close() error {
	if p.closed.Swap(true) {
		return nil
	}
	defer close(p.closeDone)
	close(p.stop)
	var err error
	p.mu.Lock()
	if p.ln != nil {
		err = p.ln.Close()
	}
	for c := range p.conns {
		c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
	p.bgwg.Wait()
	if p.audit != nil {
		p.audit.close() // every connection ended: no Done is still to come
	}
	if p.cfg.BeforeSideClose != nil {
		p.cfg.BeforeSideClose()
	}
	if p.incarnation != "" {
		p.side.Do(p.cfg.VolumeDB, strArgs("EVAL", releaseLua, "1", SingletonKey, p.incarnation)...)
	}
	p.side.Close()
	return err
}

func (p *Proxy) track(c net.Conn, add bool) {
	p.mu.Lock()
	late := add && p.closed.Load()
	if add && !late {
		p.conns[c] = struct{}{}
	} else {
		delete(p.conns, c)
	}
	p.mu.Unlock()
	if late {
		_ = c.Close()
	}
}

// dialUpstream opens an authenticated upstream connection with sideTimeout.
func (p *Proxy) dialUpstream() (net.Conn, *bufio.Reader, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sideTimeout)
	defer cancel()
	return p.dialUpstreamContext(ctx)
}

func (p *Proxy) dialUpstreamContext(ctx context.Context) (net.Conn, *bufio.Reader, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, sideTimeout)
		defer cancel()
	}
	var d net.Dialer
	up, err := d.DialContext(ctx, "tcp", p.cfg.Upstream)
	if err != nil {
		return nil, nil, err
	}
	if tc, ok := up.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	ur := bufio.NewReaderSize(up, 64<<10)
	if p.cfg.UpstreamPassword != "" {
		args := strArgs("AUTH", p.cfg.UpstreamPassword)
		if p.cfg.UpstreamUser != "" {
			args = strArgs("AUTH", p.cfg.UpstreamUser, p.cfg.UpstreamPassword)
		}
		deadline, _ := ctx.Deadline()
		if err := runWithCancel(ctx, up, func() error {
			up.SetDeadline(deadline)
			w := bufio.NewWriter(up)
			WriteCommand(w, args)
			if err := w.Flush(); err != nil {
				return err
			}
			v, err := ReadValue(ur)
			if err == nil {
				err = v.Err()
			}
			return err
		}); err != nil {
			up.Close()
			return nil, nil, fmt.Errorf("upstream AUTH: %w", err)
		}
		up.SetDeadline(time.Time{})
	}
	return up, ur, nil
}

// ---------------------------------------------------------------------------
// Per-connection state machine.
//
// Before AUTH a connection has no upstream: commands are read under
// PreAuthLimits with a read deadline and answered by the command goroutine
// itself. After AUTH the proxy dials Redis and starts the reply goroutine,
// which is then the ONLY writer to the client. The command goroutine queues
// one slot per expected reply (forwarded command, proxy-made reply, or a
// proxy-issued command whose reply is dropped) and never blocks on the
// client: if the client stops reading, only the reply goroutine waits, and
// Redis buffers the rest, exactly as a direct connection would (review
// H8B-L1 #3).

// slot is one pending reply position on a connection.
type slot struct {
	synth         []byte        // a proxy-made reply (refusal, AUTH result, ...); nil otherwise
	drop          bool          // proxy-issued command: read and discard its reply
	exec          bool          // the reply is an EXEC reply
	execCount     int           // protected EXEC: exact expected results, all must succeed
	strip         int           // EXEC: drop this many trailing results (proxy-appended commands)
	onExec        func(Value)   // EXEC: sees the parsed results (before stripping)
	toRaw         bool          // RESP2 SUBSCRIBE: the stream becomes pub/sub
	sub           string        // RESP3 subscribe family: confirmation kind
	subN          int           // confirmations still expected; -1 = every channel of the kind
	hook          func(Value)   // sees the parsed reply before the client does
	done          func(Outcome) // Verdict.Done
	held          int64         // EXEC: bytes charged to Proxy txn budget
	heldPrincipal string        // EXEC: principal charged for held
	heavyGate     *heavyGate    // paced heavy read: gate to release when reply completes
}

type txnState struct {
	cmds             []Cmd
	poison           string // why the proxy cannot honour this transaction
	poisonReason     Reason // refusal reason when poisoned (defaults to ReasonUnknownKey)
	discarded        bool   // DISCARD already sent upstream on poison; Redis is out of MULTI
	bytes            int64  // estimated held memory (heldCost)
	charged          int64  // bytes charged against per-principal and global budgets
	chargedPrincipal string // principal charged for charged
	reads            int    // ClassRead commands queued in this txn
	heavyReads       int    // heavy ClassRead commands queued in this txn
}

type conn struct {
	p      *Proxy
	id     uint64
	remote string
	client net.Conn
	cr     *bufio.Reader
	cw     *bufio.Writer
	cs     *connStats

	up net.Conn
	ur *bufio.Reader
	uw *bufio.Writer
	// transportMu protects publication of up against a concurrent Swap
	// closing a revoked session. Never hold it across dial or network I/O.
	transportMu sync.Mutex
	inactive    bool // transportMu: shutdown or handle cleanup has begun
	revoked     atomic.Bool

	mu  sync.Mutex // guards q, fwd and raw only; never held across I/O
	q   []slot
	fwd int // slots in q that wait for an upstream frame (not synth)
	raw bool

	dead     chan struct{}
	deadOnce sync.Once
	replyEnd chan struct{}

	// reply goroutine only
	subs    map[string]map[string]bool
	teeBuf  bytes.Buffer
	discard *bufio.Writer

	qBytes   int64 // estimated bytes held by q (guarded by mu)
	overflow bool  // q exceeded its caps (guarded by mu)

	// command goroutine only
	preAuthIP       string
	preAuthSlot     bool
	preAuthWriteErr bool
	expiryTimer     *time.Timer // protected by authOwner.mu
	expires         time.Time   // command goroutine only, refreshed on successful AUTH
	principal       *Principal
	authOwner       *Authenticator // fixed at first successful AUTH; handle defer unbinds
	resp3           bool
	subscribed      bool // RESP2 pub/sub: only (P|S)(UN)SUBSCRIBE, PING, QUIT
	db              int
	txn             *txnState
	watched         []string
	watchedBytes    int
	watchAck        chan struct{} // closed when the last WATCH's reply was read
	shared          bool          // true unless strictly parsing/classifying; panic with shared=true exits
	heavySem        chan struct{} // per-connection heavy-read concurrency cap

	// upID: the CLIENT ID of the upstream connection, stored by the reply
	// goroutine (Unit.upstreamID).
	upID atomic.Uint64

	// trashAlloc: the reply of this connection's latest INCR nextTrash,
	// stored by the reply goroutine before the client sees it and taken by
	// the next EXEC (Unit.TrashAlloc).
	trashAlloc atomic.Pointer[trashAlloc]
}

type trashAlloc struct {
	db int
	n  uint64
}

var errClose = errors.New("respproxy: closing connection")

// preAuthTimeout bounds how long a connection may stay unauthenticated.
const preAuthTimeout = 10 * time.Second

// selectTimeout bounds the wait for a SELECT reply.
const selectTimeout = 10 * time.Second

// ipGate admits MaxPreAuthPerIP authenticating connections per IP at once
// (sem) and counts every unauthenticated connection, waiting or active
// (queued, guarded by Proxy.mu).
type ipGate struct {
	sem    chan struct{}
	queued int
}

// enterPreAuth waits until deadline for one of the IP's active
// authentication slots (MaxPreAuthPerIP). Only connections that have sent a
// login command call this, so silent or half-open sockets behind a shared NAT
// do not occupy slots and starve another client's login.
func (c *conn) enterPreAuth(deadline time.Time) bool {
	if c.preAuthSlot {
		return true
	}
	if c.p.closed.Load() {
		return false
	}
	gate := c.gate()
	rem := time.Until(deadline)
	if rem <= 0 {
		c.p.Stats.connRefused.Add(1)
		return false
	}
	t := time.NewTimer(rem)
	defer t.Stop()
	select {
	case gate.sem <- struct{}{}:
		c.preAuthSlot = true
		return true
	case <-t.C:
		c.p.Stats.connRefused.Add(1)
		return false
	case <-c.p.stop:
		return false
	}
}

// releasePreAuthSlot releases the IP's active authentication slot while
// keeping the connection counted in gate.queued / preAuthTotal until it
// authenticates or disconnects.
func (c *conn) releasePreAuthSlot() {
	if !c.preAuthSlot || c.preAuthIP == "" {
		return
	}
	c.p.mu.Lock()
	if g := c.p.preAuth[c.preAuthIP]; g != nil && c.preAuthSlot {
		<-g.sem
		c.preAuthSlot = false
	}
	c.p.mu.Unlock()
}

// helloHasAuth reports whether a HELLO command carries an AUTH user pass
// option (the only case in which hello() runs authentication or dials upstream).
func helloHasAuth(args [][]byte) bool {
	if len(args) < 2 {
		return false
	}
	ver := string(args[1])
	if ver != "2" && ver != "3" {
		return false
	}
	for i := 2; i < len(args); {
		switch strings.ToUpper(string(args[i])) {
		case "AUTH":
			return i+2 < len(args)
		case "SETNAME":
			i += 2
		default:
			return false
		}
	}
	return false
}

func (c *conn) gate() *ipGate {
	c.p.mu.Lock()
	defer c.p.mu.Unlock()
	return c.p.preAuth[c.preAuthIP]
}

// leavePreAuth releases the connection's slot and queue place (once).
func (c *conn) leavePreAuth() {
	if c.preAuthIP == "" {
		return
	}
	c.p.mu.Lock()
	g := c.p.preAuth[c.preAuthIP]
	if c.preAuthSlot {
		<-g.sem
		c.preAuthSlot = false
	}
	c.p.preAuthTotal--
	if g.queued--; g.queued <= 0 {
		delete(c.p.preAuth, c.preAuthIP)
	}
	c.p.mu.Unlock()
	c.preAuthIP = ""
}

func (p *Proxy) handle(client net.Conn, ip string) {
	if tc, ok := client.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	perConnHeavy := 1
	if p.cfg.MaxHeavyReadsPerPrincipal > 1 {
		perConnHeavy = p.cfg.MaxHeavyReadsPerPrincipal / 2
	}
	c := &conn{
		p: p, id: p.connID.Add(1), remote: client.RemoteAddr().String(),
		client:    client,
		cr:        bufio.NewReaderSize(client, 16<<10),
		cw:        bufio.NewWriterSize(client, 64<<10),
		dead:      make(chan struct{}),
		discard:   bufio.NewWriter(io.Discard),
		subs:      map[string]map[string]bool{},
		db:        0,
		preAuthIP: ip,
		shared:    true,
		heavySem:  make(chan struct{}, perConnHeavy),
	}
	p.track(client, true)
	c.cs = p.Stats.newConnStats()
	defer func() {
		p.recovered(c, recover(), c.shared)
		c.leavePreAuth()
		c.shutdown() // close first; Swap must not miss an unclosed retired socket
		if c.authOwner != nil {
			c.authOwner.unbind(c)
		}
		if c.replyEnd != nil {
			<-c.replyEnd
		}
		p.track(client, false)
		if c.up != nil {
			p.track(c.up, false)
		}
		p.Stats.closeConnStats(c.cs)
		p.Stats.conns.Add(-1)
		c.dropHeld()
		// Any unit still waiting for a reply is lost: report it and release
		// its held transaction budget and heavy-read token.
		c.mu.Lock()
		q := c.q
		c.q = nil
		c.mu.Unlock()
		for _, s := range q {
			c.releaseHeavy(s.heavyGate)
			c.p.releaseTxnBudget(s.heldPrincipal, s.held)
			if s.done != nil {
				func(done func(Outcome)) {
					defer func() { p.recovered(c, recover(), true) }()
					done(Outcome{Forwarded: true, Lost: true, ConnID: c.id})
				}(s.done)
			}
		}
	}()
	if p.closed.Load() {
		return
	}
	if !c.preAuth() {
		return
	}
	c.commandLoop()
	c.flushUpstream()
}

// recovered handles a panic on one of a connection's goroutines. While a
// goroutine is only reading/classifying (shared is false), only this
// connection closes and all others continue. Anywhere else a panic may have
// left a guard, lease, or stats lock held; the proxy immediately fences
// writes/leases, arms the fatal exit BEFORE logging so a stalled container
// log pipe cannot leave a fenced proxy hanging, logs a sanitized stack trace,
// and exits so the supervisor restarts a clean process.
func (p *Proxy) recovered(c *conn, r any, shared bool) {
	if r == nil {
		return
	}
	p.Stats.panics.Add(1)
	kind := fmt.Sprintf("%T", r)
	if e, ok := r.(runtime.Error); ok {
		kind = sanitizeToken(e.Error())
	}
	pcs := make([]uintptr, 24)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(3, pcs)])
	var at []string
	for {
		f, more := frames.Next()
		if f.Function != "" && !strings.HasPrefix(f.Function, "runtime.") {
			at = append(at, f.Function[strings.LastIndexByte(f.Function, '/')+1:]+":"+strconv.Itoa(f.Line))
		}
		if !more || len(at) == 8 {
			break
		}
	}
	where := kind + " at " + strings.Join(at, " < ")
	if !shared {
		p.Logf("respproxy: conn %d: internal error, closing this connection: %s", c.id, where)
		return
	}
	p.broken.Store(true)
	p.singletonLost.Store(true)
	// Arm the fatal exit BEFORE logging (D-M8 form D): if the log pipe stalls,
	// the timer still terminates the process instead of hanging forever.
	exit := p.cfg.exit
	var exitOnce sync.Once
	doExit := func() { exitOnce.Do(exit) }
	t := time.AfterFunc(p.cfg.panicExitGrace, doExit)
	defer t.Stop()
	p.Logf("respproxy: conn %d: internal error with shared state in use, exiting: %s", c.id, where)
	t.Stop()
	doExit()
}

func (c *conn) shutdown() {
	c.deadOnce.Do(func() {
		c.transportMu.Lock()
		c.inactive = true
		up := c.up
		close(c.dead)
		c.transportMu.Unlock()
		c.client.Close()
		if up != nil {
			up.Close()
		}
	})
}

// Swap calls this after marking revoked. Closing both transports wakes idle,
// blocked and pub/sub sessions without waiting for a Redis or policy call.
func (c *conn) revokeTransport() { c.shutdown() }

// preAuth serves the connection until it authenticates. It returns false if
// the connection should close.
func (c *conn) preAuth() bool {
	deadline := time.Now().Add(c.p.cfg.PreAuthTimeout)
	c.client.SetDeadline(deadline)
	for c.principal == nil {
		c.shared = false
		args, err := ReadCommandLimits(c.cr, PreAuthLimits)
		c.shared = true
		if err != nil {
			if errors.Is(err, errProtocol) {
				c.p.Stats.protoErrors.Add(1)
				c.cw.WriteString("-ERR Protocol error: unauthenticated request too large\r\n")
				c.cw.Flush()
			}
			return false
		}
		if len(args) == 0 {
			continue
		}
		info := c.classify(args)
		c.cs.command(info, "preauth")
		var ok bool
		switch info.Name {
		case "AUTH":
			if !c.enterPreAuth(deadline) {
				return false
			}
			ok = c.auth(args)
			if c.principal == nil {
				c.releasePreAuthSlot()
			}
		case "HELLO":
			if helloHasAuth(args) {
				if !c.enterPreAuth(deadline) {
					return false
				}
			}
			ok = c.hello(args)
			if c.principal == nil {
				c.releasePreAuthSlot()
			}
		case "QUIT":
			c.reply([]byte("+OK\r\n"))
			return false
		default:
			c.p.Stats.unauthRefused.Add(1)
			c.reply((&Denial{Reason: ReasonAuthRequired}).Reply())
			if c.preAuthWriteErr {
				return false
			}
			continue
		}
		if !ok || c.preAuthWriteErr {
			return false
		}
	}
	c.client.SetDeadline(time.Time{})
	c.leavePreAuth()
	return c.flushUpstream() == nil // the SETNAME/HELLO that completes the login
}

// startUpstream dials Redis (authenticated as the proxy) and starts the
// reply goroutine. Called once, on the first successful AUTH.
func (c *conn) startUpstream() error {
	up, ur, err := c.p.dialUpstream()
	if err != nil {
		c.p.markCrashFenceDirty()
		return err
	}
	// Verify the crash fence synchronously on new upstream dials (coalesced
	// across concurrent dials) so a mid-run Redis restart is fenced before
	// the new connection's first command executes.
	if !c.revoked.Load() {
		c.p.checkCrashFenceOnDial()
	}
	c.p.track(up, true)
	c.transportMu.Lock()
	if c.inactive || c.revoked.Load() {
		c.transportMu.Unlock()
		c.p.track(up, false)
		up.Close()
		return errClose
	}
	c.up, c.ur = up, ur
	c.uw = bufio.NewWriterSize(up, 64<<10)
	c.replyEnd = make(chan struct{})
	c.transportMu.Unlock()
	go func() {
		defer close(c.replyEnd)
		defer c.shutdown()
		defer func() { c.p.recovered(c, recover(), true) }()
		c.replyLoop()
	}()
	return nil
}

// reply puts a proxy-made reply into the next client slot. Only the reply
// goroutine writes to the client, and it wakes only on upstream data; so
// when no forwarded reply is pending, the proxy sends its own PING (reply
// dropped) ahead of the synthetic reply to wake it in order. That costs one
// Redis round trip per refusal on an idle connection, and nothing on the
// hot path.
func (c *conn) reply(b []byte) {
	c.p.Stats.synthetic.Add(1)
	if c.up == nil { // pre-auth: no reply goroutine yet
		if _, err := c.cw.Write(b); err != nil {
			c.preAuthWriteErr = true
			return
		}
		if err := c.cw.Flush(); err != nil {
			c.preAuthWriteErr = true
		}
		return
	}
	c.mu.Lock()
	wake := c.fwd == 0
	if wake {
		c.q = append(c.q, slot{drop: true})
		c.fwd++
		c.account(slotCost)
	}
	c.q = append(c.q, slot{synth: b})
	c.account(slotCost + int64(len(b)))
	c.mu.Unlock()
	if wake {
		WriteCommand(c.uw, pingArgs)
	}
}

var pingArgs = strArgs("PING")

// forward queues a reply slot and writes args upstream (buffered).
func (c *conn) forward(args [][]byte, s slot) error {
	if c.revoked.Load() {
		c.releaseHeavy(s.heavyGate)
		c.p.releaseTxnBudget(s.heldPrincipal, s.held)
		if s.done != nil {
			s.done(Outcome{ConnID: c.id})
		}
		return errClose
	}
	c.mu.Lock()
	c.q = append(c.q, s)
	c.fwd++
	c.account(slotCost)
	over := c.overflow
	c.mu.Unlock()
	if over {
		return errOverflow
	}
	if c.revoked.Load() {
		return errClose // handle defer retires the queued slot as lost
	}
	return WriteCommand(c.uw, args)
}

func (c *conn) flushUpstream() error {
	if c.revoked.Load() {
		return errClose
	}
	return c.uw.Flush()
}

// slotCost is the estimated memory of one queued reply slot.
const slotCost = 96

var errOverflow = errors.New("respproxy: client is not reading its replies; pending-reply cap exceeded")

// account adds n bytes to the queue estimate (mu held). Negative n releases.
func (c *conn) account(n int64) {
	c.qBytes += n
	if n > 0 && (c.qBytes > c.p.cfg.MaxPendingBytes || len(c.q) > c.p.cfg.MaxPendingReplies) {
		c.overflow = true
	}
}

func (c *conn) overflowed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.overflow
}

// writeNoSlot writes a command whose replies are raw pub/sub messages
// (RESP2 subscribed mode).
func (c *conn) writeNoSlot(args [][]byte) error {
	if c.revoked.Load() {
		return errClose
	}
	return WriteCommand(c.uw, args)
}

func (c *conn) replyLoop() {
	for {
		if err := c.frame(); err != nil {
			if !c.p.closed.Load() && !errors.Is(err, net.ErrClosed) {
				c.p.markCrashFenceDirty()
			}
			if !isClosed(err) {
				c.p.Stats.protoErrors.Add(1)
				c.p.Logf("respproxy: conn %d: %v", c.id, err)
			}
			c.cw.Flush()
			return
		}
		if err := c.writeSynth(false); err != nil {
			return
		}
		if c.ur.Buffered() == 0 {
			if err := c.cw.Flush(); err != nil {
				return
			}
		}
	}
}

// writeSynth writes the proxy-made replies at the head of the queue.
func (c *conn) writeSynth(flush bool) error {
	wrote := false
	for {
		c.mu.Lock()
		if len(c.q) == 0 || c.q[0].synth == nil {
			c.mu.Unlock()
			break
		}
		b := c.q[0].synth
		c.q = c.q[1:]
		c.account(-(slotCost + int64(len(b))))
		c.mu.Unlock()
		if _, err := c.cw.Write(b); err != nil {
			return err
		}
		wrote = true
	}
	if wrote && flush {
		return c.cw.Flush()
	}
	return nil
}

var subKinds = map[string]string{
	"subscribe": "subscribe", "psubscribe": "psubscribe", "ssubscribe": "ssubscribe",
	"unsubscribe": "subscribe", "punsubscribe": "psubscribe", "sunsubscribe": "ssubscribe",
}

// tee copies one frame into c.teeBuf and parses it.
func (c *conn) tee() (FrameInfo, Value, error) {
	c.teeBuf.Reset()
	w := bufio.NewWriter(&c.teeBuf)
	info, err := CopyFrame(c.ur, w)
	if err != nil {
		return info, Value{}, err
	}
	w.Flush()
	v, err := ReadValue(bufio.NewReader(bytes.NewReader(c.teeBuf.Bytes())))
	return info, v, err
}

// frame relays one upstream frame to its slot.
func (c *conn) frame() error {
	b, err := c.ur.Peek(1)
	if err != nil {
		return err
	}
	c.mu.Lock()
	raw := c.raw
	c.mu.Unlock()
	if raw {
		_, err := CopyFrame(c.ur, c.cw)
		return err
	}
	if b[0] == '>' {
		_, v, err := c.tee()
		if err != nil {
			return err
		}
		c.pushFrame(v)
		c.p.Stats.replies.Add(1)
		_, err = c.cw.Write(c.teeBuf.Bytes())
		return err
	}
	c.mu.Lock()
	if len(c.q) == 0 || c.q[0].synth != nil {
		c.mu.Unlock()
		return fmt.Errorf("reply with no pending command (desync); closing")
	}
	s := c.q[0]
	c.q = c.q[1:]
	c.fwd--
	c.account(-slotCost)
	if s.toRaw {
		c.raw = true
	}
	c.mu.Unlock()
	dst := c.cw
	if s.drop {
		dst = c.discard
	}
	var info FrameInfo
	if s.strip > 0 || s.onExec != nil {
		var v Value
		info, v, err = c.tee()
		if err == nil && s.execCount > 0 && !((v.Type == '*' || v.Type == '_') && v.Null) {
			if v.Type != '*' || len(v.Elems) != s.execCount {
				err = errors.New("protected EXEC reply incomplete")
			} else {
				for _, item := range v.Elems {
					if item.Type == '-' {
						err = errors.New("protected EXEC had a command error")
					}
				}
				last := v.Elems[len(v.Elems)-1]
				if last.Type != '+' || string(last.Str) != "OK" {
					err = errors.New("protected EXEC receipt unconfirmed")
				}
			}
		}
		if err == nil && s.onExec != nil {
			s.onExec(v)
		}
		if err == nil {
			if s.strip > 0 && v.Type == '*' && !v.Null && len(v.Elems) >= s.strip {
				v.Elems = v.Elems[:len(v.Elems)-s.strip]
				err = EncodeValue(dst, v)
			} else {
				_, err = dst.Write(c.teeBuf.Bytes())
			}
		}
	} else if s.hook != nil {
		var v Value
		info, v, err = c.tee()
		if err == nil {
			s.hook(v)
			_, err = dst.Write(c.teeBuf.Bytes())
		}
	} else {
		info, err = CopyFrame(c.ur, dst)
	}
	if err != nil {
		c.releaseHeavy(s.heavyGate)
		c.p.releaseTxnBudget(s.heldPrincipal, s.held)
		if s.done != nil {
			s.done(Outcome{Forwarded: true, Lost: true, ConnID: c.id})
		}
		return err
	}
	c.releaseHeavy(s.heavyGate)
	c.p.releaseTxnBudget(s.heldPrincipal, s.held)
	c.p.Stats.replies.Add(1)
	if s.done != nil {
		committed := !info.IsError()
		if s.exec {
			committed = committed && !info.Null && info.Type == '*'
		}
		s.done(Outcome{Forwarded: true, Committed: committed, ConnID: c.id})
	}
	return nil
}

// pushFrame accounts a RESP3 push. A subscribe-family confirmation answers
// the SUBSCRIBE-family slot at the head of the queue; any other push is a
// message and owns no slot (review H8B-L1 #4: an error to SUBSCRIBE is a
// normal reply and lands in that slot, not the next command's).
func (c *conn) pushFrame(v Value) {
	if len(v.Elems) == 0 {
		return
	}
	kind := strings.ToLower(string(v.Elems[0].Str))
	base, ok := subKinds[kind]
	if !ok {
		return
	}
	set := c.subs[base]
	c.mu.Lock()
	if len(c.q) > 0 && c.q[0].synth == nil && c.q[0].sub == kind {
		h := &c.q[0]
		if h.subN < 0 {
			h.subN = max(len(set), 1)
		}
		h.subN--
		if h.subN <= 0 {
			c.q = c.q[1:]
			c.fwd--
			c.account(-slotCost)
		}
	}
	c.mu.Unlock()
	if len(v.Elems) < 2 || v.Elems[1].Null {
		return
	}
	ch := string(v.Elems[1].Str)
	if kind == base {
		if set == nil {
			set = map[string]bool{}
			c.subs[base] = set
		}
		set[ch] = true
	} else {
		delete(set, ch)
	}
}

func isClosed(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) ||
		strings.Contains(err.Error(), "connection reset") || strings.Contains(err.Error(), "broken pipe")
}

func errReply(msg string) []byte { return []byte("-" + msg + "\r\n") }

const wrongPass = "WRONGPASS invalid username-password pair or user is disabled."

func (c *conn) commandLoop() {
	for {
		c.shared = false
		args, err := ReadCommand(c.cr)
		c.shared = true
		if err != nil {
			if !isClosed(err) {
				c.p.Stats.protoErrors.Add(1)
				c.p.Logf("respproxy: conn %d command stream: %v", c.id, err)
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		if c.revoked.Load() {
			return // also catches commands already buffered before socket Close
		}
		if err := c.command(args); err != nil {
			if err != errClose {
				c.p.Logf("respproxy: conn %d: %v", c.id, err)
			}
			if err == errOverflow {
				c.p.Stats.overflowClosed.Add(1)
			}
			return
		}
		if c.overflowed() {
			c.p.Stats.overflowClosed.Add(1)
			c.p.Logf("respproxy: conn %d (%s): %v", c.id, c.remote, errOverflow)
			return
		}
		if c.cr.Buffered() == 0 {
			c.p.Stats.flushes.Add(1)
			if err := c.flushUpstream(); err != nil {
				return
			}
		}
	}
}

// roArgs forwards an allow-listed script as EVAL_RO / EVALSHA_RO so Redis
// itself refuses any write the body might attempt.
func roArgs(args [][]byte) [][]byte {
	out := append([][]byte(nil), args...)
	switch strings.ToUpper(string(args[0])) {
	case "EVAL":
		out[0] = []byte("EVAL_RO")
	case "EVALSHA":
		out[0] = []byte("EVALSHA_RO")
	}
	return out
}

// classify runs Classify with shared=false so a parser-only panic closes
// only this connection rather than the whole proxy.
func (c *conn) classify(args [][]byte) Command {
	c.shared = false
	info := Classify(args)
	if f := c.p.cfg.onClassify; f != nil {
		f(info.Name)
	}
	c.shared = true
	return info
}

func (c *conn) command(args [][]byte) error {
	if c.revoked.Load() || (!c.expires.IsZero() && !c.authOwner.Now().Before(c.expires)) {
		return errClose
	}
	p := c.p
	info := c.classify(args)
	ctx := "bare"
	if c.txn != nil {
		ctx = "txn"
	}
	c.cs.command(info, ctx)
	p.Stats.recordUnknown(info)
	name := info.Name
	if info.Script != "" {
		args = roArgs(args)
	}

	if c.subscribed {
		switch name {
		case "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE", "PING", "QUIT":
			return c.writeNoSlot(args)
		}
		p.Logf("respproxy: conn %d: %s on a RESP2 pub/sub connection; closing", c.id, name)
		return errClose
	}

	if c.txn != nil {
		return c.inTxn(args, info)
	}

	switch name {
	case "AUTH":
		c.auth(args)
		return nil
	case "HELLO":
		c.hello(args)
		return nil
	case "QUIT":
		return c.forward(args, slot{})
	case "SELECT":
		return c.selectDB(args, info)
	case "MULTI":
		c.txn = &txnState{}
		return c.forward(args, slot{})
	case "EXEC", "DISCARD": // without MULTI: Redis answers the error
		c.watched, c.watchedBytes = nil, 0
		return c.forward(args, slot{})
	case "WATCH":
		for _, a := range args[1:] {
			if len(c.watched) < 8192 && c.watchedBytes+len(a) <= maxWatchedBytes {
				c.watched = append(c.watched, string(a))
				c.watchedBytes += len(a)
			}
		}
		ack := make(chan struct{})
		c.watchAck = ack
		return c.forward(args, slot{hook: func(Value) { close(ack) }})
	case "UNWATCH":
		c.watched, c.watchedBytes = nil, 0
		return c.forward(args, slot{})
	case "CLIENT":
		if len(args) >= 3 && strings.EqualFold(string(args[1]), "SETNAME") {
			// The upstream name always identifies the principal.
			return c.forward(strArgs("CLIENT", "SETNAME", c.upstreamName()), slot{})
		}
	}
	switch info.Class {
	case ClassForbidden:
		// Refused in every mode: forwarding would break reply accounting
		// (CLIENT REPLY, MONITOR) or upstream identity (RESET).
		d := &Denial{Reason: ReasonAdminOnly, Detail: name + " breaks the proxy's reply stream"}
		p.Stats.recordDecision(DecDeny, d, *c.principal, c.newUnit(UnitBare, []Cmd{{Args: args, Info: info}}))
		c.reply(d.Reply())
		return nil
	case ClassLocal:
		c.local(args)
		return nil
	case ClassPubSub:
		return c.subscribe(args, name)
	}
	if !needsGate(info) {
		if info.Class == ClassRead {
			p.Stats.seen(info.Keys)
			if c.principal.Kind != KindAdmin && isHeavyRead(info.Name, info.Script) {
				gate, err := c.acquireHeavyRead()
				if err != nil {
					return err
				}
				return c.forward(args, slot{heavyGate: gate})
			}
		}
		return c.forward(args, slot{})
	}
	return c.gateBare(args, info)
}

// selectDB admits SELECT only to a configured DB (review H8B-L1 #7) and
// records the DB only once Redis answered +OK. The command goroutine waits
// for that reply so no later unit is decided under a DB the connection is
// not in.
func (c *conn) selectDB(args [][]byte, info Command) error {
	n := -1
	if len(args) == 2 {
		if v, err := strconv.Atoi(string(args[1])); err == nil && v >= 0 {
			n = v
		}
	}
	if n < 0 {
		return c.forward(args, slot{}) // Redis answers the syntax error
	}
	if c.principal.Kind != KindAdmin && !c.p.dbAllowed(n) { // every mode
		d := &Denial{Reason: ReasonAdminOnly, Detail: "SELECT " + strconv.Itoa(n) + ": not a configured DB"}
		c.p.Stats.recordDecision(DecDeny, d, *c.principal, c.newUnit(UnitBare, []Cmd{{Args: args, Info: info}}))
		c.reply(d.Reply())
		return nil
	}
	got := make(chan Value, 1)
	if err := c.forward(args, slot{hook: func(v Value) { got <- v }}); err != nil {
		return err
	}
	if err := c.flushUpstream(); err != nil {
		return err
	}
	t := time.NewTimer(selectTimeout)
	defer t.Stop()
	select {
	case v := <-got:
		if v.Type == '+' {
			c.db = n
		}
		return nil
	case <-t.C:
		c.p.Logf("respproxy: conn %d: no SELECT reply in %v; closing", c.id, selectTimeout)
		return errClose
	case <-c.dead:
		return errClose
	}
}

func (p *Proxy) dbAllowed(n int) bool {
	for _, d := range p.cfg.AllowedDBs {
		if d == n {
			return true
		}
	}
	return false
}

var queuedReply = []byte("+QUEUED\r\n")

func (c *conn) inTxn(args [][]byte, info Command) error {
	name := info.Name
	switch name {
	case "EXEC":
		return c.exec()
	case "DISCARD":
		c.dropHeld()
		discarded := c.txn.discarded
		c.txn = nil
		c.watched, c.watchedBytes = nil, 0
		if discarded {
			c.reply([]byte("+OK\r\n"))
			return nil
		}
		return c.forward(args, slot{})
	case "MULTI":
		if c.txn.discarded {
			c.reply(errReply("ERR MULTI calls can not be nested"))
			return nil
		}
		return c.forward(args, slot{})
	case "WATCH":
		if c.txn.discarded {
			c.reply(errReply("ERR WATCH inside MULTI is not allowed"))
			return nil
		}
		return c.forward(args, slot{})
	}
	switch {
	case name == "AUTH", name == "HELLO", name == "SELECT", name == "CLIENT", name == "QUIT",
		info.Class == ClassLocal, info.Class == ClassPubSub, info.Class == ClassForbidden:
		// These change connection state the proxy tracks, or are served
		// by the proxy; Redis would apply them at EXEC time, out of order
		// with the proxy's view. The transaction is refused at EXEC.
		if err := c.refuseTxn(name+" inside MULTI", ReasonUnknownKey); err != nil {
			return err
		}
		c.reply(errReply("ERR proxy: " + name + " is not allowed inside MULTI"))
		return nil
	}
	if c.txn.poison != "" {
		c.reply(queuedReply)
		return nil
	}
	if c.principal.Kind != KindAdmin {
		if why := txnReadDisallowed(name, info.Script); why != "" {
			if err := c.refuseTxn(why, ReasonAdminOnly); err != nil {
				return err
			}
			c.reply(errReply("ERR proxy: " + why))
			return nil
		}
		if info.Costly != "" {
			if err := c.refuseTxn(info.Costly, ReasonAdminOnly); err != nil {
				return err
			}
			c.reply(errReply("ERR proxy: " + info.Costly))
			return nil
		}
		if info.Class == ClassRead {
			c.txn.reads++
			if isHeavyRead(name, info.Script) {
				c.txn.heavyReads++
				if c.txn.heavyReads > c.p.cfg.MaxTxnHeavyReads {
					why := "too many heavy reads inside MULTI"
					if err := c.refuseTxn(why, ReasonAdminOnly); err != nil {
						return err
					}
					c.reply(errReply("ERR proxy: " + why))
					return nil
				}
			}
			if c.txn.reads > c.p.cfg.MaxTxnReads {
				why := "too many reads inside MULTI"
				if err := c.refuseTxn(why, ReasonAdminOnly); err != nil {
					return err
				}
				c.reply(errReply("ERR proxy: " + why))
				return nil
			}
		}
	}
	if why := c.hold(Cmd{Args: args, Info: info}); why != "" {
		if err := c.refuseTxn(why, ReasonUnknownKey); err != nil {
			return err
		}
		c.reply(errReply("ERR proxy: " + why))
		return nil
	}
	return c.forward(args, slot{})
}

// UpstreamName is the CLIENT SETNAME the proxy gives the upstream Redis
// connection of a client connection: "p:<principal>:<connID>". It is unique
// per client connection, so `CLIENT KILL ID`-free targeted kills
// (`CLIENT KILL ... ` after a CLIENT LIST lookup by this name) hit exactly one
// connection. Side connections are "p:-proxy-side".
func UpstreamName(principal string, connID uint64) string {
	return "p:" + principal + ":" + strconv.FormatUint(connID, 10)
}

func (c *conn) upstreamName() string { return UpstreamName(c.principal.Name, c.id) }

func (c *conn) newUnit(kind UnitKind, cmds []Cmd) *Unit {
	u := &Unit{Kind: kind, DB: c.db, Cmds: cmds, Mode: c.p.Mode(), ConnID: c.id, Remote: c.remote,
		wantAudit: c.p.auditOn() != nil} // no description while the log is off (a single-user volume)
	if c.principal != nil {
		u.UpstreamName = c.upstreamName()
		if c.principal.Kind == KindFarm {
			// PROXY-4: farm principals clean up their own un-trashed derivative
			// chunks directly; Mac principals continue to defer deleted-file
			// chunk GC to the background worker.
			prName := c.principal.Name
			u.ownsPendingDel = func(n uint64) bool { return c.p.Guard.ownsPendingDel(prName, n) }
		}
		if c.principal.Kind == KindMac || c.principal.Kind == KindAgent {
			// The current table, not the one of the AUTH: a grant change
			// applies to the next unit without a reconnect.
			t := c.p.Auth.table.Load()
			u.Person = t.PersonOf(c.principal.Name)
			u.unassigned = u.Person == nil && t.GrantsInForce()
		}
	}
	u.upstreamID = c.upID.Load
	u.inodeOwner = c.p.Guard.inodes.Owner
	u.inodeMark = c.p.inodeMark
	if kind == UnitTxn {
		u.beforeSide = c.confirmWatch
	}
	return u
}

// confirmWatch makes the connection's last WATCH reach Redis and waits for
// its reply, so a side read that follows is covered by the WATCH: any change
// after the read aborts the EXEC (review H8B-L1d #4).
func (c *conn) confirmWatch() error {
	ack := c.watchAck
	if ack == nil {
		return errors.New("no WATCH on this connection")
	}
	if err := c.flushUpstream(); err != nil {
		return err
	}
	t := time.NewTimer(selectTimeout)
	defer t.Stop()
	select {
	case <-ack:
		return nil
	case <-t.C:
		return errors.New("WATCH reply timed out")
	case <-c.dead:
		return errClose
	}
}

func writesOf(cmds []Cmd) []writeRec {
	var out []writeRec
	for _, cm := range cmds {
		if cm.Info.Class == ClassWrite {
			out = append(out, writeRec{cmd: cm.Info, args: cm.Args})
		}
	}
	return out
}

// decide runs the fence, the guard and, for project-scoped writes, the
// policy. It returns the refusal to apply (nil in observe mode, except for
// the fence), the verdict (whose Done must be honoured) and the guard
// effects to commit on admit.
func (c *conn) decide(u *Unit) (*Denial, Verdict, []guardEffect) {
	pr := *c.principal
	if c.p.fenced() {
		d := &Denial{Reason: ReasonProxyFenced, Detail: "singleton lease not renewed within its TTL"}
		c.p.Stats.recordDecision(DecDeny, d, pr, u)
		return d, Verdict{}, nil
	}
	// The command gate and key-class gate (Guard) refuse in EVERY mode:
	// passthrough and observe relax only the project-lease decision
	// (L5 review: in observe/passthrough a webdav principal ran FLUSHDB and
	// a Mac rewrote jmlease:v1:cfg).
	d, effects := c.p.Guard.Check(pr, u)
	if d == nil {
		d = accountingValueDenial(pr, u) // also every mode (accounting.go)
	}
	if e, ok := c.p.policy.(*LeaseEngine); ok && d == nil && (pr.Kind == KindAgent || c.p.Auth.table.Load().GrantsInForce()) {
		d = e.quotaScopeDenial(pr, u)
	}
	if d != nil {
		c.p.Stats.recordDecision(DecDeny, d, pr, u)
		return d, Verdict{}, nil
	}
	var v Verdict
	_, leaseEngine := c.p.policy.(*LeaseEngine)
	if pr.Kind == KindAgent && (!leaseEngine || u.Mode != ModeEnforce || u.DB != c.p.cfg.VolumeDB) {
		d = deny(ReasonNotGranted, "agent writes require the volume lease engine in enforce mode")
		c.p.Stats.recordDecision(DecDeny, d, pr, u)
		return d, Verdict{}, nil
	}
	if !leaseEngine {
		if d := clientCloneMarker(pr, u); d != nil {
			c.p.Stats.recordDecision(DecDeny, d, pr, u)
			return d, Verdict{}, nil
		}
	}
	if (len(u.Project) > 0 && (u.Mode != ModePassthrough || leaseEngine)) || (leaseEngine && changesDetached(u)) {
		if !c.revoked.Load() {
			c.uw.Flush() // Decide may wait on an earlier unit's Done
		}
		v = c.p.policy.Decide(pr, u)
		d = v.Deny
	}
	switch {
	case d == nil:
		c.cs.allow(pr)
	case (u.Mode == ModeObserve || u.Mode == ModePassthrough) && !enforcedInEveryMode(d.Reason):
		c.p.Stats.recordDecision(DecWouldDeny, d, pr, u)
		d = nil
	default:
		c.p.Stats.recordDecision(DecDeny, d, pr, u)
	}
	if d == nil {
		d = c.checkReplacements(u)
		if d != nil {
			c.p.Stats.recordDecision(DecDeny, d, pr, u)
		}
	}
	if d == nil && pr.Kind == KindAgent {
		if d = c.p.reserveAgentBytes(pr, u, effects, &v); d != nil {
			c.p.Stats.recordDecision(DecDeny, d, pr, u)
		}
	}
	return d, v, effects
}

func (c *conn) gateBare(args [][]byte, info Command) error {
	cmds := []Cmd{{Args: args, Info: info}}
	c.p.Stats.analyse("bare", writesOf(cmds))
	u := c.newUnit(UnitBare, cmds)
	d, v, effects := c.decide(u)
	done := v.Done
	if d == nil && allocatesIDCounter(u) {
		if err := c.p.ensureCrashFenceForAlloc(); err != nil {
			d = &Denial{Reason: ReasonProxyFenced, Detail: "crash fence not established: " + err.Error()}
			c.p.Stats.recordDecision(DecDeny, d, *c.principal, u)
		}
	}
	if d == nil {
		if done, d = c.auditStart(u, v.Done); d != nil {
			c.p.Stats.recordDecision(DecDeny, d, *c.principal, u)
		}
	}
	if d != nil {
		if v.Done != nil {
			v.Done(Outcome{ConnID: c.id})
		}
		c.auditRefused(u, d)
		c.reply(d.Reply())
		return nil
	}
	s := slot{done: c.p.commitOnSuccess(effects, done)}
	switch counter, n := Allocation(u); counter {
	case "nextsession":
		s.hook = c.p.sessionHook(c.principal.Name, n)
	case "nextchunk":
		s.hook = c.p.idHook(c.p.Guard.slices, "slice ids", c.principal.Name, n)
	case "nextinode":
		// The batch and its owner record are one script, so Redis (and its
		// AOF) holds both or neither. The reply is INCRBY's.
		args = strArgs("EVAL", inodeAllocLua, "3", string(args[1]), InodeOwnersKey, InodeMarkKey,
			strconv.FormatInt(n, 10), c.principal.Name)
		owner := c.principal.Name
		s.hook = func(v Value) {
			if v.Type == ':' && v.Int >= n {
				c.p.inodeOwners.remember(sliceRange{uint64(v.Int - n + 1), uint64(v.Int), owner})
			}
		}
	case "nextTrash":
		db := c.db
		s.hook = func(v Value) {
			if v.Type == ':' && v.Int > 0 {
				c.trashAlloc.Store(&trashAlloc{db: db, n: uint64(v.Int)})
			}
		}
	}
	if u.rewrite != nil {
		args = u.rewrite
	}
	return c.forward(args, s)
}

// commitOnSuccess applies the guard's learned state (own deleted-file and
// zero-ref records, ended sessions) only once Redis confirmed the unit: a
// WATCH-aborted, failed or lost EXEC leaves nothing recorded (review
// H8B-L1b).
func (p *Proxy) commitOnSuccess(effects []guardEffect, done func(Outcome)) func(Outcome) {
	if len(effects) == 0 {
		return done
	}
	return func(o Outcome) {
		if o.Committed && !o.Lost {
			p.Guard.Commit(effects)
		}
		if done != nil {
			done(o)
		}
	}
}

// idHook records the ids a principal's own INCRBY nextchunk or nextinode
// allocated: (R-n, R] for reply R (juicefs base.go:1658-1663 for slices;
// allocateInodes, base.go:1168, with incrCounter's +1, redis.go:419, for
// inodes).
func (p *Proxy) idHook(store IDOwners, what, owner string, n int64) func(Value) {
	return func(v Value) {
		if v.Type != ':' || v.Int < n {
			return
		}
		if err := store.Record(uint64(v.Int-n+1), uint64(v.Int), owner); err != nil {
			p.Logf("respproxy: %s %d..%d owner record for %s failed: %v", what, v.Int-n+1, v.Int, owner, err)
		}
	}
}

// sessionHook records the owner of the session ids a principal's own
// INCRBY nextsession allocated, before the client sees them.
func (p *Proxy) sessionHook(owner string, n int64) func(Value) {
	return func(v Value) {
		if v.Type != ':' {
			return
		}
		for sid := v.Int - n + 1; sid <= v.Int; sid++ {
			if sid <= 0 {
				continue
			}
			got, err := p.Guard.sessions.Claim(uint64(sid), owner)
			switch {
			case err != nil:
				p.Logf("respproxy: session %d owner record for %s failed: %v", sid, owner, err)
			case got != owner:
				p.Logf("respproxy: session %d already owned by %s; %s cannot use it", sid, got, owner)
			}
		}
	}
}

func atLeast(a *atomic.Int64, v int64) {
	for {
		cur := a.Load()
		if v <= cur || a.CompareAndSwap(cur, v) {
			return
		}
	}
}

// exec decides a whole MULTI body. EXEC was held back; on refusal the proxy
// sends DISCARD upstream (its +OK is dropped) and puts the refusal in the
// EXEC slot, so the WATCHed keys and every queued write stay untouched.
func (c *conn) exec() error {
	t := c.txn
	c.txn = nil
	watched := c.watched
	c.watched, c.watchedBytes = nil, 0
	atLeast(&c.p.Stats.txnMaxCmds, int64(len(t.cmds)))
	atLeast(&c.p.Stats.txnMaxBytes, t.bytes)
	c.p.Stats.analyse("txn", writesOf(t.cmds))
	u := c.newUnit(UnitTxn, t.cmds)
	u.Watched = watched
	if a := c.trashAlloc.Swap(nil); a != nil && a.db == c.db {
		u.TrashAlloc = a.n // one txn only: the next trash directory needs a new INCR
	}

	// Pace EXECs that contain heavy reads (Form A3 inside MULTI) BEFORE
	// decide() so lease locks are never held while waiting for a slot.
	var heavyGate *heavyGate
	releaseHeavy := func() {
		if heavyGate != nil {
			c.releaseHeavy(heavyGate)
			heavyGate = nil
		}
	}
	if t.poison == "" && c.principal.Kind != KindAdmin && t.heavyReads > 0 {
		var err error
		heavyGate, err = c.acquireHeavyRead()
		if err != nil {
			c.p.releaseTxnBudget(t.chargedPrincipal, t.charged)
			return err
		}
	}

	var d *Denial
	var v Verdict
	var effects []guardEffect
	if t.poison != "" {
		reason := t.poisonReason
		if reason == "" {
			reason = ReasonUnknownKey
		}
		d = &Denial{Reason: reason, Detail: t.poison}
		c.p.Stats.recordDecision(DecDeny, d, *c.principal, u)
	} else {
		d, v, effects = c.decide(u)
	}
	done := v.Done
	if d == nil && allocatesIDCounter(u) {
		if err := c.p.ensureCrashFenceForAlloc(); err != nil {
			d = &Denial{Reason: ReasonProxyFenced, Detail: "crash fence not established: " + err.Error()}
			c.p.Stats.recordDecision(DecDeny, d, *c.principal, u)
		}
	}
	if d == nil {
		if done, d = c.auditStart(u, v.Done); d != nil {
			c.p.Stats.recordDecision(DecDeny, d, *c.principal, u)
		}
	}
	if d != nil {
		releaseHeavy()
		if v.Done != nil {
			v.Done(Outcome{ConnID: c.id})
		}
		c.auditRefused(u, d)
		c.p.releaseTxnBudget(t.chargedPrincipal, t.charged)
		if !t.discarded {
			c.p.Stats.discards.Add(1)
			if err := c.forward(strArgs("DISCARD"), slot{drop: true}); err != nil {
				return err
			}
		}
		c.reply(d.Reply())
		return nil
	}
	held, heldPrincipal := t.charged, t.chargedPrincipal
	releaseHeld := func() {
		if held > 0 {
			c.p.releaseTxnBudget(heldPrincipal, held)
			held = 0
		}
	}
	// First links of self-allocated slices: set their used bits in the SAME
	// MULTI, so the bit is set exactly when the link commits. The appended
	// commands' QUEUED replies are dropped and their EXEC results stripped.
	var extra int
	for _, e := range effects {
		for _, id := range e.sliceUsed {
			if err := c.forward(strArgs("SETBIT", UsedBitKey(id), strconv.FormatUint(UsedBitOffset(id), 10), "1"), slot{drop: true}); err != nil {
				releaseHeavy()
				releaseHeld()
				return err
			}
			extra++
		}
	}
	if u.replacementReceipt != nil {
		if err := c.forward(u.replacementReceipt, slot{drop: true}); err != nil {
			releaseHeavy()
			releaseHeld()
			if done != nil {
				done(Outcome{Forwarded: true, Lost: true, ConnID: c.id})
			}
			return err
		}
		extra++
	}
	es := slot{exec: true, strip: extra, done: c.p.commitOnSuccess(effects, done), held: held, heldPrincipal: heldPrincipal, heavyGate: heavyGate}
	heavyGate = nil
	if u.replacementReceipt != nil {
		es.execCount = len(u.Cmds) + extra
	}
	// Remember sliceRef fields this txn takes below zero (from the EXEC
	// results), so juicefs's following bare HDEL of them is the
	// principal's own drop (Guard.ownSliceDrop).
	type decr struct {
		i int
		f string
	}
	var decs []decr
	for i, cm := range u.Cmds {
		if cm.Info.Name == "HINCRBY" && len(cm.Args) == 4 && string(cm.Args[1]) == "sliceRef" {
			if n, ok := RedisInt(cm.Args[3]); ok && n < 0 {
				decs = append(decs, decr{i, string(cm.Args[2])})
			}
		}
	}
	if len(decs) > 0 && c.principal.Kind != KindBG && c.principal.Kind != KindAdmin {
		pr := *c.principal
		es.onExec = func(v Value) {
			if v.Type != '*' || v.Null {
				return
			}
			for _, d := range decs {
				if d.i < len(v.Elems) && v.Elems[d.i].Type == ':' && v.Elems[d.i].Int < 0 {
					c.p.Guard.NoteDropped(pr, d.f)
				}
			}
		}
	}
	return c.forward(strArgs("EXEC"), es)
}

// auth handles AUTH [user] pass. It returns false only when the connection
// must close (upstream unavailable on first login).
func (c *conn) auth(args [][]byte) bool {
	var user, pass string
	switch len(args) {
	case 2:
		user, pass = "default", string(args[1])
	case 3:
		user, pass = string(args[1]), string(args[2])
	default:
		c.reply(errReply("ERR wrong number of arguments for 'auth' command"))
		return true
	}
	if !c.authenticate(user, pass) {
		return true
	}
	if !c.ensureUpstream() {
		return false
	}
	if err := c.forward(strArgs("CLIENT", "SETNAME", c.upstreamName()), slot{drop: true}); err != nil {
		return false
	}
	c.reply([]byte("+OK\r\n"))
	return true
}

func (c *conn) ensureUpstream() bool {
	if c.up != nil {
		return true
	}
	if err := c.startUpstream(); err != nil {
		c.p.Logf("respproxy: conn %d: dial upstream: %v", c.id, err)
		c.cw.WriteString("-ERR proxy: metadata server unavailable\r\n")
		c.cw.Flush()
		return false
	}
	// Its reply precedes every later reply on this connection, so it is
	// stored before any WATCH the client sends is confirmed (beforeSide).
	return c.forward(strArgs("CLIENT", "ID"), slot{drop: true, hook: func(v Value) {
		if v.Type == ':' && v.Int > 0 {
			c.upID.Store(uint64(v.Int))
		}
	}}) == nil
}

// authenticate checks credentials and, on failure, replies WRONGPASS. A
// failed re-AUTH keeps the connection's current principal.
func (c *conn) authenticate(user, pass string) bool {
	a := c.authOwner
	if a == nil {
		a = c.p.Auth
	}
	ticket, res := a.authenticateTicket(c.remote, user, pass)
	switch res {
	case AuthOK:
		if a.bind(c, ticket) {
			c.p.Stats.authOK.Add(1)
			return true
		}
		c.p.Stats.authBad.Add(1)
	case AuthThrottled:
		c.p.Stats.authThrottled.Add(1)
		c.p.Logf("respproxy: AUTH throttled user=%q remote=%s", sanitizeToken(user), c.remote)
	default:
		c.p.Stats.authBad.Add(1)
		c.p.Logf("respproxy: AUTH failed user=%q remote=%s", sanitizeToken(user), c.remote)
	}
	c.reply(errReply(wrongPass))
	return false
}

// hello handles HELLO [protover [AUTH user pass] [SETNAME name]]. AUTH is
// checked by the proxy and never forwarded; the upstream connection is
// already authenticated as the proxy. The client's SETNAME is replaced by
// p:<principal>. Returns false only when the connection must close.
func (c *conn) hello(args [][]byte) bool {
	ver := ""
	i := 1
	if len(args) > 1 {
		ver = string(args[1])
		i = 2
		if ver != "2" && ver != "3" {
			c.reply(errReply("NOPROTO unsupported protocol version"))
			return true
		}
	}
	var user, pass string
	hasAuth := false
	for i < len(args) {
		switch strings.ToUpper(string(args[i])) {
		case "AUTH":
			if i+2 >= len(args) {
				c.reply(errReply("ERR Syntax error in HELLO option 'auth'"))
				return true
			}
			user, pass, hasAuth = string(args[i+1]), string(args[i+2]), true
			i += 3
		case "SETNAME":
			if i+1 >= len(args) {
				c.reply(errReply("ERR Syntax error in HELLO option 'setname'"))
				return true
			}
			i += 2
		default:
			c.reply(errReply("ERR Syntax error in HELLO option"))
			return true
		}
	}
	if hasAuth {
		if !c.authenticate(user, pass) {
			return true
		}
	} else if c.principal == nil {
		c.p.Stats.unauthRefused.Add(1)
		c.reply((&Denial{Reason: ReasonAuthRequired}).Reply())
		return true
	}
	if !c.ensureUpstream() {
		return false
	}
	if ver == "" {
		return c.forward(strArgs("HELLO"), slot{}) == nil
	}
	c.resp3 = ver == "3"
	return c.forward(strArgs("HELLO", ver, "SETNAME", c.upstreamName()), slot{}) == nil
}

func (c *conn) subscribe(args [][]byte, name string) error {
	if name == "PUBSUB" {
		return c.forward(args, slot{})
	}
	if c.resp3 {
		// RESP3: confirmations arrive as push frames (pushFrame pairs them
		// with this slot); an error arrives as this slot's normal reply.
		kind := strings.ToLower(name)
		n := len(args) - 1
		if n == 0 && strings.Contains(kind, "unsubscribe") {
			n = -1
		}
		return c.forward(args, slot{sub: kind, subN: n})
	}
	// RESP2: the connection becomes a pub/sub stream for good. (If Redis
	// refuses the SUBSCRIBE, any later non-pub/sub command closes it.)
	c.subscribed = true
	return c.forward(args, slot{toRaw: true})
}

func (c *conn) local(args [][]byte) {
	if c.p.fenced() {
		c.reply((&Denial{Reason: ReasonProxyFenced, Detail: "singleton ownership proof lost"}).Reply())
		return
	}
	if len(args) >= 2 && strings.EqualFold(string(args[0]), "JM.LEASE") && strings.EqualFold(string(args[1]), "REPLACEMENT_CAPABILITIES") {
		if len(args) != 2 {
			c.reply(errFrame("REPLACEMENT_CAPABILITIES takes no arguments"))
			return
		}
		if err := c.flushUpstream(); err != nil {
			c.reply(errFrame("upstream unavailable"))
			return
		}
		c.reply(c.replacementCapabilities())
		return
	}
	if len(args) >= 2 && strings.EqualFold(string(args[0]), "JM.LEASE") && strings.EqualFold(string(args[1]), "CHECK_REPLACE") {
		e, ok := c.p.policy.(*LeaseEngine)
		if !ok || c.p.Mode() != ModeEnforce || !c.p.cfg.Singleton || len(args) != 5 {
			c.reply(errFrame("CHECK_REPLACE requires enforcing singleton lease service and project/accepted/current epochs"))
			return
		}
		if err := c.flushUpstream(); err != nil {
			c.reply(errFrame("upstream unavailable"))
			return
		}
		c.reply(e.checkReplacementHistory(*c.principal, c.db, c.p.Incarnation(), args[2:]))
		return
	}
	if len(args) >= 2 && strings.EqualFold(string(args[0]), "JM.LEASE") && strings.EqualFold(string(args[1]), "ARM_REPLACE") {
		e, ok := c.p.policy.(*LeaseEngine)
		if !ok || c.p.Mode() != ModeEnforce || !c.p.cfg.Singleton || (len(args) != 3 && len(args) != 4) {
			c.reply(errFrame("ARM_REPLACE requires enforcing singleton lease service, one record and optional exact prior record"))
			return
		}
		if err := c.flushUpstream(); err != nil {
			c.reply(errFrame("upstream unavailable"))
			return
		}
		var required []byte
		if len(args) == 4 {
			required = args[3]
			if len(required) == 0 {
				c.reply(errFrame("expected replacement record must be nonempty"))
				return
			}
		}
		c.reply(e.armReplacement(*c.principal, c.db, c.p.Incarnation(), args[2], required))
		return
	}
	if h, ok := c.p.policy.(LocalHandler); ok {
		c.reply(h.HandleLocal(*c.principal, c.db, args))
		return
	}
	c.reply(errReply("ERR unknown command '" + sanitizeToken(string(args[0])) + "' (no lease service in this proxy)"))
}

// ---------------------------------------------------------------------------
// Proxy-owned stores on side connections.

// SessionOwnersKey maps juicefs session id -> principal (plan §1.2 table,
// proxy-owned; clients cannot write jmlease:*).
const SessionOwnersKey = "jmlease:v1:sess"

type redisSessions struct {
	p     *Proxy
	mu    sync.Mutex
	cache map[uint64]string
}

func (s *redisSessions) Owner(sid uint64) (string, bool, error) {
	s.mu.Lock()
	o, ok := s.cache[sid]
	s.mu.Unlock()
	if ok {
		return o, true, nil
	}
	v, err := s.p.side.Do(s.p.cfg.VolumeDB, strArgs("HGET", SessionOwnersKey, strconv.FormatUint(sid, 10))...)
	if err == nil {
		err = v.Err()
	}
	if err != nil {
		return "", false, err
	}
	if v.Null {
		return "", false, nil
	}
	s.remember(sid, string(v.Str))
	return string(v.Str), true, nil
}

func (s *redisSessions) remember(sid uint64, owner string) {
	s.mu.Lock()
	if len(s.cache) > 100000 {
		s.cache = map[uint64]string{}
	}
	s.cache[sid] = owner
	s.mu.Unlock()
}

func (s *redisSessions) Claim(sid uint64, owner string) (string, error) {
	f := strconv.FormatUint(sid, 10)
	v, err := s.p.side.Do(s.p.cfg.VolumeDB, strArgs("HSETNX", SessionOwnersKey, f, owner)...)
	if err == nil {
		err = v.Err()
	}
	if err != nil {
		return "", err
	}
	got, ok, err := s.Owner(sid)
	if err != nil || !ok {
		return "", fmt.Errorf("session %d: owner unreadable after claim: %v", sid, err)
	}
	return got, nil
}

func (s *redisSessions) Release(sids []uint64) error {
	args := strArgs("HDEL", SessionOwnersKey)
	s.mu.Lock()
	for _, sid := range sids {
		delete(s.cache, sid)
		args = append(args, []byte(strconv.FormatUint(sid, 10)))
	}
	s.mu.Unlock()
	v, err := s.p.side.Do(s.p.cfg.VolumeDB, args...)
	if err == nil {
		err = v.Err()
	}
	return err
}

// SliceOwnersKey is a ZSET of allocated slice-id ranges: score = last id
// of the range, member = "<first>:<last>:<principal>". Ranges are disjoint
// because nextchunk only increases. One entry per 4096 slices written.
const SliceOwnersKey = "jmlease:v1:slices"

// InodeOwnersKey is the same for inode numbers (nextinode batches).
const InodeOwnersKey = "jmlease:v1:inodes"

// InodeMarkKey holds nextinode as it was when the proxy began recording
// inode batches. It is set once, before the first recorded batch, and never
// changed: every number at or below it was handed out before recording
// began, every number above it by a recorded INCRBY.
const InodeMarkKey = "jmlease:v1:inodes:mark"

// inodeMarkLua: KEYS nextinode, mark. Sets the mark from nextinode if it is
// not set yet, and returns it.
const inodeMarkLua = `if redis.call('EXISTS', KEYS[2]) == 0 then
  redis.call('SET', KEYS[2], redis.call('GET', KEYS[1]) or '0')
end
return redis.call('GET', KEYS[2])`

// inodeAllocLua: KEYS nextinode, owners, mark; ARGV n, owner. A juicefs
// inode batch (INCRBY nextinode n) recorded as owner's in the same script,
// merged with owner's range ending just below it; the mark is set first if
// it is not set yet. Returns the INCRBY reply.
const inodeAllocLua = `if redis.call('EXISTS', KEYS[3]) == 0 then
  redis.call('SET', KEYS[3], redis.call('GET', KEYS[1]) or '0')
end
local hi = redis.call('INCRBY', KEYS[1], ARGV[1])
local lo = hi - tonumber(ARGV[1]) + 1
local owner = ARGV[2]
local prev = redis.call('ZRANGE', KEYS[2], lo - 1, lo - 1, 'BYSCORE')
for _, m in ipairs(prev) do
  local plo, phi, pown = string.match(m, '^(%d+):(%d+):(.+)$')
  if pown == owner and tonumber(phi) + 1 == lo then
    redis.call('ZREM', KEYS[2], m)
    lo = tonumber(plo)
  end
end
redis.call('ZADD', KEYS[2], hi, string.format('%.0f', lo) .. ':' .. string.format('%.0f', hi) .. ':' .. owner)
return hi`

// inodeMark returns InodeMarkKey, setting it from nextinode if this is the
// first time recording needs it.
func (p *Proxy) inodeMark() (uint64, error) {
	p.inodeMarkMu.Lock()
	defer p.inodeMarkMu.Unlock()
	if p.inodeMarkOK {
		return p.inodeMarkV, nil
	}
	v, err := p.side.Do(p.cfg.VolumeDB, strArgs("EVAL", inodeMarkLua, "2", "nextinode", InodeMarkKey)...)
	if err == nil {
		err = v.Err()
	}
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(string(v.Str), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %q", InodeMarkKey, v.Str)
	}
	p.inodeMarkV, p.inodeMarkOK = n, true
	return n, nil
}

// redisRanges persists id-range ownership in a ZSET shaped like
// SliceOwnersKey; memory holds only a bounded cache of recent ranges (a
// principal writes from its current batch).
type redisRanges struct {
	p     *Proxy
	key   string
	mu    sync.Mutex
	cache []sliceRange // most recent last; bounded
}

// redisSlices is slice-id ownership plus each slice's used bit.
type redisSlices struct {
	redisRanges
	used map[uint64]bool // guarded by mu
}

const sliceCacheMax = 1024

// mergeRangeLua: ARGV lo, hi, owner. If the range ending at lo-1 belongs to
// owner, replace it with lo'..hi; else add lo..hi.
const mergeRangeLua = `local lo, hi, owner = ARGV[1], ARGV[2], ARGV[3]
local prev = redis.call('ZRANGE', KEYS[1], tonumber(lo) - 1, tonumber(lo) - 1, 'BYSCORE')
for _, m in ipairs(prev) do
  local plo, phi, pown = string.match(m, '^(%d+):(%d+):(.+)$')
  if pown == owner and tonumber(phi) + 1 == tonumber(lo) then
    redis.call('ZREM', KEYS[1], m)
    lo = plo
  end
end
return redis.call('ZADD', KEYS[1], hi, lo .. ':' .. hi .. ':' .. owner)`

func (s *redisRanges) remember(r sliceRange) {
	s.mu.Lock()
	if len(s.cache) >= sliceCacheMax {
		s.cache = append(s.cache[:0], s.cache[len(s.cache)/2:]...)
	}
	s.cache = append(s.cache, r)
	s.mu.Unlock()
}

func (s *redisRanges) Owner(id uint64) (string, bool, error) {
	s.mu.Lock()
	for i := len(s.cache) - 1; i >= 0; i-- {
		if r := s.cache[i]; id >= r.lo && id <= r.hi {
			s.mu.Unlock()
			return r.owner, true, nil
		}
	}
	s.mu.Unlock()
	v, err := s.p.side.Do(s.p.cfg.VolumeDB, strArgs("ZRANGE", s.key, strconv.FormatUint(id, 10), "+inf", "BYSCORE", "LIMIT", "0", "1")...)
	if err == nil {
		err = v.Err()
	}
	if err != nil {
		return "", false, err
	}
	if len(v.Elems) == 0 {
		return "", false, nil
	}
	parts := strings.SplitN(string(v.Elems[0].Str), ":", 3)
	if len(parts) != 3 {
		return "", false, fmt.Errorf("bad %s member %q", s.key, v.Elems[0].Str)
	}
	lo, e1 := strconv.ParseUint(parts[0], 10, 64)
	hi, e2 := strconv.ParseUint(parts[1], 10, 64)
	if e1 != nil || e2 != nil || id < lo || id > hi {
		return "", false, nil
	}
	s.remember(sliceRange{lo, hi, parts[2]})
	return parts[2], true, nil
}

func (s *redisRanges) Record(lo, hi uint64, owner string) error {
	s.remember(sliceRange{lo, hi, owner})
	// Merge with the owner's range ending at lo-1 (consecutive batches of
	// one writer), so a busy single-writer volume stays one entry.
	v, err := s.p.side.Do(s.p.cfg.VolumeDB, strArgs("EVAL", mergeRangeLua, "1", s.key,
		strconv.FormatUint(lo, 10), strconv.FormatUint(hi, 10), owner)...)
	if err == nil {
		err = v.Err()
	}
	return err
}

func (s *redisSlices) Used(id uint64) (bool, error) {
	s.mu.Lock()
	if v, ok := s.used[id]; ok {
		s.mu.Unlock()
		return v, nil
	}
	s.mu.Unlock()
	v, err := s.p.side.Do(s.p.cfg.VolumeDB, strArgs("GETBIT", UsedBitKey(id), strconv.FormatUint(UsedBitOffset(id), 10))...)
	if err == nil {
		err = v.Err()
	}
	if err != nil {
		return false, err
	}
	used := v.Int == 1
	if used { // only the proxy sets bits, and it updates this cache when it does
		s.cacheUsed(id)
	}
	return used, nil
}

func (s *redisSlices) cacheUsed(id uint64) {
	s.mu.Lock()
	if s.used == nil || len(s.used) > 1_000_000 {
		s.used = map[uint64]bool{}
	}
	s.used[id] = true
	s.mu.Unlock()
}

func (s *redisSlices) MarkUsed(ids []uint64, persist bool) error {
	for _, id := range ids {
		s.cacheUsed(id)
		if persist {
			v, err := s.p.side.Do(s.p.cfg.VolumeDB, strArgs("SETBIT", UsedBitKey(id), strconv.FormatUint(UsedBitOffset(id), 10), "1")...)
			if err == nil {
				err = v.Err()
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type sideCounters struct{ p *Proxy }

func (s sideCounters) Counter(db int, key string) (int64, error) {
	v, err := s.p.side.Do(db, strArgs("GET", key)...)
	if err == nil {
		err = v.Err()
	}
	if err != nil || v.Null {
		return 0, err
	}
	return strconv.ParseInt(string(v.Str), 10, 64)
}

type sideChunks struct{ p *Proxy }

func (s sideChunks) ChunkElems(db int, key string) ([][]byte, error) {
	v, err := s.p.side.Do(db, strArgs("LRANGE", key, "0", "-1")...)
	if err == nil {
		err = v.Err()
	}
	if err != nil {
		return nil, err
	}
	out := make([][]byte, 0, len(v.Elems))
	for _, e := range v.Elems {
		out = append(out, e.Str)
	}
	return out, nil
}

// SidePool is a small pool of proxy-owned, authenticated upstream
// connections for side reads and proxy bookkeeping. It never shares a
// connection with a client.
type SidePool struct {
	dial           func() (net.Conn, *bufio.Reader, error)
	dialWithCtx    func(context.Context) (net.Conn, *bufio.Reader, error)
	max            int
	onTransportErr func()

	mu     sync.Mutex
	idle   []*sideConn
	closed bool
}

type sideConn struct {
	c  net.Conn
	r  *bufio.Reader
	w  *bufio.Writer
	db int
}

// runWithCancel executes fn on c and closes c immediately if ctx is cancelled
// while fn is blocked in I/O. The watcher goroutine joins before returning.
func runWithCancel(ctx context.Context, c net.Conn, fn func() error) error {
	if ctx.Done() == nil {
		return fn()
	}
	if err := ctx.Err(); err != nil {
		c.Close()
		return err
	}
	done := make(chan struct{})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		select {
		case <-done:
		case <-ctx.Done():
			c.Close()
		}
	}()
	err := fn()
	close(done)
	<-exited
	if err == nil && ctx.Err() != nil {
		c.Close()
		return ctx.Err()
	}
	return err
}

func (sp *SidePool) get() (*sideConn, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sideTimeout)
	defer cancel()
	return sp.getCtx(ctx)
}

func (sp *SidePool) getCtx(ctx context.Context) (*sideConn, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	sp.mu.Lock()
	if sp.closed {
		sp.mu.Unlock()
		return nil, false, errors.New("respproxy: side pool closed")
	}
	if n := len(sp.idle); n > 0 {
		sc := sp.idle[n-1]
		sp.idle = sp.idle[:n-1]
		sp.mu.Unlock()
		return sc, true, nil
	}
	sp.mu.Unlock()
	sc, err := sp.dialFreshCtx(ctx)
	return sc, false, err
}

func (sp *SidePool) dialFreshCtx(ctx context.Context) (*sideConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sp.mu.Lock()
	closed := sp.closed
	sp.mu.Unlock()
	if closed {
		return nil, errors.New("respproxy: side pool closed")
	}
	var (
		c   net.Conn
		r   *bufio.Reader
		err error
	)
	if sp.dial != nil {
		c, r, err = sp.dial()
	} else {
		c, r, err = sp.dialWithCtx(ctx)
	}
	if err != nil {
		return nil, err
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(sideTimeout)
	}
	sc := &sideConn{c: c, r: r, w: bufio.NewWriter(c)}
	if err := runWithCancel(ctx, c, func() error {
		return sc.roundTripDeadline(strArgs("CLIENT", "SETNAME", "p:-proxy-side"), nil, deadline)
	}); err != nil {
		c.Close()
		return nil, err
	}
	return sc, nil
}

func (sp *SidePool) drainIdle() {
	sp.mu.Lock()
	idle := sp.idle
	sp.idle = nil
	sp.mu.Unlock()
	for _, sc := range idle {
		sc.c.Close()
	}
}

func (sp *SidePool) put(sc *sideConn) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	if sp.closed || len(sp.idle) >= sp.max {
		sc.c.Close()
		return
	}
	sp.idle = append(sp.idle, sc)
}

func (sc *sideConn) roundTripDeadline(args [][]byte, out *Value, deadline time.Time) error {
	sc.c.SetDeadline(deadline)
	if err := WriteCommand(sc.w, args); err != nil {
		return err
	}
	if err := sc.w.Flush(); err != nil {
		return err
	}
	v, err := ReadValue(sc.r)
	if err != nil {
		return err
	}
	if out != nil {
		*out = v
	}
	return nil
}

func (sp *SidePool) doOn(sc *sideConn, db int, args [][]byte) (Value, bool, error) {
	return sp.doOnDeadline(sc, db, args, time.Now().Add(sideTimeout))
}

func (sp *SidePool) doOnDeadline(sc *sideConn, db int, args [][]byte, deadline time.Time) (Value, bool, error) {
	if sc.db != db {
		var v Value
		if err := sc.roundTripDeadline(strArgs("SELECT", strconv.Itoa(db)), &v, deadline); err != nil {
			return Value{}, true, err
		}
		if rerr := v.Err(); rerr != nil {
			return Value{}, false, rerr
		}
		sc.db = db
	}
	var v Value
	if err := sc.roundTripDeadline(args, &v, deadline); err != nil {
		return Value{}, true, err
	}
	return v, false, nil
}

// Do runs one command on DB db with sideTimeout.
func (sp *SidePool) Do(db int, args ...[]byte) (Value, error) {
	return sp.DoTimeout(db, sideTimeout, args...)
}

// DoTimeout runs one command on DB db bounded by timeout and returns its reply.
// A Redis error reply is returned as a Value (check Value.Err); err is a
// transport failure. If an idle pooled socket fails with a transport error
// while time remains before the deadline (e.g. EOF/RST after Redis restarts),
// stale idle sockets are discarded and the command is retried once on a fresh
// dial within the same deadline.
func (sp *SidePool) DoTimeout(db int, timeout time.Duration, args ...[]byte) (Value, error) {
	return sp.DoTimeoutCancel(db, timeout, nil, args...)
}

// DoTimeoutCancel is DoTimeout with an optional cancellation channel: if cancel
// closes while dialing, authenticating, setting the client name, or running an
// RPC, the active operation is cancelled immediately so shutdown does not wait
// for a slow-Redis renewal deadline.
func (sp *SidePool) DoTimeoutCancel(db int, timeout time.Duration, cancel <-chan struct{}, args ...[]byte) (Value, error) {
	return sp.doWithRetry(db, timeout, cancel, true, args...)
}

// A transport error can mean Redis committed but the reply was lost.
// Non-idempotent budget adjustments must never be replayed.
func (sp *SidePool) doWithRetry(db int, timeout time.Duration, cancel <-chan struct{}, retry bool, args ...[]byte) (Value, error) {
	if timeout <= 0 {
		timeout = sideTimeout
	}
	deadline := time.Now().Add(timeout)
	ctx, ctxCancel := context.WithDeadline(context.Background(), deadline)
	defer ctxCancel()
	if cancel != nil {
		select {
		case <-cancel:
			ctxCancel()
			return Value{}, ctx.Err()
		default:
		}
		stopWatch := make(chan struct{})
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			select {
			case <-stopWatch:
			case <-cancel:
				ctxCancel()
			}
		}()
		defer func() {
			close(stopWatch)
			<-watchDone
		}()
	}
	run := func(sc *sideConn) (Value, bool, error) {
		var (
			v            Value
			transportErr bool
		)
		err := runWithCancel(ctx, sc.c, func() error {
			var err error
			v, transportErr, err = sp.doOnDeadline(sc, db, args, deadline)
			return err
		})
		return v, transportErr, err
	}
	sc, fromIdle, err := sp.getCtx(ctx)
	if err != nil {
		return Value{}, err
	}
	v, transportErr, err := run(sc)
	if err == nil {
		if ctx.Err() != nil {
			sc.c.Close()
			return v, nil
		}
		sp.put(sc)
		return v, nil
	}
	sc.c.Close()
	if transportErr && sp.onTransportErr != nil {
		sp.onTransportErr()
	}
	if !retry || ctx.Err() != nil || !transportErr || !fromIdle || time.Until(deadline) <= 0 {
		return Value{}, err
	}
	sp.drainIdle()
	sc, err = sp.dialFreshCtx(ctx)
	if err != nil {
		return Value{}, err
	}
	v, transportErr, err = run(sc)
	if err != nil {
		sc.c.Close()
		if transportErr && sp.onTransportErr != nil {
			sp.onTransportErr()
		}
		return Value{}, err
	}
	if ctx.Err() != nil {
		sc.c.Close()
		return v, nil
	}
	sp.put(sc)
	return v, nil
}

// Close closes idle side connections.
func (sp *SidePool) Close() {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.closed = true
	for _, sc := range sp.idle {
		sc.c.Close()
	}
	sp.idle = nil
}
