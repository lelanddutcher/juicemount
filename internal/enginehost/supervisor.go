package enginehost

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// ObjectKey is this Mac's object-store key. It goes to the helper through
// the private pipe only.
type ObjectKey struct {
	AccessKey string
	SecretKey string
}

// Config configures a Supervisor. Zero durations take the design's values
// (engine-direct design 2.4–2.7).
type Config struct {
	Bin  string   // the bundled juicefs
	Args []string // after the binary: "jm-engine", META-URL (no password), flags
	Env  []string // the child's whole environment (no secrets)

	MetaPassword string    // Redis password: start message only
	ObjectKey    ObjectKey // object key: start message only

	// Direct enables standalone zero-macFUSE engine-direct mode (--jm-direct).
	// New and StartShadow always force Direct=false; use StartDirect to launch
	// a direct helper.
	Direct           bool
	ReadOnly         bool     // pass --read-only when Direct is true
	CacheDir         string   // pass --cache-dir when non-empty and Direct is true
	CacheSizeMB      int      // pass --cache-size <N> (MiB) when > 0 and Direct is true
	FreeSpaceRatio   string   // pass --free-space-ratio when non-empty and Direct is true
	BucketOverride   string   // pass --bucket when non-empty and Direct is true
	NoReadCompaction bool     // pass --no-read-compaction when Direct is true
	ExtraFlags       []string // validated "--flag" or "--flag=value" options for Direct mode

	// Prepare, for StartDirect, decides the volume settings (the fields above)
	// before each launch, restarts included: the link and the pinned set may
	// have changed since the last one, as before each juicefs mount. admitted
	// (may be nil) runs once the helper has answered, before it serves.
	Prepare func(*Config) (admitted func(), err error)

	SocketBase string // parent of the private socket folder; "" = DefaultSocketBase()
	LogPath    string // helper stdout and stderr, appended; "" = discarded

	// ExpectVersion is the juicefs version string this app build expects in
	// the hello. "" accepts any version with the same protocol major.
	ExpectVersion string

	// ClassLimits overrides DefaultClassLimits for the client's per-class
	// concurrency semaphores. nil uses DefaultClassLimits.
	ClassLimits map[wire.Class]int

	// Allow gates launching and respawning the helper. When non-nil and
	// returning false (e.g. offline or NAS unreachable), the supervisor enters
	// StatePaused instead of looping in backoff, and resumes promptly when
	// NotifyAllowed is called.
	Allow func() bool
	// AllowPollInterval is the fallback recheck cadence while paused (5 s).
	AllowPollInterval time.Duration

	StartTimeout time.Duration   // launch → hello answered (60 s)
	PingInterval time.Duration   // between pings while ready (2 s)
	PingTimeout  time.Duration   // one ping (2 s)
	MissLimit    int             // missed pings in a row before a kill (3)
	Backoff      []time.Duration // restart delays (0.5, 1, 2, 4, 8, 16, 30 s)
	ResetAfter   time.Duration   // ready this long resets the back-off (60 s)
	StopBound    time.Duration   // shutdown → exit before SIGTERM (30 s)
	// Away reports whether the server (metadata or object store) does not answer
	// now. When it says so twice in a row while Stop waits, the helper gets
	// AwayStopBound instead of StopBound, and then SIGKILL: what it still wants to
	// tell the server cannot arrive, and it would try until the end of StopBound.
	// Nothing is lost with it. JuiceFS runs without its write-back cache, so a save
	// counts as uploaded only after an fsync that reached the server; until then
	// it is in the spool on this Mac and uploads after the next start. One call may
	// take some seconds. nil: the helper always gets StopBound.
	Away          func() bool
	AwayStopBound time.Duration // 3 s
	// PredecessorWait is how long a direct launch waits for the helper of an
	// app that died (35 s: that helper ends itself after 30 s).
	PredecessorWait time.Duration
	// FailureReport is the start-failure count in a row that is reported
	// once as persistent (5).
	FailureReport int

	// OnEvent receives every lifecycle event, synchronously. Keep it short.
	OnEvent func(Event)
}

func (c *Config) defaults() {
	if c.StartTimeout <= 0 {
		c.StartTimeout = 60 * time.Second
	}
	if c.PingInterval <= 0 {
		// The design says 5 s. 2 s keeps the worst case of a frozen helper
		// (interval + 3 misses × 2 s + dump + back-off + start) under the
		// 10 s of check E6. A ping costs well under a millisecond.
		c.PingInterval = 2 * time.Second
	}
	if c.PingTimeout <= 0 {
		c.PingTimeout = 2 * time.Second
	}
	if c.MissLimit <= 0 {
		c.MissLimit = 3
	}
	if len(c.Backoff) == 0 {
		c.Backoff = []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second,
			8 * time.Second, 16 * time.Second, 30 * time.Second}
	}
	if c.ResetAfter <= 0 {
		c.ResetAfter = 60 * time.Second
	}
	if c.StopBound <= 0 {
		c.StopBound = 30 * time.Second
	}
	if c.AwayStopBound <= 0 {
		c.AwayStopBound = 3 * time.Second
	}
	if c.PredecessorWait <= 0 {
		c.PredecessorWait = 35 * time.Second
	}
	if c.FailureReport <= 0 {
		c.FailureReport = 5
	}
	if c.AllowPollInterval <= 0 {
		c.AllowPollInterval = 5 * time.Second
	}
}

// Event kinds.
const (
	EventLaunch       = "launch"       // child started (PID set)
	EventReady        = "ready"        // hello accepted (Elapsed = launch → ready)
	EventStartFailed  = "start-failed" // no good hello (Err)
	EventRefused      = "refused"      // version or protocol mismatch: no restart (Err)
	EventExit         = "exit"         // child exited while ready (Err = wait status)
	EventPingMiss     = "ping-miss"    // one ping failed (Attempt = misses in a row)
	EventUnresponsive = "unresponsive" // MissLimit misses: dump, kill, restart
	EventBackoff      = "backoff"      // waiting Elapsed before the next launch
	EventPaused       = "paused"       // Allow() returned false: waiting for NotifyAllowed
	EventPredecessor  = "predecessor"  // a direct launch waits for the helper of an app that died
	EventPersistent   = "persistent"   // FailureReport start failures in a row
	EventStopped      = "stopped"      // Stop finished (Err = how, if not clean)
)

// Event is one lifecycle event.
type Event struct {
	Kind    string
	PID     int
	Epoch   uint64
	Elapsed time.Duration
	Attempt int
	Err     error
}

// State of the supervisor.
type State string

const (
	StateIdle     State = "idle"
	StateStarting State = "starting"
	StateReady    State = "ready"
	StateBackoff  State = "backoff"
	StatePaused   State = "paused"  // Allow() returned false: waiting to resume
	StateRefused  State = "refused" // version mismatch: stays down
	StateStopped  State = "stopped"
)

// Status is a snapshot for health and logs.
type Status struct {
	State               State
	PID                 int
	Epoch               uint64
	Version             string
	VolumeID            string
	SessionID           uint64
	Restarts            int
	ConsecutiveFailures int
	LastError           string
	ReadySince          time.Time
	LastStart           time.Duration // last launch → ready
}

// ErrRefused marks a helper the app will not use (version or protocol).
var ErrRefused = errors.New("engine helper refused")

// ErrStopped is returned by WaitReady after Stop.
var ErrStopped = errors.New("engine supervisor stopped")

type child struct {
	cmd     *exec.Cmd
	pid     int
	dir     string
	sock    string
	pipeW   *os.File
	exited  chan struct{}
	waitErr error
	client  *Client
	hello   wire.HelloReply
}

// Supervisor owns at most one helper at a time.
type Supervisor struct {
	cfg       Config
	mu        sync.Mutex
	status    Status
	cur       *child
	changed   chan struct{} // closed and replaced on every status change
	started   bool
	allowWake chan struct{}
	stopCh    chan struct{}
	done      chan struct{}
	stopOne   sync.Once
	how       string          // how the last child was stopped
	prepared  *preparedLaunch // from StartDirect, for the first launch

	nextWatcherID uint64
	watchers      []doorWatcher
	notifyQueue   []uint64
	notifyMu      sync.Mutex // serializes OnEpochChangeCancel outside s.mu (order: notifyMu -> s.mu)
}

// New returns a supervisor for non-direct mode; call Start.
// Direct mode is always forced off here so shadow callers cannot launch RW;
// use StartDirect to launch a standalone direct helper.
func New(cfg Config) *Supervisor {
	cfg.Direct = false
	cfg.Args = stripDirectFlags(cfg.Args)
	return newSupervisor(cfg)
}

// StartDirect validates cfg, constructs sanitized direct-mode arguments
// (including --jm-direct and typed cache/bucket flags), starts the supervised
// helper, and returns the Supervisor.
func StartDirect(cfg Config) (*Supervisor, error) {
	cfg.Direct = true
	if strings.TrimSpace(cfg.Bin) == "" {
		return nil, errors.New("engine direct: Bin is required")
	}
	args, err := buildArgs(cfg)
	if err != nil {
		return nil, err
	}
	cfg.Env = slices.Clone(cfg.Env)
	if err := validateEnvNoSecrets(cfg); err != nil {
		return nil, err
	}
	cfg.Env = appendNoAWSCredentialChain(cfg.Env)
	if cfg.Prepare == nil {
		cfg.Args = args
	}
	if cfg.OnEvent == nil {
		cfg.OnEvent = LogEvents
	}
	s := newSupervisor(cfg)
	if cfg.Prepare != nil {
		// Once here, so that a start with settings that no helper accepts ends
		// with the reason, and not in a loop that only the log knows about.
		args, admitted, err := s.launchArgs()
		if err != nil {
			return nil, fmt.Errorf("engine direct: %w", err)
		}
		s.prepared = &preparedLaunch{args: args, admitted: admitted, at: time.Now()}
	}
	s.Start()
	return s, nil
}

func newSupervisor(cfg Config) *Supervisor {
	cfg.defaults()
	cfg.Env = slices.Clone(cfg.Env)
	return &Supervisor{
		cfg: cfg, status: Status{State: StateIdle},
		changed: make(chan struct{}), allowWake: make(chan struct{}, 1),
		stopCh: make(chan struct{}), done: make(chan struct{}),
	}
}

type extraFlagKind uint8

const (
	flagBool extraFlagKind = iota + 1
	flagUint
	flagSize // MiB, or with a unit: "1M"
	flagPosDur
	flagNonNegDur
	flagCacheMode
	flagChecksum
	flagEviction
	flagAtime
	flagUmask
	flagNonNegFloat
	flagSubdir
)

var directExtraFlags = map[string]extraFlagKind{
	"demand-first":          flagBool,
	"no-bgjob":              flagBool,
	"one-owner":             flagBool,
	"no-read-compaction":    flagBool,
	"cache-partial-only":    flagBool,
	"cache-large-write":     flagBool,
	"sort-dir":              flagBool,
	"fast-statfs":           flagBool,
	"quiet":                 flagBool,
	"verbose":               flagBool,
	"no-color":              flagBool,
	"max-deletes":           flagUint,
	"prefetch":              flagUint,
	"buffer-size":           flagUint,
	"max-readahead":         flagSize,
	"max-uploads":           flagUint,
	"small-uploads":         flagUint,
	"io-retries":            flagUint,
	"cache-items":           flagUint,
	"open-cache-limit":      flagUint,
	"skip-dir-nlink":        flagUint,
	"heartbeat":             flagPosDur,
	"get-timeout":           flagPosDur,
	"put-timeout":           flagPosDur,
	"cache-scan-interval":   flagPosDur,
	"open-cache":            flagNonNegDur,
	"cache-expire":          flagNonNegDur,
	"skip-dir-mtime":        flagNonNegDur,
	"cache-mode":            flagCacheMode,
	"verify-cache-checksum": flagChecksum,
	"cache-eviction":        flagEviction,
	"atime-mode":            flagAtime,
	"umask":                 flagUmask,
	"upload-limit":          flagNonNegFloat,
	"download-limit":        flagNonNegFloat,
	"subdir":                flagSubdir,
}

func isDirectFlag(arg string) bool {
	return arg == "--jm-direct" || arg == "-jm-direct" ||
		strings.HasPrefix(arg, "--jm-direct=") || strings.HasPrefix(arg, "-jm-direct=")
}

func stripDirectFlags(args []string) []string {
	out := make([]string, 0, len(args))
	for _, a := range args {
		if !isDirectFlag(a) {
			out = append(out, a)
		}
	}
	return out
}

func hasControlOrNUL(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0
}

func hasWhitespaceOrShellMeta(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool {
		return unicode.IsSpace(r) || strings.ContainsRune(";&|$`<>()", r)
	}) >= 0
}

func isSchemeChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') ||
		(b >= '0' && b <= '9') || b == '+' || b == '-' || b == '.'
}

func containsSecretOrURLPassword(s string, cfg Config) bool {
	for _, sec := range []string{cfg.MetaPassword, cfg.ObjectKey.SecretKey} {
		if sec != "" && strings.Contains(s, sec) {
			return true
		}
	}
	for off := 0; off < len(s); {
		rel := strings.Index(s[off:], "://")
		if rel < 0 {
			break
		}
		sep := off + rel
		start := sep
		for start > 0 && isSchemeChar(s[start-1]) {
			start--
		}
		u, err := url.Parse(s[start:])
		if err != nil {
			return true // fail closed on unparseable URL
		}
		if u.User != nil {
			if _, hasPass := u.User.Password(); hasPass {
				return true
			}
		}
		off = sep + 3
	}
	return false
}

func validExtraFlagValue(kind extraFlagKind, val string) bool {
	switch kind {
	case flagUint:
		_, err := strconv.ParseUint(val, 10, 64)
		return err == nil
	case flagSize:
		_, err := strconv.ParseUint(strings.TrimRight(val, "KMGT"), 10, 64)
		return err == nil && len(val)-len(strings.TrimRight(val, "KMGT")) <= 1
	case flagPosDur, flagNonNegDur:
		d, err := time.ParseDuration(val)
		if err != nil {
			return false
		}
		return (kind == flagPosDur && d > 0) || (kind == flagNonNegDur && d >= 0)
	case flagCacheMode:
		return val == "0600" || val == "0400"
	case flagChecksum:
		return val == "none" || val == "full" || val == "shrink" || val == "extend"
	case flagEviction:
		return val == "none" || val == "2-random"
	case flagAtime:
		return val == "noatime" || val == "relatime" || val == "strictatime"
	case flagUmask:
		v, err := strconv.ParseUint(val, 8, 16)
		return err == nil && v <= 0o777
	case flagNonNegFloat:
		f, err := strconv.ParseFloat(val, 64)
		return err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && f >= 0 && !strings.ContainsAny(val, "xXpP_")
	case flagSubdir:
		return val != "" && !strings.HasPrefix(val, "-")
	default:
		return false
	}
}

func validateExtraFlag(f string, cfg Config) error {
	if !strings.HasPrefix(f, "--") || strings.HasPrefix(f, "---") ||
		hasControlOrNUL(f) || hasWhitespaceOrShellMeta(f) || containsSecretOrURLPassword(f, cfg) {
		return fmt.Errorf("engine direct: unsafe extra flag %q", f)
	}
	name, val, hasEq := strings.Cut(f[2:], "=")
	kind, ok := directExtraFlags[name]
	if !ok {
		return fmt.Errorf("engine direct: unsupported extra flag %q", f)
	}
	if kind == flagBool {
		if hasEq && val != "true" && val != "false" {
			return fmt.Errorf("engine direct: invalid boolean extra flag %q", f)
		}
		return nil
	}
	if !hasEq || val == "" || !validExtraFlagValue(kind, val) {
		return fmt.Errorf("engine direct: invalid extra flag %q", f)
	}
	return nil
}

var forbiddenSecretEnvKeys = map[string]bool{
	"META_PASSWORD": true, "REDIS_PASSWORD": true, "SENTINEL_PASSWORD": true,
	"MINIO_ACCESS_KEY": true, "MINIO_SECRET_KEY": true,
	"MINIO_ROOT_USER": true, "MINIO_ROOT_PASSWORD": true,
	"AWS_ACCESS_KEY_ID": true, "AWS_SECRET_ACCESS_KEY": true, "AWS_SESSION_TOKEN": true,
	"AWS_PROFILE": true, "AWS_WEB_IDENTITY_TOKEN_FILE": true,
	"AWS_CONTAINER_CREDENTIALS_FULL_URI": true, "AWS_CONTAINER_AUTHORIZATION_TOKEN": true,
	"ACCESS_KEY": true, "SECRET_KEY": true, "SESSION_TOKEN": true,
	"JFS_RSA_PASSPHRASE": true, "PYROSCOPE_AUTH_TOKEN": true,
}

var awsCredentialChainDefaults = [][2]string{
	{"AWS_SHARED_CREDENTIALS_FILE", "/dev/null"},
	{"AWS_CONFIG_FILE", "/dev/null"},
	{"AWS_EC2_METADATA_DISABLED", "true"},
}

func validateEnvNoSecrets(cfg Config) error {
	for _, kv := range cfg.Env {
		k, v, _ := strings.Cut(kv, "=")
		if forbiddenSecretEnvKeys[k] {
			return fmt.Errorf("engine direct: secret env var %s must go via start pipe only", k)
		}
		for _, pair := range awsCredentialChainDefaults {
			if k == pair[0] && v != pair[1] {
				return fmt.Errorf("engine direct: env var %s must be %s", k, pair[1])
			}
		}
		if containsSecretOrURLPassword(v, cfg) {
			return fmt.Errorf("engine direct: env var %s leaks secret", k)
		}
	}
	return nil
}

func appendNoAWSCredentialChain(env []string) []string {
	have := make(map[string]bool, 3)
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		have[k] = true
	}
	for _, pair := range awsCredentialChainDefaults {
		if !have[pair[0]] {
			env = append(env, pair[0]+"="+pair[1])
		}
	}
	return env
}

// DirectArgs is the argument list StartDirect would launch cfg with now.
func DirectArgs(cfg Config) ([]string, error) {
	cfg.Direct = true
	args, _, err := (&Supervisor{cfg: cfg}).launchArgs()
	if err != nil || cfg.Prepare != nil {
		return args, err
	}
	return buildArgs(cfg)
}

// buildArgs returns sanitized child argv for cfg. When cfg.Direct is false,
// --jm-direct flags are stripped; when true, --jm-direct and validated typed
// cache/bucket/read-only flags are appended with no secret leakage.
func buildArgs(cfg Config) ([]string, error) {
	if !cfg.Direct {
		return stripDirectFlags(cfg.Args), nil
	}
	if len(cfg.Args) < 2 || cfg.Args[0] != "jm-engine" || cfg.Args[1] == "" || strings.HasPrefix(cfg.Args[1], "-") {
		return nil, errors.New("engine direct: Args must start with \"jm-engine\", <META-URL>")
	}
	if hasControlOrNUL(cfg.Args[1]) || containsSecretOrURLPassword(cfg.Args[1], cfg) {
		return nil, errors.New("engine direct: unsafe or secret-bearing META-URL in Args")
	}
	if !strings.Contains(cfg.Args[1], "://") {
		u, err := url.Parse("redis://" + cfg.Args[1])
		if err != nil {
			return nil, errors.New("engine direct: invalid bare META-URL in Args")
		}
		if u.User != nil {
			if _, hasPass := u.User.Password(); hasPass {
				return nil, errors.New("engine direct: bare META-URL must not embed password")
			}
		}
	}
	out := make([]string, 0, len(cfg.Args)+12+len(cfg.ExtraFlags))
	out = append(out, cfg.Args[0], cfg.Args[1])
	for _, a := range cfg.Args[2:] {
		if isDirectFlag(a) {
			if _, val, hasEq := strings.Cut(a, "="); hasEq && val != "true" {
				return nil, fmt.Errorf("engine direct: invalid direct flag %q in Args", a)
			}
			continue
		}
		if err := validateExtraFlag(a, cfg); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	out = append(out, "--jm-direct", "--no-agent", "--no-usage-report")
	if cfg.CacheDir != "" {
		if hasControlOrNUL(cfg.CacheDir) || strings.HasPrefix(cfg.CacheDir, "-") || containsSecretOrURLPassword(cfg.CacheDir, cfg) {
			return nil, fmt.Errorf("engine direct: invalid CacheDir %q", cfg.CacheDir)
		}
		for _, seg := range strings.Split(cfg.CacheDir, string(os.PathListSeparator)) {
			if seg == "" || strings.HasPrefix(seg, "-") {
				return nil, fmt.Errorf("engine direct: invalid CacheDir %q", cfg.CacheDir)
			}
		}
		out = append(out, "--cache-dir", cfg.CacheDir)
	}
	if cfg.CacheSizeMB < 0 {
		return nil, fmt.Errorf("engine direct: negative CacheSizeMB %d", cfg.CacheSizeMB)
	}
	if cfg.CacheSizeMB > 0 {
		out = append(out, "--cache-size", strconv.Itoa(cfg.CacheSizeMB))
	}
	if cfg.FreeSpaceRatio != "" {
		if hasControlOrNUL(cfg.FreeSpaceRatio) || hasWhitespaceOrShellMeta(cfg.FreeSpaceRatio) || strings.HasPrefix(cfg.FreeSpaceRatio, "-") {
			return nil, fmt.Errorf("engine direct: invalid FreeSpaceRatio %q", cfg.FreeSpaceRatio)
		}
		r, err := strconv.ParseFloat(cfg.FreeSpaceRatio, 64)
		if err != nil || math.IsNaN(r) || math.IsInf(r, 0) || r < 0 || r >= 1 || strings.ContainsAny(cfg.FreeSpaceRatio, "xXpP_") {
			return nil, fmt.Errorf("engine direct: FreeSpaceRatio %q must be in [0, 1)", cfg.FreeSpaceRatio)
		}
		out = append(out, "--free-space-ratio", cfg.FreeSpaceRatio)
	}
	if cfg.BucketOverride != "" {
		if hasControlOrNUL(cfg.BucketOverride) || hasWhitespaceOrShellMeta(cfg.BucketOverride) ||
			strings.HasPrefix(cfg.BucketOverride, "-") || containsSecretOrURLPassword(cfg.BucketOverride, cfg) {
			return nil, fmt.Errorf("engine direct: invalid BucketOverride %q", cfg.BucketOverride)
		}
		if strings.Contains(cfg.BucketOverride, "://") {
			if u, err := url.Parse(cfg.BucketOverride); err != nil || u.User != nil {
				return nil, fmt.Errorf("engine direct: BucketOverride %q must not embed URL credentials", cfg.BucketOverride)
			}
		}
		out = append(out, "--bucket", cfg.BucketOverride)
	}
	if cfg.NoReadCompaction {
		out = append(out, "--no-read-compaction")
	}
	if cfg.ReadOnly {
		out = append(out, "--read-only")
	}
	for _, f := range cfg.ExtraFlags {
		if err := validateExtraFlag(f, cfg); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, nil
}

// NotifyAllowed wakes the supervisor immediately if it is paused waiting for
// Config.Allow to return true. Safe to call from any goroutine at any time.
func (s *Supervisor) NotifyAllowed() {
	select {
	case s.allowWake <- struct{}{}:
	default:
	}
}

func (s *Supervisor) event(e Event) {
	if s.cfg.OnEvent != nil {
		s.cfg.OnEvent(e)
	}
}

func (s *Supervisor) update(f func(*Status)) {
	s.mu.Lock()
	f(&s.status)
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
}

// Status returns a snapshot.
func (s *Supervisor) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// Client returns the client of the ready helper, or nil.
func (s *Supervisor) Client() *Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.status.State != StateReady || s.cur == nil {
		return nil
	}
	return s.cur.client
}

// OnEpochChangeCancel registers fn, called with the new epoch on ready and 0
// when a ready child is retired or stopped. Serialized outside s.mu; cancel is idempotent.
func (s *Supervisor) OnEpochChangeCancel(fn func(epoch uint64)) (cancel func()) {
	if fn == nil {
		return func() {}
	}
	s.mu.Lock()
	s.nextWatcherID++
	id := s.nextWatcherID
	s.watchers = append(s.watchers, doorWatcher{id: id, fn: fn})
	s.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			s.watchers = slices.DeleteFunc(s.watchers, func(w doorWatcher) bool { return w.id == id })
			s.mu.Unlock()
		})
	}
}

func (s *Supervisor) flushNotifications() {
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	for {
		s.mu.Lock()
		batch := s.notifyQueue
		if len(batch) == 0 {
			s.mu.Unlock()
			return
		}
		s.notifyQueue = nil
		watchers := slices.Clone(s.watchers)
		s.mu.Unlock()
		for _, ep := range batch {
			for _, w := range watchers {
				w.fn(ep)
			}
		}
	}
}

func (s *Supervisor) clearCurrent(c *child) {
	s.mu.Lock()
	if s.cur != c {
		s.mu.Unlock()
		return
	}
	s.cur = nil
	s.status.State, s.status.Epoch, s.status.SessionID = StateIdle, 0, 0
	s.notifyQueue = append(s.notifyQueue, 0)
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
	s.flushNotifications()
}

// Start launches the run loop. It returns at once; see WaitReady.
func (s *Supervisor) Start() {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.mu.Unlock()
	go s.run()
}

// WaitReady blocks until the helper is ready, refused, or stopped, or ctx ends.
func (s *Supervisor) WaitReady(ctx context.Context) (Status, error) {
	for {
		s.mu.Lock()
		st, ch := s.status, s.changed
		s.mu.Unlock()
		switch st.State {
		case StateReady:
			return st, nil
		case StateRefused:
			return st, fmt.Errorf("%w: %s", ErrRefused, st.LastError)
		case StateStopped:
			return st, ErrStopped
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return st, ctx.Err()
		}
	}
}

// Stop stops the helper (shutdown message, then the pipe, then SIGTERM after
// StopBound, then SIGKILL) and the run loop. It returns how the helper went:
// "shutdown", "term", "kill", "away" (killed because the server does not answer)
// or "none", and the time it took.
func (s *Supervisor) Stop() (string, time.Duration) {
	start := time.Now()
	s.stopOne.Do(func() { close(s.stopCh) })
	s.mu.Lock()
	started := s.started
	s.started = true // a later Start is a no-op
	s.mu.Unlock()
	if !started {
		close(s.done)
		s.update(func(st *Status) { st.State = StateStopped })
	}
	<-s.done
	s.mu.Lock()
	how := s.how
	s.mu.Unlock()
	if how == "" {
		how = "none"
	}
	return how, time.Since(start)
}

func (s *Supervisor) stopping() bool {
	select {
	case <-s.stopCh:
		return true
	default:
		return false
	}
}

func (s *Supervisor) waitAllowed() bool {
	t := time.NewTicker(s.cfg.AllowPollInterval)
	defer t.Stop()
	for {
		if s.stopping() {
			return false
		}
		if s.cfg.Allow == nil || s.cfg.Allow() {
			return true
		}
		select {
		case <-s.stopCh:
			return false
		case <-s.allowWake:
		case <-t.C:
		}
	}
}

func (s *Supervisor) run() {
	defer close(s.done)
	backoffIdx := 0
	failures := 0
	for !s.stopping() {
		if s.cfg.Allow != nil && !s.cfg.Allow() {
			s.update(func(st *Status) { st.State = StatePaused; st.PID = 0 })
			s.event(Event{Kind: EventPaused})
			if !s.waitAllowed() {
				break
			}
			backoffIdx = 0
			failures = 0
			continue
		}
		s.update(func(st *Status) { st.State = StateStarting })
		c, err := s.launch()
		if err != nil {
			if errors.Is(err, ErrRefused) {
				s.event(Event{Kind: EventRefused, Err: err})
				s.update(func(st *Status) { st.State = StateRefused; st.LastError = err.Error(); st.PID = 0 })
				<-s.stopCh
				break
			}
			if s.stopping() {
				break
			}
			failures++
			s.event(Event{Kind: EventStartFailed, Attempt: failures, Err: err})
			if failures == s.cfg.FailureReport {
				s.event(Event{Kind: EventPersistent, Attempt: failures, Err: err})
			}
			s.update(func(st *Status) {
				st.ConsecutiveFailures = failures
				st.LastError = err.Error()
				st.PID = 0
			})
		} else {
			failures = 0
			readyAt := time.Now()
			reason := s.watch(c)
			if reason == "stop" {
				s.shutdownChild(c)
				break
			}
			s.retire(c)
			if time.Since(readyAt) >= s.cfg.ResetAfter {
				backoffIdx = 0
			}
			s.update(func(st *Status) {
				st.Restarts++
				st.LastError = reason
				st.PID = 0
				st.ConsecutiveFailures = 0
			})
		}
		if s.cfg.Allow != nil && !s.cfg.Allow() {
			continue
		}
		d := s.cfg.Backoff[min(backoffIdx, len(s.cfg.Backoff)-1)]
		backoffIdx++
		s.update(func(st *Status) { st.State = StateBackoff })
		s.event(Event{Kind: EventBackoff, Elapsed: d})
		select {
		case <-time.After(d):
		case <-s.stopCh:
		}
	}
	s.update(func(st *Status) { st.State = StateStopped; st.PID = 0 })
	how := s.how
	var err error
	if how != "shutdown" && how != "" {
		err = fmt.Errorf("helper stopped by %s", how)
	}
	s.event(Event{Kind: EventStopped, Err: err})
}

// MaxSocketPath is the maximum Unix socket path length safe on Darwin
// (sockaddr_un.sun_path is 104 bytes including the trailing NUL).
const MaxSocketPath = 103

// SocketLeafMaxLen is the length added beneath SocketBase by privateDir + "/s"
// ("/e-XXXXXXXX/s" = 13 bytes).
const SocketLeafMaxLen = 13

// DefaultSocketBase returns a private per-user run directory outside
// os.TempDir() so macOS temp cleaners cannot unlink the engine socket.
func DefaultSocketBase() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return "", errors.New("engine socket base: user home directory unavailable")
	}
	candidates := []string{
		filepath.Join(home, ".juicemount", "run"),
		filepath.Join(home, ".jm"),
	}
	for _, dir := range candidates {
		if len(dir)+SocketLeafMaxLen <= MaxSocketPath {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				return "", err
			}
			return dir, nil
		}
	}
	return "", fmt.Errorf("engine socket path under %s exceeds %d bytes", home, MaxSocketPath)
}

// socketBase returns the folder that holds the socket folders, and makes it.
func socketBase(base string) (string, error) {
	if base == "" {
		return DefaultSocketBase()
	}
	return base, os.MkdirAll(base, 0o700)
}

// privateDir makes the socket folder: mode 0700, owned by this user, with a
// compact name ("e-XXXXXXXX") so total socket paths stay within MaxSocketPath.
func privateDir(base string) (string, error) {
	base, err := socketBase(base)
	if err != nil {
		return "", err
	}
	var dir string
	for tries := 0; tries < 64; tries++ {
		var rb [4]byte
		if _, err := rand.Read(rb[:]); err != nil {
			return "", err
		}
		cand := filepath.Join(base, "e-"+hex.EncodeToString(rb[:]))
		err := os.Mkdir(cand, 0o700)
		if err == nil {
			dir = cand
			break
		}
		if !errors.Is(err, os.ErrExist) {
			return "", err
		}
	}
	if dir == "" {
		return "", fmt.Errorf("engine socket folder under %s: could not allocate unique directory", base)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		os.RemoveAll(dir)
		return "", err
	}
	fi, err := os.Lstat(dir)
	if err != nil || !fi.IsDir() || fi.Mode().Perm() != 0o700 {
		os.RemoveAll(dir)
		return "", fmt.Errorf("engine socket folder %s is not private", dir)
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && int(st.Uid) != os.Getuid() {
		os.RemoveAll(dir)
		return "", fmt.Errorf("engine socket folder %s is not owned by this user", dir)
	}
	return dir, nil
}

// failedShutdownGrace is how long a helper that did not answer the
// shutdown request has to exit on its own before SIGKILL.
const failedShutdownGrace = 2 * time.Second

// processGroupDrainBound bounds waiting for dying process-group members after
// SIGKILL (ECO-001: macOS SIGKILL teardown can briefly leave group members
// visible unless the entire process group is signalled and drained).
const processGroupDrainBound = 5 * time.Second

func signalGroup(pid int, sig syscall.Signal) {
	if pid <= 0 || pid == os.Getpid() || pid == syscall.Getpgrp() {
		return
	}
	_ = syscall.Kill(-pid, sig)
}

func waitGroupGone(pid int, bound time.Duration) {
	if pid <= 0 || pid == os.Getpid() || pid == syscall.Getpgrp() {
		return
	}
	deadline := time.Now().Add(bound)
	for {
		err := syscall.Kill(-pid, 0)
		if errors.Is(err, syscall.ESRCH) || errors.Is(err, syscall.EPERM) {
			return
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func drainGroupAfterExit(pid int, bound time.Duration) {
	if pid <= 0 || pid == os.Getpid() || pid == syscall.Getpgrp() {
		return
	}
	if syscall.Kill(-pid, 0) != nil {
		return
	}
	signalGroup(pid, syscall.SIGKILL)
	waitGroupGone(pid, bound)
}

func killAndDrainChild(c *child, bound time.Duration) {
	if c == nil || c.cmd == nil || c.cmd.Process == nil {
		return
	}
	signalGroup(c.pid, syscall.SIGKILL)
	_ = c.cmd.Process.Kill()
	deadline := time.Now().Add(bound)
	select {
	case <-c.exited:
	case <-time.After(bound):
	}
	if rem := time.Until(deadline); rem > 0 {
		waitGroupGone(c.pid, rem)
	}
}

func verifyDirectHello(cfg Config, h wire.HelloReply, cl *Client) error {
	if h.ReadOnly != cfg.ReadOnly {
		return fmt.Errorf("%w: direct helper read-only=%v, expected %v", ErrRefused, h.ReadOnly, cfg.ReadOnly)
	}
	if !cl.SupportsReads() || !cl.SupportsControl() || !cl.SupportsMeta() {
		return fmt.Errorf("%w: direct helper missing read/control/meta capabilities (proto %d.%d, ops %v)",
			ErrRefused, h.ProtoMajor, h.ProtoMinor, h.Ops)
	}
	for _, op := range []wire.Op{wire.OpOpen, wire.OpRead, wire.OpRelease, wire.OpPrefetch} {
		if !slices.Contains(h.Ops, op.String()) {
			return fmt.Errorf("%w: direct helper missing %s", ErrRefused, op)
		}
	}
	if !cfg.ReadOnly && !cl.SupportsWrites() {
		return fmt.Errorf("%w: writable direct helper missing write capabilities (proto %d.%d, ops %v)",
			ErrRefused, h.ProtoMajor, h.ProtoMinor, h.Ops)
	}
	return nil
}

// preparedLaunch is one result of Config.Prepare. A first launch that comes
// within preparedFor uses it; a later one asks again.
type preparedLaunch struct {
	args     []string
	admitted func()
	at       time.Time
}

const preparedFor = 10 * time.Second

// launchArgs is the helper's argument list for one launch.
func (s *Supervisor) launchArgs() (args []string, admitted func(), err error) {
	if !s.cfg.Direct || s.cfg.Prepare == nil {
		return s.cfg.Args, func() {}, nil
	}
	if p := s.prepared; p != nil {
		s.prepared = nil
		if time.Since(p.at) < preparedFor {
			return p.args, p.admitted, nil
		}
	}
	cfg := s.cfg
	if admitted, err = cfg.Prepare(&cfg); err != nil {
		return nil, nil, fmt.Errorf("helper settings: %w", err)
	}
	if admitted == nil {
		admitted = func() {}
	}
	args, err = buildArgs(cfg)
	return args, admitted, err
}

func (s *Supervisor) launch() (*child, error) {
	var lock *os.File
	if s.cfg.Direct {
		var err error
		if lock, err = s.lockHelper(); err != nil {
			return nil, err
		}
		defer lock.Close() // the helper holds the lock from its launch on
	}
	args, admitted, err := s.launchArgs()
	if err != nil {
		return nil, err
	}
	dir, err := privateDir(s.cfg.SocketBase)
	if err != nil {
		return nil, err
	}
	c := &child{dir: dir, sock: filepath.Join(dir, "s"), exited: make(chan struct{})}
	fail := func(err error) (*child, error) {
		if c.pipeW != nil {
			c.pipeW.Close()
		}
		if c.cmd != nil && c.cmd.Process != nil {
			killAndDrainChild(c, processGroupDrainBound)
		}
		os.RemoveAll(dir)
		return nil, err
	}
	if len(c.sock) > MaxSocketPath {
		return fail(fmt.Errorf("engine socket path is %d bytes, over %d", len(c.sock), MaxSocketPath))
	}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: c.sock, Net: "unix"})
	if err != nil {
		return fail(err)
	}
	l.SetUnlinkOnClose(false)
	if err := os.Chmod(c.sock, 0o600); err != nil {
		l.Close()
		return fail(err)
	}
	lf, err := l.File()
	l.Close() // the helper holds the only listening descriptor from here on
	if err != nil {
		return fail(err)
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		lf.Close()
		return fail(err)
	}
	c.pipeW = pw
	token := make([]byte, 32)
	if _, err := rand.Read(token); err != nil {
		pr.Close()
		lf.Close()
		return fail(err)
	}
	cmd := exec.Command(s.cfg.Bin, args...)
	cmd.Env = s.cfg.Env
	if cmd.Env == nil {
		cmd.Env = []string{}
	}
	cmd.ExtraFiles = []*os.File{pr, lf} // fd 3: start pipe, fd 4: socket
	if lock != nil {
		cmd.ExtraFiles = append(cmd.ExtraFiles, lock) // fd 5: held open, never used
	}
	// Its own process group: a terminal's Ctrl-C reaches the app, which then
	// stops the helper in order.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var logf *os.File
	if s.cfg.LogPath != "" {
		if f, err := os.OpenFile(s.cfg.LogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
			logf = f
			cmd.Stdout, cmd.Stderr = f, f
		}
	}
	launched := time.Now()
	err = cmd.Start()
	pr.Close()
	lf.Close()
	if logf != nil {
		logf.Close()
	}
	if err != nil {
		return fail(err)
	}
	c.cmd, c.pid = cmd, cmd.Process.Pid
	go func() { c.waitErr = cmd.Wait(); close(c.exited) }()
	s.update(func(st *Status) { st.PID = c.pid })
	s.event(Event{Kind: EventLaunch, PID: c.pid})
	if err := wire.WriteStartMessage(pw, wire.StartMessage{
		Token: hex.EncodeToString(token), MetaPassword: s.cfg.MetaPassword,
		AccessKey: s.cfg.ObjectKey.AccessKey, SecretKey: s.cfg.ObjectKey.SecretKey,
	}); err != nil {
		return fail(fmt.Errorf("write start message: %w", err))
	}

	type res struct {
		conn  net.Conn
		hello wire.HelloReply
		err   error
	}
	got := make(chan res, 1)
	go func() {
		conn, h, err := dialHello(c.sock, token, wire.ProtoMajor, launched.Add(s.cfg.StartTimeout))
		got <- res{conn, h, err}
	}()
	var r res
	select {
	case r = <-got:
	case <-c.exited:
		return fail(fmt.Errorf("helper exited during start: %v", c.waitErr))
	case <-s.stopCh:
		return fail(errors.New("stopped during start"))
	}
	if r.err != nil {
		var se *StatusError
		if errors.As(r.err, &se) && se.Status == syscall.EPROTONOSUPPORT {
			return fail(fmt.Errorf("%w: protocol %d.%d, app speaks %d.%d (juicefs %s)", ErrRefused,
				r.hello.ProtoMajor, r.hello.ProtoMinor, wire.ProtoMajor, wire.ProtoMinor, r.hello.JuiceFSVersion))
		}
		select {
		case <-c.exited:
			return fail(fmt.Errorf("helper exited during start: %v", c.waitErr))
		case <-time.After(100 * time.Millisecond):
		}
		return fail(fmt.Errorf("hello: %w", r.err))
	}
	if r.hello.ProtoMajor != wire.ProtoMajor {
		r.conn.Close()
		return fail(fmt.Errorf("%w: protocol major %d, app speaks %d", ErrRefused, r.hello.ProtoMajor, wire.ProtoMajor))
	}
	if s.cfg.ExpectVersion != "" && r.hello.JuiceFSVersion != s.cfg.ExpectVersion {
		r.conn.Close()
		return fail(fmt.Errorf("%w: juicefs %q, this app expects %q", ErrRefused, r.hello.JuiceFSVersion, s.cfg.ExpectVersion))
	}
	c.hello = r.hello
	c.client = newClientWithLimits(c.sock, token, s.cfg.ClassLimits)
	c.client.noteHello(r.hello)
	if s.cfg.Direct {
		if err := verifyDirectHello(s.cfg, r.hello, c.client); err != nil {
			r.conn.Close()
			c.client.Close()
			return fail(err)
		}
	}
	c.client.put(wire.ClassCtl, r.conn)
	admitted()
	elapsed := time.Since(launched)
	s.mu.Lock()
	s.cur = c
	st := &s.status
	st.State, st.Epoch, st.Version = StateReady, r.hello.Epoch, r.hello.JuiceFSVersion
	st.VolumeID, st.SessionID = r.hello.VolumeID, r.hello.SessionID
	st.ReadySince, st.LastStart, st.LastError, st.ConsecutiveFailures = time.Now(), elapsed, "", 0
	s.notifyQueue = append(s.notifyQueue, r.hello.Epoch)
	s.mu.Unlock()
	s.flushNotifications()
	s.update(func(*Status) {})
	s.event(Event{Kind: EventReady, PID: c.pid, Epoch: r.hello.Epoch, Elapsed: elapsed})
	return c, nil
}

func isBusy(err error) bool {
	var se *StatusError
	if errors.As(err, &se) && se.Status == syscall.EBUSY {
		return true
	}
	return errors.Is(err, syscall.EBUSY)
}

// watch returns "exit", "unresponsive" or "stop".
func (s *Supervisor) watch(c *child) string {
	t := time.NewTimer(s.cfg.PingInterval)
	defer t.Stop()
	misses := 0
	for {
		select {
		case <-c.exited:
			s.event(Event{Kind: EventExit, PID: c.pid, Epoch: c.hello.Epoch, Err: c.waitErr})
			return "exit"
		case <-s.stopCh:
			return "stop"
		case <-t.C:
			if _, err := c.client.Ping(s.cfg.PingTimeout); err == nil {
				misses = 0
				t.Reset(s.cfg.PingInterval)
				continue
			} else if isBusy(err) {
				// Helper replied EBUSY: it is alive under load, not frozen.
				misses = 0
				t.Reset(s.cfg.PingInterval)
				continue
			} else {
				select {
				case <-c.exited:
					s.event(Event{Kind: EventExit, PID: c.pid, Epoch: c.hello.Epoch, Err: c.waitErr})
					return "exit"
				default:
				}
				misses++
				s.event(Event{Kind: EventPingMiss, PID: c.pid, Epoch: c.hello.Epoch, Attempt: misses, Err: err})
			}
			if misses >= s.cfg.MissLimit {
				s.event(Event{Kind: EventUnresponsive, PID: c.pid, Epoch: c.hello.Epoch, Attempt: misses})
				s.dumpAndKill(c)
				return "unresponsive"
			}
			t.Reset(0) // the next try at once: detection stays within interval + MissLimit × timeout
		}
	}
}

// dumpAndKill asks the Go runtime for a goroutine dump (SIGQUIT writes it to
// the helper's log and exits), then kills the helper's process group and waits
// boundedly for process-group drain. SIGCONT lets a stopped helper take SIGQUIT.
func (s *Supervisor) dumpAndKill(c *child) {
	_ = c.cmd.Process.Signal(syscall.SIGQUIT)
	signalGroup(c.pid, syscall.SIGCONT)
	_ = c.cmd.Process.Signal(syscall.SIGCONT)
	select {
	case <-c.exited:
		drainGroupAfterExit(c.pid, processGroupDrainBound)
		return
	case <-time.After(500 * time.Millisecond):
	}
	killAndDrainChild(c, processGroupDrainBound)
}

// retire releases a child that already exited or was killed.
func (s *Supervisor) retire(c *child) {
	s.clearCurrent(c)
	c.client.Close()
	c.pipeW.Close()
	select {
	case <-c.exited:
		drainGroupAfterExit(c.pid, processGroupDrainBound)
	case <-time.After(processGroupDrainBound):
		killAndDrainChild(c, processGroupDrainBound)
	}
	os.RemoveAll(c.dir)
}

// shutdownChild stops a ready child in order (design 2.7).
//
// A read-only/shadow helper that did not answer the shutdown request gets
// SIGCONT and failedShutdownGrace (2 s) to exit on the pipe's end of file,
// then SIGKILL on its process group. A writable direct helper may be flushing
// buffered writes and closing its session, so on !answered it gets SIGCONT +
// SIGTERM and a fresh StopBound before escalating to SIGKILL.
//
// While the server does not answer, no helper gets more than AwayStopBound.
func (s *Supervisor) shutdownChild(c *child) {
	s.clearCurrent(c)
	how := "shutdown"
	began, over := time.Now(), make(chan struct{})
	away := s.serverAway(over)
	defer close(over)
	deadline := time.Now().Add(s.cfg.StopBound)
	answered := c.client.Shutdown(min(5*time.Second, s.cfg.StopBound)) == nil
	c.client.Close()
	c.pipeW.Close() // end of file: the helper stops even if it missed the message
	directRW := s.cfg.Direct && !s.cfg.ReadOnly
	if !answered {
		how = "pipe"
		signalGroup(c.pid, syscall.SIGCONT)
		_ = c.cmd.Process.Signal(syscall.SIGCONT)
		if directRW {
			how = "term"
			signalGroup(c.pid, syscall.SIGTERM)
			_ = c.cmd.Process.Signal(syscall.SIGTERM)
			deadline = time.Now().Add(s.cfg.StopBound)
		} else if until := time.Until(deadline); until > failedShutdownGrace {
			deadline = time.Now().Add(failedShutdownGrace)
		}
	}
	select {
	case <-c.exited:
		drainGroupAfterExit(c.pid, processGroupDrainBound)
	case <-away:
		select {
		case <-c.exited:
			drainGroupAfterExit(c.pid, processGroupDrainBound)
		case <-time.After(time.Until(began.Add(s.cfg.AwayStopBound))):
			how = "away"
			killAndDrainChild(c, processGroupDrainBound)
		}
	case <-time.After(time.Until(deadline)):
		if !answered {
			how = "kill"
			killAndDrainChild(c, processGroupDrainBound)
			break
		}
		how = "term"
		signalGroup(c.pid, syscall.SIGCONT)
		_ = c.cmd.Process.Signal(syscall.SIGCONT)
		signalGroup(c.pid, syscall.SIGTERM)
		_ = c.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-c.exited:
			drainGroupAfterExit(c.pid, processGroupDrainBound)
		case <-time.After(2 * time.Second):
			how = "kill"
			killAndDrainChild(c, processGroupDrainBound)
		}
	}
	s.mu.Lock()
	s.how = how
	s.mu.Unlock()
	os.RemoveAll(c.dir)
}

// awayLookPause lies between two questions whether the server answers.
const awayLookPause = 500 * time.Millisecond

// serverAway returns a channel that closes when the server did not answer twice
// in a row. It asks until over closes.
func (s *Supervisor) serverAway(over <-chan struct{}) <-chan struct{} {
	away := make(chan struct{})
	if s.cfg.Away == nil {
		return away
	}
	go func() {
		for silent := 0; ; {
			if !s.cfg.Away() {
				silent = 0
			} else if silent++; silent == 2 {
				close(away)
				return
			}
			select {
			case <-over:
				return
			case <-time.After(awayLookPause):
			}
		}
	}()
	return away
}
