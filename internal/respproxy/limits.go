package respproxy

import (
	"errors"
	"strings"
	"time"
	"unsafe"
)

// Bounds on what one client can make Redis or the proxy do with a few bytes
// (D-M8: forms A1-A3 and B).
//
// Redis runs one command at a time. While it works on a slow read or a huge
// read-only MULTI it answers nobody, the proxy's own ownership renewal
// included. So a principal other than admin gets only the reads that juicefs
// and JuiceMount send (costlyRead), in the sizes they send; scans are refused
// inside MULTI and reads inside MULTI are bounded (form A1); and O(N) /
// collection-wide reads are paced per principal so a multi-connection burst
// cannot saturate Redis's event loop (forms A2-A3).

const (
	// maxScanCount is the largest COUNT any client sends: juicefs's scan and
	// hscan (third_party/juicefs/pkg/meta/redis.go) use 10000.
	maxScanCount = 10000
	// Pinned scripts that take a batch size argument, and the values their
	// callers send: scanCount (metadata/redis.go) and
	// prepareMappingMaxRecords (cache/volume.go).
	maxScriptScanCount = 500
	maxScriptRecords   = 256

	// Default caps for reads inside one non-admin MULTI (form A1). Real
	// juicefs transactions contain at most 3 point reads (doGetQuota).
	defaultMaxTxnReads      = 64
	defaultMaxTxnHeavyReads = 4

	// Default per-principal concurrency cap for O(N) / collection-wide reads
	// outside MULTI (forms A2-A3), and wait timeout to break self-deadlocking
	// giant pipelines on a non-reading connection.
	defaultMaxHeavyReadsPerPrincipal = 4
	defaultHeavyReadWaitTimeout      = 10 * time.Second

	// Default transaction memory budgets (form B).
	defaultMaxTxnBytes = 128 << 20 // 128 MiB per transaction (and per login)
	defaultMaxTxnTotal = 256 << 20 // 256 MiB across all logins together

	// First txnFree bytes of each transaction are not charged against the
	// per-login or global budgets, so ordinary metadata writes continue even
	// when large-transaction budgets are full. A read-only principal gets
	// txnFree at most.
	txnFree = 32 << 10

	// maxWatchedBytes bounds the WATCHed key names one connection may make
	// the proxy remember.
	maxWatchedBytes = 1 << 20
)

const (
	shaScanBatch        = "92d41a73b32a68ac03c1f7ce2910ed9a4ea2813c"
	shaBoundMapping     = "79760dcca4c279536b7667347e86d589d2903917"
	shaBoundMappingAttr = "70871faf1a8e776fa9dd0d48552178f9aa5c5384"
	shaBoundedPrepare   = "116ebec64bd055ba335345057adcf93bdfe298b9"
)

var errHeavyReadTimeout = errors.New("respproxy: timed out waiting for heavy-read slot")

// costlyReads take time in proportion to the whole keyspace, to every member
// of a key or to a number in the request, and neither juicefs nor JuiceMount
// sends them.
var costlyReads = func() map[string]bool {
	m := map[string]bool{}
	for _, n := range strings.Fields(`KEYS RANDOMKEY SORT_RO SINTER SUNION SDIFF SRANDMEMBER HRANDFIELD HVALS LPOS
		DUMP MEMORY LOLWUT COMMAND SSCAN ZSCAN ZRANGEBYLEX ZREVRANGEBYSCORE`) {
		m[n] = true
	}
	return m
}()

// heavyReads are allowed reads whose work scales with keyspace or collection
// size. Pacing their concurrency per non-admin principal keeps a multi-conn
// burst (forms A2-A3) from starving Redis and singleton renewal.
var heavyReads = func() map[string]bool {
	m := map[string]bool{}
	for _, n := range strings.Fields(`SCAN HSCAN HGETALL HKEYS SMEMBERS LRANGE ZRANGE ZREVRANGE ZRANGEBYSCORE`) {
		m[n] = true
	}
	return m
}()

func isHeavyRead(name, script string) bool {
	if heavyReads[name] {
		return true
	}
	switch script {
	case shaScanBatch, shaBoundMapping, shaBoundMappingAttr, shaBoundedPrepare:
		return true
	}
	return false
}

// txnReadDisallowed reports why a read is refused inside MULTI for a
// non-admin principal (form A1: cursor scans never belong in a transaction).
func txnReadDisallowed(name, script string) string {
	switch name {
	case "SCAN", "HSCAN", "SSCAN", "ZSCAN":
		return name + " is not allowed inside MULTI"
	}
	if script == shaScanBatch || script == shaBoundedPrepare {
		return "scan script is not allowed inside MULTI"
	}
	return ""
}

// isASCIIToken reports whether b is a non-empty printable ASCII token with no
// whitespace or control characters (including NUL).
func isASCIIToken(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	for _, c := range b {
		if c <= ' ' || c >= 0x7f {
			return false
		}
	}
	return true
}

// costlyRead says why a read is refused to every principal but admin, or "".
func costlyRead(name string, args [][]byte, script string) string {
	if costlyReads[name] {
		return name + " is not used by any client"
	}
	switch name {
	case "SCAN":
		return scanOptions(name, args, 2)
	case "HSCAN":
		return scanOptions(name, args, 3)
	case "HGETALL", "HKEYS":
		// One field per slice of the whole volume; juicefs reads them with HSCAN.
		if len(args) >= 2 {
			if k := string(args[1]); k == "sliceRef" || k == "delSlices" {
				return name + " of " + k + ": use HSCAN"
			}
		}
	}
	switch script {
	case shaScanBatch:
		return scriptSize(args, 1, maxScriptScanCount)
	case shaBoundedPrepare:
		return scriptSize(args, 2, maxScriptRecords)
	}
	return ""
}

// scanOptions checks the options of SCAN/HSCAN from args[i] on. Redis reads
// option names as C strings, so an unknown or non-ASCII option is refused.
func scanOptions(name string, args [][]byte, i int) string {
	for ; i < len(args); i += 2 {
		opt := strings.ToUpper(string(args[i]))
		if !isASCIIToken(args[i]) || (opt != "MATCH" && opt != "COUNT" && opt != "TYPE") {
			return name + " with an option other than MATCH, COUNT or TYPE"
		}
		if opt == "COUNT" {
			if i+1 >= len(args) {
				return name + " with missing COUNT value"
			}
			if n, ok := RedisInt(args[i+1]); !ok || n <= 0 || n > maxScanCount {
				return name + " with a COUNT over 10000"
			}
		}
	}
	return ""
}

// scriptSize checks argument i (from 0) of a pinned script's ARGV.
func scriptSize(args [][]byte, i int, limit int64) string {
	if len(args) < 3 {
		return ""
	}
	nk, ok := RedisInt(args[2])
	if !ok || nk < 0 {
		return "script with a malformed key count"
	}
	idx := 3 + int(nk) + i
	if idx < 0 {
		return "script with a malformed key count"
	}
	if idx < len(args) {
		if n, ok := RedisInt(args[idx]); !ok || n > limit {
			return "script with a batch size over its limit"
		}
	}
	return ""
}

// ---------------------------------------------------------------------------
// Per-principal heavy-read concurrency gate (forms A2-A3).

type heavyGate struct {
	name string
	sem  chan struct{}
	refs int // guarded by Proxy.heavyMu
}

func (p *Proxy) getHeavyGate(name string) *heavyGate {
	p.heavyMu.Lock()
	defer p.heavyMu.Unlock()
	g := p.heavyReads[name]
	if g == nil {
		g = &heavyGate{
			name: name,
			sem:  make(chan struct{}, p.cfg.MaxHeavyReadsPerPrincipal),
		}
		p.heavyReads[name] = g
	}
	g.refs++
	return g
}

func (p *Proxy) putHeavyGate(g *heavyGate) {
	if g == nil {
		return
	}
	p.heavyMu.Lock()
	g.refs--
	if g.refs == 0 && p.heavyReads[g.name] == g {
		delete(p.heavyReads, g.name)
	}
	p.heavyMu.Unlock()
}

func (c *conn) acquireHeavyRead() (*heavyGate, error) {
	if c.p.cfg.MaxHeavyReadsPerPrincipal < 0 {
		return nil, nil
	}
	// Flush buffered upstream commands before waiting so earlier replies on
	// this connection can arrive and release slots.
	if err := c.flushUpstream(); err != nil {
		return nil, err
	}
	gate := c.p.getHeavyGate(c.principal.Name)
	t := time.NewTimer(c.p.cfg.HeavyReadWaitTimeout)
	defer t.Stop()
	// Acquire per-connection slot before per-principal slot so one wedged
	// connection cannot hold all of the principal's slots.
	select {
	case c.heavySem <- struct{}{}:
	case <-c.dead:
		c.p.putHeavyGate(gate)
		return nil, errClose
	case <-t.C:
		c.p.putHeavyGate(gate)
		return nil, errHeavyReadTimeout
	}
	select {
	case gate.sem <- struct{}{}:
		return gate, nil
	case <-c.dead:
		<-c.heavySem
		c.p.putHeavyGate(gate)
		return nil, errClose
	case <-t.C:
		<-c.heavySem
		c.p.putHeavyGate(gate)
		return nil, errHeavyReadTimeout
	}
}

func (c *conn) releaseHeavy(gate *heavyGate) {
	if gate == nil {
		return
	}
	<-gate.sem
	<-c.heavySem
	c.p.putHeavyGate(gate)
}

// ---------------------------------------------------------------------------
// Memory budget for held transactions (form B).
//
// The proxy holds a transaction's commands from its first command until Redis
// has answered EXEC (txnState). Four bounds apply, all counted in estimated
// heap memory (heldCost):
//   - Config.MaxTxnBytes: one transaction (KindWebDAV capped at txnFree);
//   - Config.MaxTxnPerPrincipal: all open transactions of one login together
//     (default MaxTxnBytes, so one login cannot hold the global budget);
//   - Config.MaxTxnTotal: all open transactions of all logins together;
//   - the first txnFree bytes of each transaction are uncharged, so ordinary
//     small metadata writes succeed even when large-transaction budgets are full.

// heldCost estimates the memory one held command takes: its Cmd, its
// arguments, and the keys Classify parsed.
func heldCost(args [][]byte, info Command) int64 {
	const (
		cmdSize = int64(unsafe.Sizeof(Cmd{})) * 3 / 2
		argSize = int64(unsafe.Sizeof([]byte{})) + 16
		keySize = int64(unsafe.Sizeof(KeyRef{})+unsafe.Sizeof("")) + 16
	)
	n := cmdSize + int64(len(args))*argSize + int64(len(info.Keys))*keySize
	for _, a := range args {
		n += int64(len(a))
	}
	for _, k := range info.Raw {
		n += int64(len(k))
	}
	return n
}

func (c *conn) txnLimit() int64 {
	if c.principal.Kind == KindWebDAV {
		return min(txnFree, c.p.cfg.MaxTxnBytes)
	}
	return c.p.cfg.MaxTxnBytes
}

func (p *Proxy) reserveTxnBudget(principal string, delta int64) string {
	if delta <= 0 {
		return ""
	}
	p.txnBudgetMu.Lock()
	defer p.txnBudgetMu.Unlock()
	if p.txnHeldByPrincipal[principal]+delta > p.cfg.MaxTxnPerPrincipal {
		p.Stats.txnRefused.Add(1)
		return "too many large transactions are open for this login"
	}
	if p.txnHeld+delta > p.cfg.MaxTxnTotal {
		p.Stats.txnRefused.Add(1)
		return "too many large transactions are open"
	}
	p.txnHeldByPrincipal[principal] += delta
	p.txnHeld += delta
	return ""
}

func (p *Proxy) releaseTxnBudget(principal string, delta int64) {
	if delta <= 0 {
		return
	}
	p.txnBudgetMu.Lock()
	p.txnHeld -= delta
	if p.txnHeld < 0 {
		p.txnHeld = 0
	}
	if cur := p.txnHeldByPrincipal[principal] - delta; cur <= 0 {
		delete(p.txnHeldByPrincipal, principal)
	} else {
		p.txnHeldByPrincipal[principal] = cur
	}
	p.txnBudgetMu.Unlock()
}

// TxnHeld returns the bytes currently charged to the process-wide held
// transaction budget.
func (p *Proxy) TxnHeld() int64 {
	p.txnBudgetMu.Lock()
	defer p.txnBudgetMu.Unlock()
	return p.txnHeld
}

// TxnHeldByPrincipal returns the bytes currently charged to one login's held
// transaction budget.
func (p *Proxy) TxnHeldByPrincipal(name string) int64 {
	p.txnBudgetMu.Lock()
	defer p.txnBudgetMu.Unlock()
	return p.txnHeldByPrincipal[name]
}

// hold adds one command to the open transaction, or returns the refusal text.
func (c *conn) hold(cm Cmd) (refused string) {
	t, p := c.txn, c.p
	t.bytes += heldCost(cm.Args, cm.Info)
	if t.bytes > c.txnLimit() {
		p.Stats.txnRefused.Add(1)
		return "the transaction is too large"
	}
	if d := t.bytes - txnFree - t.charged; d > 0 {
		if t.chargedPrincipal == "" {
			t.chargedPrincipal = c.principal.Name
		}
		if why := p.reserveTxnBudget(t.chargedPrincipal, d); why != "" {
			return why
		}
		t.charged += d
	}
	t.cmds = append(t.cmds, cm)
	return ""
}

// dropHeld forgets the commands of the open transaction and returns its
// charged budget.
func (c *conn) dropHeld() {
	if c.txn == nil {
		return
	}
	c.txn.cmds = nil
	if c.txn.charged > 0 {
		c.p.releaseTxnBudget(c.txn.chargedPrincipal, c.txn.charged)
		c.txn.charged = 0
	}
}

// refuseTxn poisons the open transaction, releases its held proxy memory and
// budget, and immediately sends DISCARD upstream on the first poison so Redis
// frees its buffered client->mstate in lockstep with dropHeld().
func (c *conn) refuseTxn(why string, reason Reason) error {
	if c.txn.poison == "" {
		c.txn.poison = why
		c.txn.poisonReason = reason
	}
	c.dropHeld()
	if !c.txn.discarded {
		c.txn.discarded = true
		c.p.Stats.discards.Add(1)
		if err := c.forward(strArgs("DISCARD"), slot{drop: true}); err != nil {
			return err
		}
	}
	return nil
}
