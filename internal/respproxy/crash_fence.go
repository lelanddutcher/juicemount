package respproxy

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// LastRunIDKey records the Redis server run_id last observed by the proxy in
// VolumeDB. If Redis restarts cleanly or uncleanly (e.g. kill -9 losing the
// last second of AOF under appendfsync everysec), Redis generates a fresh
// run_id. Comparing the live run_id against LastRunIDKey lets the proxy fence
// off any IDs that may have been handed out before the crash and lost from AOF.
const LastRunIDKey = "jmproxy:v1:last_run_id"

// CrashFenceIDMargin is added to every existing JuiceFS ID allocator counter
// (nextchunk, nextinode, nextsession) when Redis restarts with a new run_id.
// 1,000,000 exceeds any batch/allocation burst that can occur within Redis's
// 1-second appendfsync everysec loss window while staying negligible relative
// to TrashInode (~9.22e18) and int64 limits.
const CrashFenceIDMargin int64 = 1_000_000

// crashFenceLua atomically checks and updates LastRunIDKey and bumps existing
// JuiceFS allocator counters when Redis restarted with a different run_id.
//
// Invariants:
//  1. prev == curr ("match"): proxy-only restart against the same Redis
//     instance; no counters are bumped.
//  2. prev absent and no counter exists ("unformatted"): DB is unformatted;
//     neither LastRunIDKey nor any counter key is created.
//  3. prev absent and at least one counter exists ("init"): first startup on a
//     formatted DB; records curr in LastRunIDKey without bumping existing
//     values so initial boot / tests with seeded counters keep exact IDs, and
//     every subsequent Redis restart observes prev ~= curr.
//  4. prev present and prev ~= curr ("fenced"): genuine Redis restart after a
//     recorded run. Every existing counter among nextchunk, nextinode, and
//     nextsession is validated (string type, canonical Redis integer, and
//     post-bump value within int64 and strictly below TrashInode for nextinode)
//     in a read-only pass BEFORE any INCRBY executes, so a corrupt or
//     near-overflow counter never causes partial mutations or repeated bumps.
//     Decimal string comparisons avoid Lua 5.1's 53-bit double precision limit.
//
// KEYS[1] = LastRunIDKey
// KEYS[2] = nextchunk
// KEYS[3] = nextinode
// KEYS[4] = nextsession
// ARGV[1] = current Redis run_id
// ARGV[2] = margin (CrashFenceIDMargin)
// ARGV[3] = max safe pre-bump value for nextchunk/nextsession (MaxInt64 - margin)
// ARGV[4] = max safe pre-bump value for nextinode (TrashInode - margin - 1)
const crashFenceLua = `local prev = redis.call('GET', KEYS[1])
local curr = ARGV[1]
local margin = tonumber(ARGV[2])
if prev == curr then
  return {'match', 0}
end
local existing = {}
for i = 2, #KEYS do
  if redis.call('EXISTS', KEYS[i]) == 1 then
    existing[#existing + 1] = i
  end
end
if not prev then
  if #existing == 0 then
    return {'unformatted', 0}
  end
  redis.call('SET', KEYS[1], curr)
  return {'init', 0}
end
local function validInt(raw, maxPos)
  if type(raw) ~= 'string' or #raw == 0 then return false end
  local neg = string.sub(raw, 1, 1) == '-'
  local digits = raw
  if neg then digits = string.sub(raw, 2) end
  if #digits == 0 or not string.match(digits, '^[0-9]+$') then return false end
  if #digits > 1 and string.sub(digits, 1, 1) == '0' then return false end
  if neg and digits == '0' then return false end
  local limit = maxPos
  if neg then limit = '9223372036854775808' end
  if #digits > #limit then return false end
  if #digits == #limit and digits > limit then return false end
  return true
end
for _, idx in ipairs(existing) do
  if redis.call('TYPE', KEYS[idx]).ok ~= 'string' then
    return redis.error_reply('crash fence: counter ' .. KEYS[idx] .. ' has non-string type')
  end
  local raw = redis.call('GET', KEYS[idx])
  local maxPos = ARGV[3]
  if idx == 3 then maxPos = ARGV[4] end
  if not validInt(raw, maxPos) then
    return redis.error_reply('crash fence: counter ' .. KEYS[idx] .. ' invalid or would overflow')
  end
end
for _, idx in ipairs(existing) do
  redis.call('INCRBY', KEYS[idx], margin)
end
redis.call('SET', KEYS[1], curr)
return {'fenced', #existing}`

// parseInfoRunID extracts the run_id field from a Redis `INFO server` reply.
func parseInfoRunID(info string) string {
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.HasPrefix(line, "run_id:") {
			return strings.TrimSpace(line[len("run_id:"):])
		}
	}
	return ""
}

func (p *Proxy) markCrashFenceDirty() {
	p.fenceDirty.Store(true)
}

// checkCrashFence inspects Redis's current run_id and, if Redis restarted since
// LastRunIDKey was durably recorded, atomically bumps existing JuiceFS ID
// counters (nextchunk, nextinode, nextsession) by CrashFenceIDMargin.
//
// Unformatted DBs, read-only replicas, and minimal/fake Redis servers without
// INFO run_id are handled safely without blocking proxy startup. Any other
// error after observing a live run_id marks the fence blocked so ID allocator
// commands fail closed until the fence completes cleanly.
func (p *Proxy) checkCrashFence() error {
	return p.checkCrashFenceCoalesced(time.Time{})
}

// checkCrashFenceOnDial verifies the crash fence when a client upstream
// connection dials, coalescing concurrent dials into a single INFO round-trip
// so a mid-run Redis restart is fenced before the first post-restart command.
func (p *Proxy) checkCrashFenceOnDial() {
	if p.closed.Load() {
		return
	}
	_ = p.checkCrashFenceCoalesced(time.Now())
}

// ensureCrashFenceForAlloc gates INCR/INCRBY allocations on nextchunk,
// nextinode, and nextsession: steady-state calls pay only two atomic loads,
// while any dirty or previously failed fence retries synchronously and fails
// closed if Redis still cannot complete the fence.
func (p *Proxy) ensureCrashFenceForAlloc() error {
	if !p.fenceDirty.Load() && !p.fenceBlocked.Load() {
		return nil
	}
	return p.checkCrashFenceCoalesced(time.Now())
}

func (p *Proxy) checkCrashFenceCoalesced(reqStart time.Time) error {
	if p.side == nil {
		return nil
	}
	p.crashFenceMu.Lock()
	defer p.crashFenceMu.Unlock()

	if !reqStart.IsZero() && !p.fenceDirty.Load() && !p.fenceBlocked.Load() && !p.fenceCheckedAt.Before(reqStart) {
		return nil
	}

	checkedAt := time.Now()
	v, err := p.side.Do(p.cfg.VolumeDB, strArgs("INFO", "server")...)
	if err != nil {
		p.fenceDirty.Store(true)
		if p.fencedRunID != "" || p.fenceBlocked.Load() {
			p.fenceBlocked.Store(true)
		}
		return err
	}
	if rerr := v.Err(); rerr != nil {
		p.fenceDirty.Store(true)
		p.fenceBlocked.Store(true)
		return rerr
	}
	if v.Type != '$' && v.Type != '+' && v.Type != '=' {
		// Minimal/fake test server that does not implement INFO server.
		p.fenceDirty.Store(false)
		p.fenceBlocked.Store(false)
		p.fenceCheckedAt = checkedAt
		return nil
	}
	runID := parseInfoRunID(string(v.Str))
	if runID == "" {
		p.fenceDirty.Store(false)
		p.fenceBlocked.Store(false)
		p.fenceCheckedAt = checkedAt
		return nil
	}

	if p.fencedRunID == runID && !p.fenceBlocked.Load() {
		p.fenceDirty.Store(false)
		p.fenceCheckedAt = checkedAt
		return nil
	}

	maxSafeInt64 := strconv.FormatInt(math.MaxInt64-CrashFenceIDMargin, 10)
	maxSafeInode := strconv.FormatUint(TrashInode-uint64(CrashFenceIDMargin)-1, 10)
	res, err := p.side.Do(p.cfg.VolumeDB, strArgs(
		"EVAL", crashFenceLua, "4",
		LastRunIDKey, "nextchunk", "nextinode", "nextsession",
		runID, strconv.FormatInt(CrashFenceIDMargin, 10), maxSafeInt64, maxSafeInode,
	)...)
	if err != nil {
		p.fenceDirty.Store(true)
		p.fenceBlocked.Store(true)
		p.Logf("respproxy: crash fence: eval failed: %v", err)
		return err
	}
	if rerr := res.Err(); rerr != nil {
		if strings.HasPrefix(strings.ToUpper(rerr.Error()), "READONLY") {
			p.fenceDirty.Store(false)
			p.fenceBlocked.Store(false)
			p.fenceCheckedAt = checkedAt
			p.Logf("respproxy: crash fence: redis is read-only; skipping write: %v", rerr)
			return nil
		}
		p.fenceDirty.Store(true)
		p.fenceBlocked.Store(true)
		p.Logf("respproxy: crash fence: redis refused update: %v", rerr)
		return rerr
	}
	if len(res.Elems) < 2 {
		p.fenceDirty.Store(true)
		p.fenceBlocked.Store(true)
		return errors.New("respproxy: crash fence: malformed Lua reply")
	}
	status := string(res.Elems[0].Str)
	bumped := res.Elems[1].Int
	switch status {
	case "unformatted":
		// Do not cache fencedRunID so the fence arms as soon as the DB is formatted.
		p.fenceDirty.Store(false)
		p.fenceBlocked.Store(false)
		p.fenceCheckedAt = checkedAt
		return nil
	case "init":
		p.fencedRunID = runID
		p.fenceDirty.Store(false)
		p.fenceBlocked.Store(false)
		p.fenceCheckedAt = checkedAt
		p.Logf("respproxy: crash fence: recorded initial Redis run_id %s", runID)
		return nil
	case "match":
		p.fencedRunID = runID
		p.fenceDirty.Store(false)
		p.fenceBlocked.Store(false)
		p.fenceCheckedAt = checkedAt
		return nil
	case "fenced":
		p.fencedRunID = runID
		p.fenceDirty.Store(false)
		p.fenceBlocked.Store(false)
		p.fenceCheckedAt = checkedAt
		p.Logf("respproxy: crash fence: Redis run_id changed to %s; bumped %d existing counter(s) by +%d",
			runID, bumped, CrashFenceIDMargin)
		return nil
	default:
		p.fenceDirty.Store(true)
		p.fenceBlocked.Store(true)
		return fmt.Errorf("respproxy: crash fence: unexpected status %q", status)
	}
}

// allocatesIDCounter reports whether any command in u (bare or inside MULTI)
// advances one of the crash-fenced JuiceFS allocator counters (nextchunk,
// nextinode, nextsession) with a positive net delta (INCR, INCRBY, or
// DECRBY -N, matching guard.go's counterDelta). Admin SET/DEL repairs are
// intentionally excluded so operators can fix a corrupt counter while
// allocations remain fenced closed.
func allocatesIDCounter(u *Unit) bool {
	for _, w := range u.Writes {
		switch w.Key.Shape {
		case "nextchunk", "nextinode", "nextsession":
			if d, ok := counterDelta(u.Cmds[w.Cmd]); ok && d > 0 {
				return true
			}
		}
	}
	return false
}
