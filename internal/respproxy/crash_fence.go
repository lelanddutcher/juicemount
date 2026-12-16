package respproxy

import (
	"strconv"
	"strings"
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
//     recorded run; atomically INCRBYs each existing counter among nextchunk,
//     nextinode, nextsession by margin (never creating absent counters) and
//     records curr in LastRunIDKey.
//
// KEYS[1] = LastRunIDKey
// KEYS[2] = nextchunk
// KEYS[3] = nextinode
// KEYS[4] = nextsession
// ARGV[1] = current Redis run_id
// ARGV[2] = margin (CrashFenceIDMargin)
const crashFenceLua = `local prev = redis.call('GET', KEYS[1])
local curr = ARGV[1]
local margin = tonumber(ARGV[2])
if prev == curr then
  return {'match', 0}
end
local hasAny = 0
for i = 2, #KEYS do
  if redis.call('EXISTS', KEYS[i]) == 1 then
    hasAny = 1
    break
  end
end
if not prev then
  if hasAny == 0 then
    return {'unformatted', 0}
  end
  redis.call('SET', KEYS[1], curr)
  return {'init', 0}
end
local bumped = 0
for i = 2, #KEYS do
  if redis.call('EXISTS', KEYS[i]) == 1 then
    redis.call('INCRBY', KEYS[i], margin)
    bumped = bumped + 1
  end
end
redis.call('SET', KEYS[1], curr)
return {'fenced', bumped}`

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

// checkCrashFence inspects Redis's current run_id and, if Redis restarted since
// LastRunIDKey was durably recorded, atomically bumps existing JuiceFS ID
// counters (nextchunk, nextinode, nextsession) by CrashFenceIDMargin.
//
// It handles unformatted DBs, read-only replicas, and minimal/fake Redis
// servers safely without failing proxy startup.
func (p *Proxy) checkCrashFence() {
	v, err := p.side.Do(p.cfg.VolumeDB, strArgs("INFO", "server")...)
	if err != nil || v.Err() != nil || (v.Type != '$' && v.Type != '+' && v.Type != '=') {
		return
	}
	runID := parseInfoRunID(string(v.Str))
	if runID == "" {
		return
	}

	p.crashFenceMu.Lock()
	defer p.crashFenceMu.Unlock()
	if p.fencedRunID == runID {
		return
	}

	res, err := p.side.Do(p.cfg.VolumeDB, strArgs(
		"EVAL", crashFenceLua, "4",
		LastRunIDKey, "nextchunk", "nextinode", "nextsession",
		runID, strconv.FormatInt(CrashFenceIDMargin, 10),
	)...)
	if err != nil {
		p.Logf("respproxy: crash fence: eval failed: %v", err)
		return
	}
	if rerr := res.Err(); rerr != nil {
		p.Logf("respproxy: crash fence: redis refused update (read-only or unsupported): %v", rerr)
		return
	}
	if len(res.Elems) < 2 {
		return
	}
	status := string(res.Elems[0].Str)
	bumped := res.Elems[1].Int
	switch status {
	case "unformatted":
		// Do not cache fencedRunID so the fence arms as soon as the DB is formatted.
		return
	case "init":
		p.fencedRunID = runID
		p.Logf("respproxy: crash fence: recorded initial Redis run_id %s", runID)
	case "match":
		p.fencedRunID = runID
	case "fenced":
		p.fencedRunID = runID
		p.Logf("respproxy: crash fence: Redis run_id changed to %s; bumped %d existing counter(s) by +%d",
			runID, bumped, CrashFenceIDMargin)
	}
}
