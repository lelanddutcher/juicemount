package farmqueue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const claimLeaseTTL = 45 * time.Second
const trackedCustodyIndexKey = "juicefarm:watch:v2:custody:jobs"

var ErrClaimLost = errors.New("farm claim ownership lost")

const maxReadyPromotionsPerScan = 512
const maxReadyRecoveryInspectionsPerLane = 128

func maintenanceQueueKey(kind, class string, tracked bool) string {
	if tracked {
		return TrackedQueuePrefix + class + ":" + kind
	}
	return classQueue(kind, class)
}

const (
	// A single missed 30s heartbeat must not dump an entire render backlog onto
	// the slow CPU lane. Preserve ready work for two worker TTLs, then perform
	// the visible fallback if no compatible hardware has returned.
	readyFallbackGrace      = 2 * WorkerTTL
	readyFallbackSinceField = "unserviceable_since"
)

// Claim is the durable receipt for a job atomically moved from a ready lane to
// a worker processing list. Raw is retained so acknowledgement can remove the
// exact list entry without trusting mutable job fields.
type Claim struct {
	Job            Job
	Raw            string
	QueueKey       string
	WorkerID       string
	Token          string
	Generation     int64
	LeaseExpiresAt time.Time
	// reapExpired marks a reaper-built legacy claim: requeue only while Redis
	// agrees the delivery lease has expired.
	reapExpired bool
	// reapUnstarted marks a reaper-built legacy claim of a live worker: requeue
	// only a delivery that never started (see legacyUnstartedClaimGrace).
	reapUnstarted bool
}

func claimProcessingKey(claim Claim) string {
	if claim.Job.TrackedEpoch != "" {
		return TrackedProcessingPrefix + claim.WorkerID
	}
	return ProcessingPrefix + claim.WorkerID
}

func claimProcessingIndex(claim Claim) string {
	if claim.Job.TrackedEpoch != "" {
		return TrackedProcessingIndexKey
	}
	return ProcessingIndexKey
}

// legacyClaimReplayLua defines replayLegacyClaim, which finds the legacy
// receipt an earlier run of the claim script made with this token in the
// worker's processing list. A legacy claim has no lease, and the reaper
// returns a live worker's unstarted legacy receipt only after
// legacyUnstartedClaimGrace, so a claim whose reply was lost (go-redis resends
// the EVAL after EOF or a timeout; ClaimForWorker reuses the token of an EVAL
// that failed) must come back to the next run with that token, or it waits in
// that list until then. A token belongs to one ClaimForWorker caller until a
// claim is returned to it.
const legacyClaimReplayLua = `
local function replayLegacyClaim(processing, token)
  for _, held in ipairs(redis.call('LRANGE', processing, 0, -1)) do
    local ok, job = pcall(cjson.decode, held)
    if ok and type(job) == 'table' and type(job.id) == 'string' and
       redis.call('HGET', 'juicefarm:job:' .. job.id, 'delivery_token') == token then
      return held
    end
  end
  return nil
end
`

const claimForWorkerScript = legacyClaimReplayLua + `
local replayed = replayLegacyClaim(KEYS[4], ARGV[7])
if replayed then
  -- The worker learns of this delivery only now: its grace starts here.
  local job = cjson.decode(replayed)
  redis.call('HSET', 'juicefarm:job:' .. job.id,
    'delivery_claimed', ARGV[7] .. ':' .. redis.call('TIME')[1])
  return {'', replayed, '', KEYS[4]}
end
local controlRaw = redis.call('GET', KEYS[1])
if controlRaw then
  local controlOK, control = pcall(cjson.decode, controlRaw)
  if controlOK and control and control.paused then return {} end
end
if ARGV[6] == '1' and redis.call('EXISTS', KEYS[2]) == 0 then return {} end
local caps = cjson.decode(ARGV[2])
local decodeLimits = cjson.decode(ARGV[3])
local workerPin = ARGV[4]
local workerDisplay = ARGV[5]
local currentWorker = nil
local authoritativeRenderProfile = false
if ARGV[10] == 'render' then
  local heartbeatRaw = redis.call('GET', 'juicefarm:worker:' .. ARGV[1])
  if not heartbeatRaw then
    return {}
  end
  local heartbeatOK, heartbeat = pcall(cjson.decode, heartbeatRaw)
  if not heartbeatOK or type(heartbeat) ~= 'table' or heartbeat.id ~= ARGV[1] or
     heartbeat.role ~= 'render' or heartbeat.admission_blocked == true then
    return {}
  end
  local permitRaw = redis.call('GET', KEYS[2])
  local permitOK, permit = false, nil
  if permitRaw then permitOK, permit = pcall(cjson.decode, permitRaw) end
  local permitTTL = redis.call('PTTL', KEYS[2])
  local redisTime = redis.call('TIME')
  local permitNow = tonumber(redisTime[1])
  local permitChecked = nil
  -- Pre-H-2 publishers write only a canonical whole-second UTC checked_at.
  -- Same rule as legacyPermitCheckedUnix in storage_permit.go.
  local function legacyPermitChecked(text)
    if type(text) ~= 'string' then return nil end
    local y, mo, d, h, mi, se = string.match(text, '^(%d%d%d%d)%-(%d%d)%-(%d%d)T(%d%d):(%d%d):(%d%d)Z$')
    if not y then return nil end
    y, mo, d, h, mi, se = tonumber(y), tonumber(mo), tonumber(d), tonumber(h), tonumber(mi), tonumber(se)
    local monthDays = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
    if (y % 4 == 0 and y % 100 ~= 0) or y % 400 == 0 then monthDays[2] = 29 end
    if mo < 1 or mo > 12 or d < 1 or d > monthDays[mo] or h > 23 or mi > 59 or se > 59 then return nil end
    local cy = y
    if mo <= 2 then cy = cy - 1 end
    local era = math.floor(cy / 400)
    local yoe = cy - era * 400
    local doy = math.floor((153 * ((mo + 9) % 12) + 2) / 5) + d - 1
    local doe = yoe * 365 + math.floor(yoe / 4) - math.floor(yoe / 100) + doy
    return (era * 146097 + doe - 719468) * 86400 + h * 3600 + mi * 60 + se
  end
  if permitOK and type(permit) == 'table' then
    permitChecked = permit.checked_at_unix
    if permitChecked == nil then permitChecked = legacyPermitChecked(permit.checked_at) end
  end
  local function validPermitInteger(value)
    return type(value) == 'number' and value >= 0 and value <= 9007199254740991 and
      math.floor(value) == value
  end
  if not permitOK or type(permit) ~= 'table' or type(permit.source) ~= 'string' or permit.source == '' or
     not validPermitInteger(permitChecked) or permitChecked <= 0 or permitChecked > permitNow + 2 or
     permitNow - permitChecked >= 20 or
     not validPermitInteger(permit.available_bytes) or not validPermitInteger(permit.required_bytes) or
     (permit.total_bytes ~= nil and not validPermitInteger(permit.total_bytes)) or
     permit.available_bytes < permit.required_bytes or permitTTL <= 0 or permitTTL > 20000 then
    return {}
  end
  local benchmarks = heartbeat.benchmarks
  if type(benchmarks) ~= 'table' or type(benchmarks.probed_at) ~= 'string' or
     not string.match(benchmarks.probed_at, '^%d%d%d%d%-%d%d%-%d%dT%d%d:%d%d:%d%dZ$') or
     type(heartbeat.encoders or {}) ~= 'table' or type(heartbeat.decoders or {}) ~= 'table' or
     type(heartbeat.transcript_backends or {}) ~= 'table' or type(heartbeat.capabilities or {}) ~= 'table' or
     type(heartbeat.decode_limits or {}) ~= 'table' then
    return redis.error_reply('invalid render heartbeat profile')
  end
  currentWorker = heartbeat
  authoritativeRenderProfile = true
  caps = {cpu = true, ['worker:' .. ARGV[1]] = true}
  for _, value in ipairs(heartbeat.capabilities or {}) do
    if type(value) ~= 'string' then return redis.error_reply('invalid render heartbeat capabilities') end
    local encoder = string.match(value, '^encoder:(.+)$')
    local decoder = string.match(value, '^decoder:([^:]+)')
    local transcript = string.match(value, '^transcript:(.+)$')
    local measured = true
    if string.match(value, '^encoder:') then
      measured = false
      for _, candidate in ipairs(heartbeat.encoders or {}) do
        if encoder and candidate == encoder then measured = true break end
      end
    elseif string.match(value, '^decoder:') then
      measured = false
      for _, candidate in ipairs(heartbeat.decoders or {}) do
        if decoder and candidate == decoder then measured = true break end
      end
    elseif string.match(value, '^transcript:') then
      measured = false
      for _, candidate in ipairs(heartbeat.transcript_backends or {}) do
        if candidate == transcript and candidate ~= '' and string.lower(candidate) ~= 'cpu' then
          measured = true
          break
        end
      end
    end
    if measured then caps[value] = true end
  end
  for _, value in ipairs(heartbeat.encoders or {}) do
    if type(value) ~= 'string' then return redis.error_reply('invalid render heartbeat encoders') end
    caps['encoder:' .. value] = true
  end
  for _, value in ipairs(heartbeat.decoders or {}) do
    if type(value) ~= 'string' then return redis.error_reply('invalid render heartbeat decoders') end
    caps['decoder:' .. value] = true
  end
  for _, value in ipairs(heartbeat.transcript_backends or {}) do
    if type(value) ~= 'string' then return redis.error_reply('invalid render heartbeat transcript backends') end
    if value ~= '' and string.lower(value) ~= 'cpu' then caps['transcript:' .. value] = true end
  end
  local name = string.lower(string.gsub(heartbeat.name or '', '^%s*(.-)%s*$', '%1'))
  if #name > 0 and #name <= 64 and string.match(name, '^[a-z0-9_.-]+$') then
    workerPin = 'worker-name:' .. name
    workerDisplay = heartbeat.name
  else
    workerPin = 'worker:' .. ARGV[1]
    workerDisplay = ARGV[1]
  end
  caps[workerPin] = true
  decodeLimits = heartbeat.decode_limits or {}
elseif ARGV[6] == '1' and redis.call('EXISTS', KEYS[2]) == 0 then
  return {}
end
if authoritativeRenderProfile then
  if type(decodeLimits) ~= 'table' then
    return redis.error_reply('invalid render decode-limits profile')
  end
  for decoder, limit in pairs(decodeLimits) do
    if type(decoder) ~= 'string' or type(limit) ~= 'table' or
       type(limit.max_width) ~= 'number' or type(limit.max_height) ~= 'number' or
       limit.max_width < 0 or limit.max_height < 0 or
       math.floor(limit.max_width) ~= limit.max_width or
       math.floor(limit.max_height) ~= limit.max_height then
      return redis.error_reply('invalid render decode-limits profile')
    end
  end
end
-- Bounded, read-only scan. This Redis also serves every editor's filesystem
-- metadata, so one poll inspects at most ARGV[11] entries per lane from the
-- caller's per-lane cursor in ARGV[12] (positions counted from the claim
-- end), and reports where the next poll should continue. Skipped entries are not
-- rotated: a backlog no worker can serve costs no writes.
--
-- Enqueue pushes to the far end, so the cursor alone would reach new work only
-- after walking the backlog. Every enqueue path increments <lane>:seq with its
-- push and claims never touch it, so seq minus the caller's last seen value
-- (ARGV[13], -1 unknown) is exactly how many entries arrived. They join the
-- caller's owed count (ARGV[14]): the newest entries of the lane not yet
-- inspected. After the cursor window, so older eligible work in it wins, each
-- poll inspects the oldest owed entries, up to the same limit again; the rest
-- stay owed for the next poll. A claim found deep in a lane costs up to half a
-- lane walk to remove (see toClaimEnd), more than a poll's inspection.
local scanLimit = tonumber(ARGV[11]) or 64
local function csvNumbers(text, default)
  local values = {}
  for value in string.gmatch(text or '', '[^,]+') do
    table.insert(values, tonumber(value) or default)
  end
  return values
end
local cursors = csvNumbers(ARGV[12], 0)
local seenSeqs = csvNumbers(ARGV[13], -1)
local owedCounts = csvNumbers(ARGV[14], 0)
local scanState = {}
-- A candidate found deeper in its lane moves to the claim end first, so the
-- claim takes it with the same single-command transfer as the lane's head. The
-- lane is a list (checked or written as one above), so nothing between LREM and
-- RPUSH can fail and leave the raw outside every list. LREM walks from the
-- nearer end (up to half the lane); the values are identical, so removing
-- either copy is equivalent.
local function toClaimEnd(key, position, count, value)
  if position == 0 then return true end
  local direction = -1
  if position > count / 2 then direction = 1 end
  if redis.call('LREM', key, direction, value) ~= 1 then return false end
  redis.call('RPUSH', key, value)
  return true
end
for i = 8, #KEYS do
  local count = redis.call('LLEN', KEYS[i])
  local seq = tonumber(redis.call('GET', KEYS[i] .. ':seq') or '0') or 0
  local first = cursors[i - 7] or 0
  if first < 0 or first >= count or math.floor(first) ~= first then first = 0 end
  local last = math.min(count, first + scanLimit) - 1
  local owed = owedCounts[i - 7] or 0
  if owed < 0 or math.floor(owed) ~= owed then owed = 0 end
  local seen = seenSeqs[i - 7] or -1
  if seen >= 0 and seq > seen then owed = owed + seq - seen end
  if owed > count then owed = count end
  local candidates, positions, owedTaken = {}, {}, {}
  if last >= first then
    local window = redis.call('LRANGE', KEYS[i], -(last + 1), -(first + 1))
    for n = #window, 1, -1 do
      table.insert(candidates, window[n])
      table.insert(positions, first + #window - n)
      table.insert(owedTaken, 0)
    end
  end
  local regionSize = math.min(owed, scanLimit)
  if regionSize > 0 then
    -- Head indices owed-regionSize .. owed-1, inspected oldest first. An entry
    -- the window already covered is not inspected twice.
    local region = redis.call('LRANGE', KEYS[i], owed - regionSize, owed - 1)
    for j = #region, 1, -1 do
      local position = count - (owed - regionSize + j)
      if position < first or position > last then
        table.insert(candidates, region[j])
        table.insert(positions, position)
        table.insert(owedTaken, #region - j + 1)
      end
    end
  end
  for c = 1, #candidates do
    -- Inspect the candidate without removing it. Tracked execution claims
    -- must transfer directly from ready to processing after the worker index
    -- is durable, so a Lua runtime error cannot strand an unindexed raw.
    local position = positions[c]
    local raw = candidates[c]
    if raw then
      local sourceRaw = raw
      local eligible = true
      local staleRuntimePin = false
      local ok, job = pcall(cjson.decode, raw)
      if authoritativeRenderProfile then
        local kind = nil
        if job and job.kinds and #job.kinds == 1 then kind = job.kinds[1] end
        local admittedLane = false
        if kind == 'proxy' then
          admittedLane = currentWorker.encoders and #currentWorker.encoders > 0 and
            type(currentWorker.benchmarks.encode_fps) == 'number' and currentWorker.benchmarks.encode_fps > 0
          if admittedLane then
            for _, required in ipairs(job.required_capabilities or {}) do
              if string.match(required, '^decoder:') then
                admittedLane = currentWorker.decoders and #currentWorker.decoders > 0 and
                  type(currentWorker.benchmarks.decode_fps) == 'number' and currentWorker.benchmarks.decode_fps > 0
                break
              end
            end
          end
        elseif kind == 'derivatives' then
          admittedLane = currentWorker.decoders and #currentWorker.decoders > 0 and
            type(currentWorker.benchmarks.decode_fps) == 'number' and currentWorker.benchmarks.decode_fps > 0
        elseif kind == 'transcript' then
          for _, backend in ipairs(currentWorker.transcript_backends or {}) do
            if type(backend) == 'string' and backend ~= '' and string.lower(backend) ~= 'cpu' then
              admittedLane = type(currentWorker.benchmarks.transcript_x_realtime) == 'number' and
                currentWorker.benchmarks.transcript_x_realtime > 0
              break
            end
          end
        end
        if not admittedLane then eligible = false end
      end
      if ok and job and job.required_capabilities then
        for _, required in ipairs(job.required_capabilities) do
          if not caps[required] then
            local pinned = string.match(required, '^worker:(.+)$')
              if pinned and redis.call('EXISTS', 'juicefarm:worker:' .. pinned) == 0 then
              staleRuntimePin = true
            else
              eligible = false
              break
            end
          end
        end
      end
      if eligible and job and job.required_capabilities and
          job.source_video_width and job.source_video_height then
        local decoder = nil
        for _, required in ipairs(job.required_capabilities) do
          decoder = string.match(required, '^decoder:([^:]+)$')
          if decoder then break end
        end
        if decoder then
          local limit = decodeLimits[decoder]
          local width = tonumber(job.source_video_width) or 0
          local height = tonumber(job.source_video_height) or 0
          if width > 0 and height > 0 and
              (not limit or (tonumber(limit.max_width) or 0) < width or
               (tonumber(limit.max_height) or 0) < height) then
            eligible = false
          end
        end
      end
      if eligible and job and job.id and redis.call('HEXISTS', 'juicefarm:job:' .. job.id, 'held_token') == 1 then
        eligible = false
      end
      if eligible then
        local reclaimedOwner = nil
        local processing = KEYS[4]
        local processingIndex = KEYS[3]
        if job and job.tracked_epoch then
          processing = KEYS[6]
          processingIndex = KEYS[5]
          local statusType = redis.call('TYPE', 'juicefarm:job:' .. job.id).ok
          local processingType = redis.call('TYPE', processing).ok
          local processingIndexType = redis.call('TYPE', processingIndex).ok
          local leaseIndexType = redis.call('TYPE', KEYS[7]).ok
          local custodyIndexType = redis.call('TYPE', 'juicefarm:watch:v2:custody:jobs').ok
          if (statusType ~= 'hash' and statusType ~= 'none') or
             (processingType ~= 'list' and processingType ~= 'none') or
             (processingIndexType ~= 'set' and processingIndexType ~= 'none') or
             (leaseIndexType ~= 'zset' and leaseIndexType ~= 'none') or
             (custodyIndexType ~= 'set' and custodyIndexType ~= 'none') then
            return redis.error_reply('invalid tracked claim key type')
          end
          local statusKey = 'juicefarm:job:' .. job.id
          local phase = redis.call('HGET', statusKey, 'claim_phase')
          local retiredPlannerLease = phase == 'running' and
            redis.call('HGET', statusKey, 'status') == 'queued' and
            not redis.call('HGET', statusKey, 'claim_token') and
            not redis.call('HGET', statusKey, 'lease_owner') and
            not redis.call('HGET', statusKey, 'lease_expires_unix')
          if phase == 'transfer' or phase == 'reserved' or
             (phase == 'running' and not retiredPlannerLease) then
            eligible = false
          elseif phase == 'reclaiming' then
            local owner = redis.call('HGET', statusKey, 'lease_owner')
            if not owner or owner == '' then
              eligible = false
            else
              local oldProcessing = 'juicefarm:watch:v2:processing:' .. owner
              local oldType = redis.call('TYPE', oldProcessing).ok
              if oldType ~= 'list' and oldType ~= 'none' then
                return redis.error_reply('invalid reclaiming tracked processing key type')
              end
              if redis.call('LPOS', oldProcessing, raw) then
                eligible = false
              else
                reclaimedOwner = owner
              end
            end
          end
        end
        if eligible and staleRuntimePin and job then
          local requirements = {}
          for _, required in ipairs(job.required_capabilities or {}) do
            local pinned = string.match(required, '^worker:(.+)$')
            if pinned and not caps[required] and
                redis.call('EXISTS', 'juicefarm:worker:' .. pinned) == 0 then
              if workerPin ~= '' then table.insert(requirements, workerPin) end
            else
              table.insert(requirements, required)
            end
          end
          job.required_capabilities = requirements
          job.selected_worker = ARGV[5]
          raw = cjson.encode(job)
          if job.id and not job.tracked_epoch then
            redis.call('HSET', 'juicefarm:job:' .. job.id,
              'target_worker', workerDisplay, 'payload', raw)
          end
        end
        if eligible then
          if job and job.tracked_epoch then
            -- SADD can fail before ownership moves; that leaves the raw ready.
            -- Record the new owner and generation before the nonrollbackable
            -- move. Recovery can resolve either side of an interrupted move.
            local statusKey = 'juicefarm:job:' .. job.id
            local generation = tonumber(redis.call('HGET', statusKey, 'claim_generation') or '0')
            if not generation or generation < 0 or generation >= 9007199254740991 or
               math.floor(generation) ~= generation then
              return redis.error_reply('invalid tracked claim generation')
            end
            generation = generation + 1
            local custodyRaw = raw
            if redis.call('TYPE', KEYS[i]).ok ~= 'list' then
              return redis.error_reply('invalid tracked ready key type')
            end
            redis.call('SADD', 'juicefarm:watch:v2:custody:jobs', job.id)
            redis.call('SADD', processingIndex, ARGV[1])
            redis.call('HSET', statusKey, 'claim_phase', 'transfer',
              'claim_generation', generation, 'claim_token', ARGV[7],
              'lease_owner', ARGV[1], 'custody_source', KEYS[i],
              'custody_raw', sourceRaw, 'custody_processing_raw', custodyRaw)
            if not toClaimEnd(KEYS[i], position, count, sourceRaw) then
              return redis.error_reply('tracked ready claim disappeared')
            end
            local moved = redis.call('LMOVE', KEYS[i], processing, 'RIGHT', 'LEFT')
            if not moved then return redis.error_reply('tracked ready claim disappeared') end
            if moved ~= sourceRaw then return redis.error_reply('tracked ready claim changed') end
            if raw ~= sourceRaw then
              redis.call('LSET', processing, 0, raw)
              redis.call('HSET', statusKey, 'target_worker', workerDisplay,
                'payload', raw)
            end
          else
            if not toClaimEnd(KEYS[i], position, count, sourceRaw) then
              return redis.error_reply('ready claim disappeared')
            end
            redis.call('RPOP', KEYS[i])
            redis.call('LPUSH', processing, raw)
            redis.call('SADD', processingIndex, ARGV[1])
            if job and job.id then
              local statusKey = 'juicefarm:job:' .. job.id
              -- Legacy status retention starts at a terminal state. Records from
              -- older producers still carry an enqueue-time TTL; never let one
              -- expire under a live delivery. A record that already expired (or
              -- only holds maintenance markers) is rebuilt and re-indexed so the
              -- delivery stays visible and later receives its terminal TTL.
              redis.call('PERSIST', statusKey)
              if redis.call('HEXISTS', statusKey, 'id') == 0 then
                local function text(v) if type(v) == 'string' then return v end return '' end
                local kinds = ''
                if type(job.kinds) == 'table' then
                  for n, kind in ipairs(job.kinds) do
                    if n > 1 then kinds = kinds .. ',' end
                    kinds = kinds .. text(kind)
                  end
                end
                redis.call('HSET', statusKey, 'id', text(job.id), 'path', text(job.path), 'kinds', kinds,
                  'producer', text(job.producer), 'enqueued_at', text(job.enqueued_at), 'payload', raw)
                redis.call('HSETNX', statusKey, 'status', 'queued')
                local now = redis.call('TIME')
                redis.call('ZADD', 'juicefarm:jobs', 'NX',
                  string.format('%.0f', tonumber(now[1]) * 1000000 + tonumber(now[2])), job.id)
              end
              -- The claim time, bound to its token, lets the reaper return a
              -- delivery a live worker never starts (legacyUnstartedClaimGrace).
              -- A new delivery: an earlier one's requeue marker no longer
              -- answers for this token.
              local claimedAt = redis.call('TIME')
              redis.call('HSET', statusKey, 'delivery_token', ARGV[7],
                'delivery_claimed', ARGV[7] .. ':' .. claimedAt[1])
              redis.call('HDEL', statusKey, 'requeued_by')
            end
          end
        end
        local leaseExpires = false
        if eligible and job and job.tracked_epoch then
          local leaseNow = redis.call('TIME')
          leaseExpires = tonumber(leaseNow[1]) + 45
          if not job.parent_id then
            redis.call('HSET', 'juicefarm:job:' .. job.id,
              'status', 'running', 'claim_token', ARGV[7], 'claim_phase', 'running',
              'lease_owner', ARGV[1], 'lease_expires_at', ARGV[8],
              'lease_expires_unix', leaseExpires)
          else
            redis.call('HSET', 'juicefarm:job:' .. job.id,
              'claim_token', ARGV[7], 'claim_phase', 'reserved',
              'lease_owner', ARGV[1], 'lease_expires_at', ARGV[8],
              'lease_expires_unix', leaseExpires)
          end
          redis.call('ZADD', KEYS[7], leaseExpires, job.id)
          redis.call('HDEL', 'juicefarm:job:' .. job.id,
            'custody_source', 'custody_raw', 'custody_processing_raw')
          redis.call('SREM', 'juicefarm:watch:v2:custody:jobs', job.id)
        end
        if eligible then
          if reclaimedOwner and reclaimedOwner ~= ARGV[1] then
            local oldProcessing = 'juicefarm:watch:v2:processing:' .. reclaimedOwner
            if redis.call('LLEN', oldProcessing) == 0 then
              redis.call('SREM', KEYS[5], reclaimedOwner)
            end
          end
          -- The claimed entry is gone. Within the window its position is the
          -- next unseen one; nearer the claim end it shifts the cursor down by
          -- one. A claim among the owed entries means the whole window was
          -- inspected first and held nothing eligible, so the cursor moves past
          -- it; otherwise steady new work would park the cursor and the older
          -- work beyond the window would never be reached.
          local nextCursor = first
          if owedTaken[c] > 0 then
            nextCursor = last + 1
            if position < first then nextCursor = last end
            if nextCursor >= count - 1 then nextCursor = 0 end
          elseif position < first then
            nextCursor = first - 1
          elseif position <= last then
            nextCursor = position
          end
          -- Owed entries newer than a claimed one stay owed. A window claim of
          -- an owed entry (the lane is short, or the cursor reached the
          -- newest entries) takes one off what is owed.
          local owedAfter = owed
          if owedTaken[c] > 0 then
            owedAfter = owed - owedTaken[c]
          elseif count - 1 - position < owed then
            owedAfter = owed - 1
          end
          table.insert(scanState, string.format('%d:%d:%d:%d', nextCursor, count - 1, seq, owedAfter))
          local state = table.concat(scanState, ',')
          if job and job.tracked_epoch then
            return {state, raw, KEYS[i], processing, redis.call('HGET', 'juicefarm:job:' .. job.id, 'claim_generation'), tostring(leaseExpires)}
          end
          return {state, raw, KEYS[i], processing}
        end
      end
    end
  end
  local nextCursor = last + 1
  if nextCursor >= count then nextCursor = 0 end
  table.insert(scanState, string.format('%d:%d:%d:%d', nextCursor, count, seq, owed - regionSize))
end
return {table.concat(scanState, ',')}`

// ClaimForWorker polls the worker's eligible lanes and atomically moves one raw
// job into its processing list. Unlike BRPOP, a worker crash cannot lose the
// entry: RecoverAbandonedWorkers can see and requeue the durable receipt.
//
// Callers must not run ClaimForWorker concurrently for the same worker: the
// worker keeps one unconfirmed claim token, and a second concurrent call's
// unconfirmed token would be dropped.
func (c *Client) ClaimForWorker(ctx context.Context, timeout time.Duration, w Worker) (Claim, bool, error) {
	if w.AdmissionBlocked {
		return Claim{}, false, nil
	}
	keys := WorkerQueueKeys(w)
	if len(keys) == 0 {
		return Claim{}, false, nil
	}
	deadline := time.Now().Add(timeout)
	processingKey := ProcessingPrefix + w.ID
	trackedProcessingKey := TrackedProcessingPrefix + w.ID
	capabilities, _ := json.Marshal(workerCapabilitySet(w))
	decodeLimits, _ := json.Marshal(w.DecodeLimits)
	if string(decodeLimits) == "null" {
		decodeLimits = []byte("{}")
	}
	scriptKeys := append([]string{ControlKey, StoragePermitKey, ProcessingIndexKey, processingKey,
		TrackedProcessingIndexKey, trackedProcessingKey, LeaseIndexKey}, keys...)
	requireStoragePermit := "0"
	if w.RequireStoragePermit {
		requireStoragePermit = "1"
	}
	scan := c.claimScanFor(w.ID)
	if timeout <= 0 {
		// A single poll covers every lane once from the claim end, as the
		// unbounded scan did, in bounded steps.
		scan.restart()
	}
	steps, maxSteps := 0, 0
	// Every poll of this call sends the same token, and until a claim is
	// returned the next call sends it again, so a run whose reply was lost is
	// replayed rather than left behind (see legacyClaimReplayLua).
	token, unconfirmed, spent := scan.takeToken(), false, false
	defer func() {
		if !spent {
			scan.keepToken(token, unconfirmed)
		}
	}()
	for {
		requestStart := time.Now()
		expires := time.Now().Add(claimLeaseTTL)
		cursors, seqs, owed := scan.scanArgs(keys)
		res, err := c.rdb.Eval(ctx, claimForWorkerScript, scriptKeys, w.ID, string(capabilities), string(decodeLimits),
			workerPinCapability(w), workerDisplayName(w), requireStoragePermit,
			token, expires.UTC().Format(time.RFC3339), expires.Unix(), w.Role,
			claimScanBatch, cursors, seqs, owed).StringSlice()
		if err != nil && err != redis.Nil {
			// The script may have claimed a job before the reply was lost.
			unconfirmed = true
			return Claim{}, false, err
		}
		unconfirmed = false
		cycleDone := true
		if len(res) >= 1 {
			cycleDone = scan.observe(keys, res[0])
		}
		if len(res) >= 4 {
			spent = true
			scan.claimed()
			res = res[1:]
			var job Job
			if err := json.Unmarshal([]byte(res[0]), &job); err != nil {
				_ = c.rdb.LRem(ctx, res[2], 1, res[0]).Err()
				return Claim{}, false, fmt.Errorf("decode claimed job: %w", err)
			}
			var generation int64
			if len(res) >= 4 {
				generation, err = strconv.ParseInt(res[3], 10, 64)
				if err != nil {
					return Claim{}, false, fmt.Errorf("decode claim generation: %w", err)
				}
			}
			claim := Claim{Job: job, Raw: res[0], QueueKey: res[1], WorkerID: w.ID, Token: token, Generation: generation}
			if claim.QueueKey == "" {
				claim.QueueKey = QueueKeyFor(&job) // a replayed receipt does not record its lane
			}
			if len(res) >= 5 {
				_, parseErr := strconv.ParseInt(res[4], 10, 64)
				if parseErr != nil {
					return Claim{}, false, fmt.Errorf("decode claim lease: %w", parseErr)
				}
				// The worker's clock may differ from Redis. The request start is a
				// conservative local bound on when Redis could have granted the lease.
				claim.LeaseExpiresAt = requestStart.Add(claimLeaseTTL - 2*time.Second)
			}
			return claim, true, nil
		}
		if timeout <= 0 {
			// The step cap ends the pass if lanes grow faster than one step reads.
			steps++
			if maxSteps == 0 {
				maxSteps = scan.stepsToCover(keys)
			}
			if cycleDone || steps >= maxSteps {
				return Claim{}, false, nil
			}
			continue
		}
		// One poll covers at most claimScanBatch entries per lane. Until every
		// lane has been covered, continue from the cursors; a covered backlog
		// with nothing eligible backs off instead of rescanning.
		delay := scan.stepDelay()
		if cycleDone {
			delay = scan.idleDelay()
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return Claim{}, false, nil
		}
		if delay > remaining {
			delay = remaining
		}
		select {
		case <-ctx.Done():
			return Claim{}, false, ctx.Err()
		case <-time.After(delay):
		}
	}
}

const findLegacyClaimReplayScript = legacyClaimReplayLua + `
return replayLegacyClaim(KEYS[1], ARGV[1]) or false`

// ReleaseUnconfirmedClaim returns to its lane a legacy job that this worker's
// last failed claim may have taken without the reply reaching it. The next
// ClaimForWorker call would return that job; a worker that stops claiming
// while it lives (disabled, paused, draining, blocked) calls this instead, so
// the job does not wait for it. It reports whether a job was released.
func (c *Client) ReleaseUnconfirmedClaim(ctx context.Context, w Worker) (bool, error) {
	scan := c.claimScanFor(w.ID)
	token := scan.takeUnconfirmedToken()
	if token == "" {
		return false, nil
	}
	released, err := c.releaseLegacyClaimByToken(ctx, w.ID, token)
	scan.keepToken(token, err != nil)
	return released, err
}

func (c *Client) releaseLegacyClaimByToken(ctx context.Context, workerID, token string) (bool, error) {
	raw, err := c.rdb.Eval(ctx, findLegacyClaimReplayScript, []string{ProcessingPrefix + workerID}, token).Text()
	if err == redis.Nil {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var job Job
	if err := json.Unmarshal([]byte(raw), &job); err != nil {
		return false, fmt.Errorf("decode unconfirmed claim: %w", err)
	}
	// The job never ran: keep its route, attempts and routing note.
	note, err := c.rdb.HGet(ctx, JobHashPrefix+job.ID, "error").Result()
	if err != nil && err != redis.Nil {
		return false, err
	}
	claim := Claim{Job: job, Raw: raw, WorkerID: workerID, Token: token}
	if err := c.RequeueClaimSameRoute(ctx, claim, note); err != nil {
		if errors.Is(err, ErrClaimLost) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

const (
	// claimScanBatch bounds the ready entries one claim poll inspects per lane,
	// once in the cursor window and once among newly enqueued entries. The claim
	// script runs inside the metadata Redis, so a poll's cost must not grow with
	// a backlog this worker cannot serve.
	claimScanBatch = 64
	// The polls that continue a partly covered backlog start claimScanStepDelay
	// apart and double with each poll that claims nothing, up to
	// claimScanStepMax, so a backlog this worker cannot serve costs Redis about
	// four short scripts a second however much ineligible work keeps arriving.
	// New entries do not speed it up: the next poll inspects them anyway.
	claimScanStepDelay = 25 * time.Millisecond
	claimScanStepMax   = 250 * time.Millisecond
	// An idle worker polls at claimIdleBase after a full fruitless pass, doubling
	// to claimIdleMax. Only a claim resets the pacing.
	claimIdleBase = 250 * time.Millisecond
	claimIdleMax  = 2 * time.Second
)

// claimScanState is one worker's position in its ready lanes. It lives in the
// process, not in Redis: a poll that claims nothing then writes nothing, and a
// restart only restarts the scan from the claim end.
type claimScanState struct {
	mu      sync.Mutex
	cursors map[string]int64
	lengths map[string]int64
	// seqs is each lane's LaneSeqKey value at the last poll; owed is how many
	// of the lane's newest entries have arrived since and are not inspected.
	seqs    map[string]int64
	owed    map[string]int64
	covered map[string]bool
	idle    time.Duration
	// fruitless counts consecutive polls that claimed nothing.
	fruitless int
	// token is the claim token the next ClaimForWorker call sends; while a
	// call holds it, it is empty. unconfirmed says the last EVAL that sent it
	// failed, so it may have claimed a job this process has not seen.
	token       string
	unconfirmed bool
}

// takeToken hands the caller the pending claim token, or a new one.
func (s *claimScanState) takeToken() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	token := s.token
	s.token, s.unconfirmed = "", false
	if token == "" {
		token = NewID()
	}
	return token
}

// keepToken returns a token no claim was returned for, so the next call can
// replay a claim whose reply was lost. An unconfirmed token wins over a
// confirmed one; only one is kept, which is why callers must not claim
// concurrently for one worker.
func (s *claimScanState) keepToken(token string, unconfirmed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.token == "" || unconfirmed && !s.unconfirmed {
		s.token, s.unconfirmed = token, unconfirmed
	}
}

// takeUnconfirmedToken hands the caller the pending token only if it is
// unconfirmed.
func (s *claimScanState) takeUnconfirmedToken() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.unconfirmed {
		return ""
	}
	token := s.token
	s.token, s.unconfirmed = "", false
	return token
}

func newClaimScanState() *claimScanState {
	return &claimScanState{cursors: map[string]int64{}, lengths: map[string]int64{},
		seqs: map[string]int64{}, owed: map[string]int64{}, covered: map[string]bool{}}
}

func (c *Client) claimScanFor(workerID string) *claimScanState {
	c.scanMu.Lock()
	defer c.scanMu.Unlock()
	if c.scans == nil {
		c.scans = make(map[string]*claimScanState)
	}
	scan := c.scans[workerID]
	if scan == nil {
		scan = newClaimScanState()
		c.scans[workerID] = scan
	}
	return scan
}

// laneArg renders one per-lane value for the script, missing for unknown.
func laneArg(keys []string, values map[string]int64, missing int64) string {
	parts := make([]string, len(keys))
	for i, key := range keys {
		value, ok := values[key]
		if !ok {
			value = missing
		}
		parts[i] = strconv.FormatInt(value, 10)
	}
	return strings.Join(parts, ",")
}

// scanArgs returns the cursors, last seen sequences (-1 unknown) and owed
// counts the claim script reads as ARGV[12..14].
func (s *claimScanState) scanArgs(keys []string) (cursors, seqs, owed string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return laneArg(keys, s.cursors, 0), laneArg(keys, s.seqs, -1), laneArg(keys, s.owed, 0)
}

// observe records the script's per-lane "next:length:seq:owed" report and
// says whether every lane has been covered since the last full pass. A lane is
// covered when its cursor returns to the claim end with nothing owed.
func (s *claimScanState) observe(keys []string, report string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if report != "" {
		for i, entry := range strings.Split(report, ",") {
			if i >= len(keys) {
				break
			}
			fields := strings.Split(entry, ":")
			if len(fields) != 4 {
				continue
			}
			var values [4]int64
			valid := true
			for f, field := range fields {
				v, err := strconv.ParseInt(field, 10, 64)
				if err != nil {
					valid = false
					break
				}
				values[f] = v
			}
			if !valid {
				continue
			}
			key := keys[i]
			cursor, size, seq, owed := values[0], values[1], values[2], values[3]
			s.cursors[key] = cursor
			s.lengths[key] = size
			s.seqs[key] = seq
			s.owed[key] = owed
			if owed > 0 {
				s.covered[key] = false
			} else if cursor == 0 {
				s.covered[key] = true
			}
		}
	}
	for _, key := range keys {
		if !s.covered[key] {
			return false
		}
	}
	clear(s.covered)
	return true
}

func (s *claimScanState) restart() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.cursors)
	clear(s.covered)
}

func (s *claimScanState) claimed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.idle = 0
	s.fruitless = 0
}

// stepDelay records a poll that claimed nothing and returns the pause before
// the next one while a pass is still in progress.
func (s *claimScanState) stepDelay() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fruitless++
	delay := claimScanStepDelay
	for i := 1; i < s.fruitless && delay < claimScanStepMax; i++ {
		delay *= 2
	}
	return min(delay, claimScanStepMax)
}

func (s *claimScanState) idleDelay() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idle <= 0 {
		s.idle = claimIdleBase
	} else if s.idle < claimIdleMax {
		s.idle = min(2*s.idle, claimIdleMax)
	}
	return s.idle
}

// stepsToCover is how many bounded polls one pass over the longest lane needs,
// plus one for a lane the first poll found mid-cycle.
func (s *claimScanState) stepsToCover(keys []string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	var longest int64
	for _, key := range keys {
		longest = max(longest, s.lengths[key])
	}
	return int(longest/claimScanBatch) + 2
}

// RecoverUnserviceableReady demotes queued render jobs when no active render
// profile can satisfy their exact verified capability. This covers the window
// where a GPU disappears after scheduling but before it claims the job.
func (c *Client) RecoverUnserviceableReady(ctx context.Context) (int, error) {
	workers, err := c.ActiveWorkers(ctx)
	if err != nil {
		return 0, err
	}
	sort.SliceStable(workers, func(i, j int) bool {
		return workers[i].Benchmarks.EncodeFPS > workers[j].Benchmarks.EncodeFPS
	})
	activeWorkerIDs := make(map[string]bool, len(workers))
	for _, worker := range workers {
		activeWorkerIDs[worker.ID] = true
	}
	recovered := 0
	for _, tracked := range []bool{false, true} {
		for _, kind := range []string{KindDerivatives, KindProxy, KindTranscript} {
			key := maintenanceQueueKey(kind, QueueClassRender, tracked)
			// Claims pop from the right. Inspect only the jobs that can block the next
			// claim, rather than rewriting an entire multi-thousand-item backlog when
			// one container restarts with a new legacy runtime ID.
			raws, err := c.rdb.LRange(ctx, key, -maxReadyRecoveryInspectionsPerLane, -1).Result()
			if err != nil {
				return recovered, err
			}
			for _, raw := range raws {
				var job Job
				if json.Unmarshal([]byte(raw), &job) != nil {
					continue
				}
				serviceable := false
				for _, worker := range workers {
					if worker.Role == QueueClassRender &&
						workerCanClaimOrAdoptStaleRuntimePin(worker, job, activeWorkerIDs) {
						serviceable = true
						break
					}
				}
				if serviceable {
					// A prior miss recovered before the grace expired. Clear the durable
					// timer so a later independent outage receives its own full window.
					_ = c.rdb.HDel(ctx, JobHashPrefix+job.ID, readyFallbackSinceField).Err()
					continue
				}
				targetClass := QueueClassCPU
				reason := "render capability went offline before claim; queued CPU fallback"
				if kind == KindDerivatives && job.DerivativePass == DerivativePassPreviews {
					if _, decoder, ok := preferredHardwareDecoderWorkerForSourceWithLoad(
						workers, job.SourceVideoCodec, job.SourceVideoProfile, job.SourcePixelFormat, job.SourceVideoWidth, job.SourceVideoHeight, nil,
					); ok {
						targetClass = QueueClassRender
						job.QueueClass = QueueClassRender
						job.SelectedBackend = decoder
						job.SelectedWorker = ""
						job.RequiredCapabilities = DecoderSourceRequirements(
							decoder, job.SourceVideoCodec, job.SourceVideoProfile, job.SourcePixelFormat,
						)
						reason = "selected decoder went offline; re-routed to active verified hardware"
					} else {
						job.QueueClass = QueueClassCPU
						job.RequiredCapabilities = []string{"cpu"}
						job.SelectedBackend = "cpu-decode"
						job.SelectedWorker = ""
						reason = "verified video decoder went offline before claim; queued explicit CPU decode fallback"
					}
				} else if kind == KindProxy {
					candidate := job
					candidate.QueueClass = ""
					candidate.RequiredCapabilities = nil
					candidate.SelectedBackend = ""
					candidate.SelectedWorker = ""
					candidate.RoutingReason = ""
					candidate.VCodec = ""
					routeJobWithWorkers(&candidate, workers, nil)
					if candidate.QueueClass == QueueClassRender {
						targetClass = QueueClassRender
						job = candidate
						reason = "selected render capability went offline; re-routed to active hardware"
					} else {
						job = candidate
					}
				} else if selected, backend, ok := preferredTranscriptWorker(workers); ok {
					targetClass = QueueClassRender
					job.QueueClass = QueueClassRender
					job.SelectedBackend = backend
					job.SelectedWorker = workerDisplayName(selected)
					job.RequiredCapabilities = []string{"transcript:" + backend, workerPinCapability(selected)}
					reason = "selected render capability went offline; re-routed to active hardware"
				} else {
					job.QueueClass = QueueClassCPU
					job.RequiredCapabilities = []string{"cpu"}
					job.SelectedBackend = "cpu"
					job.SelectedWorker = ""
				}
				if targetClass == QueueClassCPU {
					elapsed, err := c.readyFallbackGraceElapsed(ctx, JobHashPrefix+job.ID)
					if err != nil {
						return recovered, err
					}
					if !elapsed {
						continue
					}
				}
				// Losing the selected worker before claim is an availability event,
				// not an execution attempt and never proof that the source cannot use
				// hardware. Preserve both retry counters. Clear any stale
				// terminal bit carried by a previously promoted legacy child so the
				// queued CPU fallback can be promoted again when hardware returns.
				job.CPUFallbackLocked = false
				if targetClass == QueueClassCPU {
					job.CPUFallbackLocked = false
					if strings.TrimSpace(job.RoutingReason) == "" {
						job.RoutingReason = reason
					} else {
						reason = job.RoutingReason
					}
				}
				nextRaw, err := json.Marshal(job)
				if err != nil {
					continue
				}
				const script = `
if redis.call('HEXISTS', KEYS[3], 'held_token') == 1 then return 0 end
if redis.call('LREM', KEYS[1], 1, ARGV[1]) == 1 then
  redis.call('LPUSH', KEYS[2], ARGV[2])
  redis.call('INCR', KEYS[2] .. ':seq')
  redis.call('HSET', KEYS[3], 'status', 'queued', 'backend', ARGV[3],
	'target_worker', ARGV[4], 'queue_class', ARGV[5], 'attempts', ARGV[6],
	'hardware_failures', ARGV[7], 'error', ARGV[8], 'payload', ARGV[2])
	redis.call('HDEL', KEYS[3], 'unserviceable_since')
  return 1
end
return 0`
				n, err := c.rdb.Eval(ctx, script, []string{
					key, maintenanceQueueKey(kind, targetClass, tracked), JobHashPrefix + job.ID,
				}, raw, string(nextRaw), job.SelectedBackend, job.SelectedWorker, targetClass,
					strconv.Itoa(job.Attempts), strconv.Itoa(job.HardwareFailures), reason).Int()
				if err != nil {
					return recovered, err
				}
				recovered += n
			}
		}
	}
	return recovered, nil
}

func (c *Client) readyFallbackGraceElapsed(ctx context.Context, statusKey string) (bool, error) {
	since, err := c.rdb.HGet(ctx, statusKey, readyFallbackSinceField).Result()
	if err == redis.Nil || strings.TrimSpace(since) == "" {
		_, setErr := c.rdb.HSetNX(ctx, statusKey, readyFallbackSinceField, time.Now().UTC().Format(time.RFC3339Nano)).Result()
		return false, setErr
	}
	if err != nil {
		return false, err
	}
	started, parseErr := time.Parse(time.RFC3339Nano, since)
	if parseErr != nil {
		// A malformed maintenance marker is not evidence of a long outage. Reset
		// it rather than immediately spilling work onto CPU.
		return false, c.rdb.HSet(ctx, statusKey, readyFallbackSinceField,
			time.Now().UTC().Format(time.RFC3339Nano)).Err()
	}
	return time.Since(started) >= readyFallbackGrace, nil
}

// PromoteServiceableReady moves only temporary CPU fallbacks back onto a
// verified render lane when compatible hardware returns. Jobs explicitly
// locked to CPU because their source failed hardware admission or exhausted
// its retry budget stay on CPU; active durable claims are never inspected.
//
// The Redis mutation is compare-and-move on the exact serialized list value,
// making concurrent maintenance scans idempotent. A bounded scan limit avoids
// letting a large historical CPU queue monopolize the worker heartbeat loop.
func (c *Client) PromoteServiceableReady(ctx context.Context) (int, error) {
	workers, err := c.ActiveWorkers(ctx)
	if err != nil {
		return 0, err
	}
	hasRender := false
	for _, worker := range workers {
		if worker.Role == QueueClassRender {
			hasRender = true
			break
		}
	}
	if !hasRender {
		return 0, nil
	}
	loads := c.queuedWorkerLoads(ctx, workers)
	promoted := 0
	for _, tracked := range []bool{false, true} {
		for _, kind := range []string{KindDerivatives, KindProxy, KindTranscript} {
			sourceKey := maintenanceQueueKey(kind, QueueClassCPU, tracked)
			raws, err := c.rdb.LRange(ctx, sourceKey, 0, -1).Result()
			if err != nil {
				return promoted, err
			}
			for _, raw := range raws {
				if promoted >= maxReadyPromotionsPerScan {
					return promoted, nil
				}
				var original Job
				if json.Unmarshal([]byte(raw), &original) != nil || original.ID == "" {
					continue
				}
				statusKey := JobHashPrefix + original.ID
				previousReason, err := c.rdb.HGet(ctx, statusKey, "error").Result()
				if err != nil && err != redis.Nil {
					return promoted, err
				}
				// Compatibility and exhausted-render fallbacks are terminal. A stale
				// lock whose durable provenance says only that a worker disappeared is
				// repairable: the returning worker will perform live source admission
				// before touching user media and split only truly incompatible files.
				if legacyCPUFallbackLocked(original, previousReason) &&
					!temporaryAvailabilityFallback(original, previousReason) {
					continue
				}

				candidate := original
				candidate.QueueClass = ""
				candidate.RequiredCapabilities = nil
				candidate.SelectedBackend = ""
				candidate.SelectedWorker = ""
				candidate.RoutingReason = ""
				candidate.CPUFallbackLocked = false
				if kind == KindProxy {
					candidate.VCodec = ""
				}
				routeJobWithWorkers(&candidate, workers, loads)
				if candidate.QueueClass != QueueClassRender {
					continue
				}

				promotionReason := "verified render capability returned; promoted queued CPU fallback to " + candidate.SelectedBackend
				if strings.TrimSpace(previousReason) != "" {
					promotionReason = previousReason + "; " + promotionReason
				}
				candidate.RoutingReason = promotionReason
				nextRaw, err := json.Marshal(candidate)
				if err != nil {
					continue
				}
				const script = `
if redis.call('HEXISTS', KEYS[3], 'held_token') == 1 then return 0 end
if redis.call('LREM', KEYS[1], 1, ARGV[1]) == 1 then
  redis.call('LPUSH', KEYS[2], ARGV[2])
  redis.call('INCR', KEYS[2] .. ':seq')
  redis.call('HSET', KEYS[3], 'status', 'queued', 'worker', '',
	'backend', ARGV[3], 'target_worker', ARGV[4], 'queue_class', ARGV[5],
	'error', ARGV[6], 'payload', ARGV[2])
  redis.call('HDEL', KEYS[3], 'lease_owner', 'lease_expires_at', 'finished_at')
  return 1
end
return 0`
				n, err := c.rdb.Eval(ctx, script, []string{
					sourceKey, maintenanceQueueKey(kind, QueueClassRender, tracked), statusKey,
				}, raw, string(nextRaw), candidate.SelectedBackend, candidate.SelectedWorker,
					candidate.QueueClass, promotionReason).Int()
				if err != nil {
					return promoted, err
				}
				if n == 1 {
					promoted++
					for _, capability := range candidate.RequiredCapabilities {
						if id := workerIDForPin(workers, capability); id != "" {
							loads[id]++
							break
						}
					}
				}
			}
		}
	}
	return promoted, nil
}

// Old queued records predate CPUFallbackLocked. Preserve the terminal intent
// encoded in their deterministic split ID and visible status reason so an RC
// upgrade cannot create a retry loop for known-incompatible media.
func legacyCPUFallbackLocked(job Job, statusReason string) bool {
	if job.CPUFallbackLocked || (strings.HasSuffix(job.ID, "-cpu") && job.ParentID != "") {
		return true
	}
	reason := strings.ToLower(strings.TrimSpace(statusReason))
	for _, marker := range []string{
		"queued explicit cpu", "explicit cpu/h.264 fallback", "render backend failed after",
		"live source admission rejected", "source(s) partitioned to explicit cpu",
	} {
		if strings.Contains(reason, marker) {
			return true
		}
	}
	if len(job.Kinds) == 1 && job.Kinds[0] == KindDerivatives {
		routing := strings.ToLower(strings.TrimSpace(job.RoutingReason))
		if routing != "" && !strings.HasPrefix(routing, "no verified hardware decoder is online for ") &&
			!strings.Contains(routing, "decoder went offline") &&
			!strings.Contains(routing, "worker discovery unavailable") {
			return true
		}
	}
	return false
}

// temporaryAvailabilityFallback recognizes CPU routing caused only by worker
// availability. Raw job provenance wins over the mutable status note: a new
// source-incompatible child carries its terminal reason in RoutingReason, while
// a legacy child whose old lock survived an outage can carry the exact outage
// reason shown in the deployed RC queue. Returning hardware will still run its
// live admission probe, so repairing the stale lock cannot silently execute an
// unsupported source on CPU inside a GPU worker.
func temporaryAvailabilityFallback(job Job, statusReason string) bool {
	routing := strings.ToLower(strings.TrimSpace(job.RoutingReason))
	if routing != "" {
		return containsAvailabilityFallbackMarker(routing)
	}
	return containsAvailabilityFallbackMarker(strings.ToLower(strings.TrimSpace(statusReason)))
}

func containsAvailabilityFallbackMarker(reason string) bool {
	for _, marker := range []string{
		"recovered after worker",
		"render capability went offline before claim",
		"video decoder went offline before claim",
		"selected render capability went offline",
		"no verified hardware decode+encode path is online",
		"no verified hardware decoder is online",
		"worker discovery unavailable",
	} {
		if strings.Contains(reason, marker) {
			return true
		}
	}
	return false
}

func (c *Client) MarkClaimRunning(ctx context.Context, claim Claim, worker Worker) error {
	_, err := c.MarkClaimRunningWithDeadline(ctx, claim, worker)
	return err
}

// MarkClaimRunningWithDeadline returns the last Redis-confirmed lease deadline.
func (c *Client) MarkClaimRunningWithDeadline(ctx context.Context, claim Claim, worker Worker) (time.Time, error) {
	if claim.Token == "" || claim.WorkerID != worker.ID {
		return time.Time{}, fmt.Errorf("%w: invalid delivery owner", ErrClaimLost)
	}
	requestStart := time.Now()
	expires := time.Now().Add(claimLeaseTTL)
	if claim.Job.TrackedEpoch != "" && claim.Job.ParentID != "" {
		const script = `
if redis.call('TYPE', KEYS[1]).ok ~= 'hash' or
   redis.call('TYPE', KEYS[2]).ok ~= 'list' or
   (redis.call('TYPE', KEYS[3]).ok ~= 'zset' and redis.call('TYPE', KEYS[3]).ok ~= 'none') then
  return redis.error_reply('invalid tracked claim key type') end
local now = tonumber(redis.call('TIME')[1])
if redis.call('HGET', KEYS[1], 'claim_token') ~= ARGV[1] or
   redis.call('HGET', KEYS[1], 'lease_owner') ~= ARGV[2] or
   redis.call('HGET', KEYS[1], 'claim_generation') ~= ARGV[10] or
   redis.call('HGET', KEYS[1], 'claim_phase') ~= 'reserved' or
   redis.call('HGET', KEYS[1], 'status') ~= 'queued' or
   tonumber(redis.call('HGET', KEYS[1], 'lease_expires_unix') or '0') <= now then
  return 0
end
if not redis.call('LPOS', KEYS[2], ARGV[3]) then return 0 end
local deadline = now + 45
redis.call('HSET', KEYS[1], 'status', 'running', 'claim_phase', 'running',
  'started_at', ARGV[4], 'worker', ARGV[5], 'lease_expires_at', ARGV[6],
  'lease_expires_unix', deadline)
redis.call('ZADD', KEYS[3], deadline, ARGV[9])
return deadline`
		n, err := c.rdb.Eval(ctx, script, []string{JobHashPrefix + claim.Job.ID,
			TrackedProcessingPrefix + worker.ID, LeaseIndexKey}, claim.Token, worker.ID, claim.Raw,
			nowISO(), worker.Name, expires.UTC().Format(time.RFC3339),
			time.Now().Unix(), expires.Unix(), claim.Job.ID, claim.Generation).Int()
		if err != nil {
			return time.Time{}, err
		}
		if n == 0 {
			return time.Time{}, fmt.Errorf("%w: tracked child %s lost its reserved claim", ErrClaimLost, claim.Job.ID)
		}
		return requestStart.Add(claimLeaseTTL - 2*time.Second), nil
	}
	if claim.Job.TrackedEpoch != "" && claim.Job.ParentID == "" {
		const script = `
local statusType = redis.call('TYPE', KEYS[1]).ok
local leaseType = redis.call('TYPE', KEYS[2]).ok
local processingType = redis.call('TYPE', KEYS[3]).ok
if statusType ~= 'hash' or (leaseType ~= 'zset' and leaseType ~= 'none') or
   processingType ~= 'list' then return redis.error_reply('invalid tracked claim key type') end
local now = tonumber(redis.call('TIME')[1])
if redis.call('HGET', KEYS[1], 'claim_token') ~= ARGV[1] or
   redis.call('HGET', KEYS[1], 'lease_owner') ~= ARGV[7] or
   redis.call('HGET', KEYS[1], 'claim_generation') ~= ARGV[8] or
   redis.call('HGET', KEYS[1], 'status') ~= 'running' or
   redis.call('HGET', KEYS[1], 'claim_phase') ~= 'running' or
   tonumber(redis.call('HGET', KEYS[1], 'lease_expires_unix') or '0') <= now or
   not redis.call('LPOS', KEYS[3], ARGV[10]) then return 0 end
local deadline = now + 45
redis.call('HSET', KEYS[1], 'started_at', ARGV[2], 'worker', ARGV[3],
  'lease_expires_at', ARGV[4], 'lease_expires_unix', deadline)
redis.call('ZADD', KEYS[2], deadline, ARGV[6])
return deadline`
		n, err := c.rdb.Eval(ctx, script, []string{JobHashPrefix + claim.Job.ID, LeaseIndexKey,
			TrackedProcessingPrefix + worker.ID},
			claim.Token, nowISO(), worker.Name, expires.UTC().Format(time.RFC3339),
			expires.Unix(), claim.Job.ID, worker.ID, claim.Generation, time.Now().Unix(), claim.Raw).Int()
		if err != nil {
			return time.Time{}, err
		}
		if n == 0 {
			return time.Time{}, fmt.Errorf("%w: tracked planner %s lost its claim", ErrClaimLost, claim.Job.ID)
		}
		return requestStart.Add(claimLeaseTTL - 2*time.Second), nil
	}
	const script = `
if redis.call('HEXISTS', KEYS[1], 'held_token') == 1 or
   redis.call('HGET', KEYS[1], 'delivery_token') ~= ARGV[1] or
   not redis.call('LPOS', KEYS[2], ARGV[2]) then return 0 end
local deadline = tonumber(redis.call('TIME')[1]) + 45
redis.call('HSET', KEYS[1], 'status', 'running', 'started_at', ARGV[3], 'worker', ARGV[4],
 'backend', ARGV[5], 'queue_class', ARGV[6], 'attempts', ARGV[7], 'hardware_failures', ARGV[8],
 'lease_owner', ARGV[9], 'lease_expires_at', ARGV[10], 'delivery_expires_unix', deadline)
redis.call('ZADD', KEYS[3], deadline, ARGV[11])
return deadline`
	n, err := c.rdb.Eval(ctx, script, []string{JobHashPrefix + claim.Job.ID, claimProcessingKey(claim), LeaseIndexKey},
		claim.Token, claim.Raw, nowISO(), worker.Name, claim.Job.SelectedBackend, claim.Job.QueueClass,
		claim.Job.Attempts, claim.Job.HardwareFailures, worker.ID, expires.UTC().Format(time.RFC3339), claim.Job.ID).Int()
	if err != nil {
		return time.Time{}, err
	}
	if n == 0 {
		return time.Time{}, fmt.Errorf("%w: legacy job %s cannot start", ErrClaimLost, claim.Job.ID)
	}
	return requestStart.Add(claimLeaseTTL - 2*time.Second), nil
}

func (c *Client) RenewClaim(ctx context.Context, claim Claim) error {
	_, err := c.RenewClaimWithDeadline(ctx, claim)
	return err
}

// RenewClaimWithDeadline returns the lease deadline confirmed by Redis.
func (c *Client) RenewClaimWithDeadline(ctx context.Context, claim Claim) (time.Time, error) {
	requestStart := time.Now()
	expires := time.Now().Add(claimLeaseTTL)
	if claim.Job.TrackedEpoch != "" && claim.Job.ParentID != "" {
		const script = `
local statusType = redis.call('TYPE', KEYS[1]).ok
local leaseType = redis.call('TYPE', KEYS[2]).ok
local processingType = redis.call('TYPE', KEYS[3]).ok
if statusType ~= 'hash' or (leaseType ~= 'zset' and leaseType ~= 'none') or
   (processingType ~= 'list' and processingType ~= 'none') then
  return redis.error_reply('invalid tracked claim key type') end
local now = tonumber(redis.call('TIME')[1])
if redis.call('HGET', KEYS[1], 'claim_token') ~= ARGV[1] or
   redis.call('HGET', KEYS[1], 'lease_owner') ~= ARGV[2] or
   redis.call('HGET', KEYS[1], 'claim_generation') ~= ARGV[6] or
   redis.call('HGET', KEYS[1], 'claim_phase') ~= 'running' or
   redis.call('HGET', KEYS[1], 'status') ~= 'running' or
   tonumber(redis.call('HGET', KEYS[1], 'lease_expires_unix') or '0') <= now or
   not redis.call('LPOS', KEYS[3], ARGV[8]) then return 0 end
local deadline = now + 45
redis.call('HSET', KEYS[1], 'lease_expires_at', ARGV[3], 'lease_expires_unix', deadline)
redis.call('ZADD', KEYS[2], deadline, ARGV[5])
return deadline`
		n, err := c.rdb.Eval(ctx, script, []string{JobHashPrefix + claim.Job.ID, LeaseIndexKey,
			TrackedProcessingPrefix + claim.WorkerID},
			claim.Token, claim.WorkerID, expires.UTC().Format(time.RFC3339), expires.Unix(),
			claim.Job.ID, claim.Generation, time.Now().Unix(), claim.Raw).Int()
		if err != nil {
			return time.Time{}, err
		}
		if n == 0 {
			return time.Time{}, fmt.Errorf("%w: tracked child %s lost its running claim", ErrClaimLost, claim.Job.ID)
		}
		return requestStart.Add(claimLeaseTTL - 2*time.Second), nil
	}
	if claim.Job.TrackedEpoch != "" && claim.Job.ParentID == "" {
		const script = `
local statusType = redis.call('TYPE', KEYS[1]).ok
local leaseType = redis.call('TYPE', KEYS[2]).ok
local processingType = redis.call('TYPE', KEYS[3]).ok
if statusType ~= 'hash' or (leaseType ~= 'zset' and leaseType ~= 'none') or
   (processingType ~= 'list' and processingType ~= 'none') then
  return redis.error_reply('invalid tracked claim key type') end
local now = tonumber(redis.call('TIME')[1])
if redis.call('HGET', KEYS[1], 'claim_token') ~= ARGV[1] or
   redis.call('HGET', KEYS[1], 'lease_owner') ~= ARGV[5] or
   redis.call('HGET', KEYS[1], 'claim_generation') ~= ARGV[6] or
   redis.call('HGET', KEYS[1], 'status') ~= 'running' or
   redis.call('HGET', KEYS[1], 'claim_phase') ~= 'running' or
   tonumber(redis.call('HGET', KEYS[1], 'lease_expires_unix') or '0') <= now or
   not redis.call('LPOS', KEYS[3], ARGV[8]) then return 0 end
local deadline = now + 45
redis.call('HSET', KEYS[1], 'lease_expires_at', ARGV[2], 'lease_expires_unix', deadline)
redis.call('ZADD', KEYS[2], deadline, ARGV[4])
return deadline`
		n, err := c.rdb.Eval(ctx, script, []string{JobHashPrefix + claim.Job.ID, LeaseIndexKey,
			TrackedProcessingPrefix + claim.WorkerID},
			claim.Token, expires.UTC().Format(time.RFC3339), expires.Unix(), claim.Job.ID,
			claim.WorkerID, claim.Generation, time.Now().Unix(), claim.Raw).Int()
		if err != nil {
			return time.Time{}, err
		}
		if n == 0 {
			return time.Time{}, fmt.Errorf("%w: tracked planner %s lost its claim", ErrClaimLost, claim.Job.ID)
		}
		return requestStart.Add(claimLeaseTTL - 2*time.Second), nil
	}
	const script = `
if redis.call('HEXISTS', KEYS[1], 'held_token') == 1 or
   redis.call('HGET', KEYS[1], 'delivery_token') ~= ARGV[1] or
   redis.call('HGET', KEYS[1], 'lease_owner') ~= ARGV[2] or
   redis.call('HGET', KEYS[1], 'status') ~= 'running' or
   not redis.call('LPOS', KEYS[2], ARGV[3]) then return 0 end
local deadline = tonumber(redis.call('TIME')[1]) + 45
redis.call('HSET', KEYS[1], 'lease_expires_at', ARGV[4], 'delivery_expires_unix', deadline)
redis.call('ZADD', KEYS[3], deadline, ARGV[5])
return deadline`
	n, err := c.rdb.Eval(ctx, script, []string{JobHashPrefix + claim.Job.ID, claimProcessingKey(claim), LeaseIndexKey},
		claim.Token, claim.WorkerID, claim.Raw, expires.UTC().Format(time.RFC3339), claim.Job.ID).Int()
	if err != nil {
		return time.Time{}, err
	}
	if n == 0 {
		return time.Time{}, fmt.Errorf("%w: legacy job %s cannot renew", ErrClaimLost, claim.Job.ID)
	}
	return requestStart.Add(claimLeaseTTL - 2*time.Second), nil
}

// CompleteClaim durably records one tracked execution result without releasing
// its receipt. AckClaim may be retried after a lost response using that result.
func (c *Client) CompleteClaim(ctx context.Context, claim Claim, status string, processed, failed int, errMsg string) error {
	if status != StatusDone && status != StatusFailed && status != StatusCanceled {
		return fmt.Errorf("unsupported terminal claim status %q", status)
	}
	if status == StatusDone && failed > 0 && processed == 0 {
		status = StatusFailed
	}
	if claim.Job.TrackedEpoch == "" {
		switch status {
		case StatusDone:
			errMsg = "" // success keeps the routing note already on the record
		case StatusCanceled:
			if errMsg == "" {
				errMsg = "canceled by operator"
			}
		}
		return c.completeLegacyClaim(ctx, claim, status, nowISO(), strconv.Itoa(processed), strconv.Itoa(failed), errMsg)
	}
	if claim.Job.ParentID == "" {
		return fmt.Errorf("tracked planner %s requires coverage publication", claim.Job.ID)
	}
	const script = `
local statusType = redis.call('TYPE', KEYS[1]).ok
local processingType = redis.call('TYPE', KEYS[2]).ok
if statusType ~= 'hash' or processingType ~= 'list' then
  return redis.error_reply('invalid tracked completion key type') end
local status = redis.call('HGET', KEYS[1], 'status')
if (status == 'done' or status == 'failed' or status == 'canceled') and
   redis.call('HGET', KEYS[1], 'terminal_token') == ARGV[1] and
   redis.call('HGET', KEYS[1], 'terminal_generation') == ARGV[3] and
   redis.call('HGET', KEYS[1], 'terminal_owner') == ARGV[2] then
  return 1
end
local now = tonumber(redis.call('TIME')[1])
if status ~= 'running' or redis.call('HGET', KEYS[1], 'claim_phase') ~= 'running' or
   redis.call('HGET', KEYS[1], 'claim_token') ~= ARGV[1] or
   redis.call('HGET', KEYS[1], 'lease_owner') ~= ARGV[2] or
   redis.call('HGET', KEYS[1], 'claim_generation') ~= ARGV[3] or
   tonumber(redis.call('HGET', KEYS[1], 'lease_expires_unix') or '0') <= now or
   not redis.call('LPOS', KEYS[2], ARGV[4]) then return 0 end
redis.call('HSET', KEYS[1], 'status', ARGV[5], 'finished_at', ARGV[6],
  'processed', ARGV[7], 'failed', ARGV[8], 'error', ARGV[9],
  'terminal_token', ARGV[1], 'terminal_generation', ARGV[3], 'terminal_owner', ARGV[2])
redis.call('PERSIST', KEYS[1])
return 1`
	n, err := c.rdb.Eval(ctx, script, []string{JobHashPrefix + claim.Job.ID, claimProcessingKey(claim)},
		claim.Token, claim.WorkerID, claim.Generation, claim.Raw, status, nowISO(), processed, failed, errMsg).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: tracked child %s cannot complete", ErrClaimLost, claim.Job.ID)
	}
	return c.retireTrackedTerminal(ctx, claim.Job.ID)
}

// legacyTerminalScript commits a legacy outcome only for the delivery the
// caller still holds: its token, its started lease owner and its processing
// receipt. A worker that was partitioned, reaped and replaced must not publish
// over the new owner. Retrying the same outcome after a lost reply is allowed.
// Retention starts here, not at enqueue, so a long backlog cannot expire a
// record that is still queued or running.
const legacyTerminalScript = `
if redis.call('HEXISTS', KEYS[1], 'held_token') == 1 or
   (redis.call('HGET', KEYS[1], 'tracked_epoch') or '') ~= '' or
   redis.call('HGET', KEYS[1], 'delivery_token') ~= ARGV[1] or
   redis.call('HGET', KEYS[1], 'lease_owner') ~= ARGV[2] or
   not redis.call('LPOS', KEYS[2], ARGV[3]) then return 0 end
local status = redis.call('HGET', KEYS[1], 'status')
if status ~= 'running' and status ~= ARGV[4] then return 0 end
redis.call('HSET', KEYS[1], 'status', ARGV[4])
if ARGV[5] ~= '' then
  redis.call('HSET', KEYS[1], 'finished_at', ARGV[5], 'processed', ARGV[6], 'failed', ARGV[7])
end
if ARGV[8] ~= '' then redis.call('HSET', KEYS[1], 'error', ARGV[8]) end
redis.call('EXPIRE', KEYS[1], ARGV[9])
return 1`

func (c *Client) completeLegacyClaim(ctx context.Context, claim Claim, status, finishedAt, processed, failed, errMsg string) error {
	if claim.Token == "" || claim.WorkerID == "" || claim.Raw == "" {
		return fmt.Errorf("%w: legacy job %s has no delivery to complete", ErrClaimLost, claim.Job.ID)
	}
	n, err := c.rdb.Eval(ctx, legacyTerminalScript, []string{JobHashPrefix + claim.Job.ID, claimProcessingKey(claim)},
		claim.Token, claim.WorkerID, claim.Raw, status, finishedAt, processed, failed, errMsg,
		int64(JobTTL/time.Second)).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: legacy job %s is no longer delivered to worker %s", ErrClaimLost, claim.Job.ID, claim.WorkerID)
	}
	return nil
}

// MarkClaimDispatched records a dispatched parent for the delivery the caller
// holds. Tracked jobs keep MarkDispatched's existing contract.
func (c *Client) MarkClaimDispatched(ctx context.Context, claim Claim) error {
	if claim.Job.TrackedEpoch != "" {
		return c.MarkDispatched(ctx, claim.Job.ID)
	}
	return c.completeLegacyClaim(ctx, claim, StatusDispatched, "", "", "", "")
}

func (c *Client) AckClaim(ctx context.Context, claim Claim) error {
	processingKey := claimProcessingKey(claim)
	if claim.Job.TrackedEpoch != "" {
		const script = `
local statusType = redis.call('TYPE', KEYS[3]).ok
local processingType = redis.call('TYPE', KEYS[1]).ok
local leaseType = redis.call('TYPE', KEYS[2]).ok
local indexType = redis.call('TYPE', KEYS[4]).ok
local custodyType = redis.call('TYPE', KEYS[5]).ok
local epochType = redis.call('TYPE', KEYS[6]).ok
local retireType = redis.call('TYPE', KEYS[7]).ok
local ledgerType = redis.call('TYPE', KEYS[8]).ok
local membersType = redis.call('TYPE', KEYS[9]).ok
if statusType ~= 'hash' or (processingType ~= 'list' and processingType ~= 'none') or
   (leaseType ~= 'zset' and leaseType ~= 'none') or
   (indexType ~= 'set' and indexType ~= 'none') or
   (custodyType ~= 'set' and custodyType ~= 'none') or
   (ARGV[7] == '1' and epochType ~= 'hash') or
   (ARGV[7] == '0' and epochType ~= 'hash' and epochType ~= 'none') or
   (retireType ~= 'zset' and retireType ~= 'none') or
   (ledgerType ~= 'hash' and ledgerType ~= 'none') or
   (membersType ~= 'zset' and membersType ~= 'none') then
  return redis.error_reply('invalid tracked acknowledgement key type') end
local protocol = redis.call('HGET', KEYS[3], 'coverage_protocol')
local status = redis.call('HGET', KEYS[3], 'status')
local alreadyAcked = redis.call('HGET', KEYS[3], 'ack_token') == ARGV[4] and
   redis.call('HGET', KEYS[3], 'ack_owner') == ARGV[3] and
   redis.call('HGET', KEYS[3], 'ack_generation') == ARGV[5] and
   (status == 'dispatched' or status == 'done' or status == 'failed' or status == 'canceled')
if protocol == '1' then
  local openCount = tonumber(redis.call('HGET', KEYS[8], 'open_count'))
  local openMembers = redis.call('ZCOUNT', KEYS[9], 0, 0)
  if ledgerType ~= 'hash' or
     redis.call('HGET', KEYS[8], 'parent_id') ~= ARGV[8] or
     redis.call('HGET', KEYS[8], 'epoch') ~= ARGV[9] or
     redis.call('HGET', KEYS[8], 'root') ~= ARGV[10] or
     not openCount then
    return redis.error_reply('tracked acknowledgement lacks an open coverage ledger') end
  local state = redis.call('HGET', KEYS[8], 'state')
  if state ~= 'open' then
    if (state == 'draining' or state == 'drained') and alreadyAcked then return 1 end
    return redis.error_reply('tracked acknowledgement coverage is no longer open')
  end
  if ARGV[7] == '0' then
    local member = redis.call('ZSCORE', KEYS[9], ARGV[2])
    if member ~= '0' and member ~= '1' then
      return redis.error_reply('tracked acknowledgement lacks coverage membership') end
    local marker = redis.call('HGET', KEYS[8], 'settling:' .. ARGV[2])
    if openCount > openMembers and not (alreadyAcked and member == '1' and
       openCount == openMembers + 1 and marker == 'pending:' .. ARGV[4]) then
      return redis.error_reply('tracked acknowledgement has unexplained coverage overcount') end
    if member == '0' and marker and marker ~= 'pending:' .. ARGV[4] then
      return redis.error_reply('tracked acknowledgement settlement marker conflicts') end
  elseif openCount > openMembers then
    return redis.error_reply('tracked planner has unexplained coverage overcount')
  end
elseif ledgerType ~= 'none' or membersType ~= 'none' then
  return redis.error_reply('tracked acknowledgement has an unversioned ledger')
end
local function settleCoverage()
  redis.call('PERSIST', KEYS[3])
  if protocol ~= '1' then
    if ARGV[7] == '0' then
      redis.call('ZADD', KEYS[7], tonumber(redis.call('TIME')[1]) + 3600, ARGV[2])
    end
    return
  end
  if ARGV[7] == '1' then
    redis.call('HSET', KEYS[8], 'planner_ack', '1')
  elseif redis.call('ZSCORE', KEYS[9], ARGV[2]) == '0' then
    redis.call('ZADD', KEYS[7], tonumber(redis.call('TIME')[1]), ARGV[2])
    redis.call('HSET', KEYS[8], 'settling:' .. ARGV[2], 'pending:' .. ARGV[4])
    redis.call('ZADD', KEYS[9], 1, ARGV[2])
  end
  if ARGV[7] == '0' then
    redis.call('HSET', KEYS[8], 'open_count', redis.call('ZCOUNT', KEYS[9], 0, 0),
      'settling:' .. ARGV[2], 'done:' .. ARGV[4])
  else
    redis.call('HSET', KEYS[8], 'open_count', redis.call('ZCOUNT', KEYS[9], 0, 0))
  end
  redis.call('ZADD', KEYS[7], tonumber(redis.call('TIME')[1]), 'coverage:' .. ARGV[8])
end
if ARGV[7] == '1' and not redis.call('HGET', KEYS[6], 'receipt:' .. ARGV[2]) then return 0 end
if redis.call('HGET', KEYS[3], 'claim_generation') ~= ARGV[5] then return 0 end
if alreadyAcked then
  settleCoverage()
  return 1
end
if redis.call('HGET', KEYS[3], 'claim_token') ~= ARGV[4] or
   redis.call('HGET', KEYS[3], 'lease_owner') ~= ARGV[3] then return 0 end
if ARGV[7] == '1' then
  if status == 'running' and redis.call('HGET', KEYS[6], 'receipt:' .. ARGV[2]) then
    redis.call('HSET', KEYS[3], 'status', 'dispatched')
    status = 'dispatched'
  end
  if status ~= 'dispatched' then return 0 end
else
  if (status ~= 'done' and status ~= 'failed' and status ~= 'canceled') or
     redis.call('HGET', KEYS[3], 'terminal_token') ~= ARGV[4] or
     redis.call('HGET', KEYS[3], 'terminal_generation') ~= ARGV[5] or
     redis.call('HGET', KEYS[3], 'terminal_owner') ~= ARGV[3] then return 0 end
end
if redis.call('LREM', KEYS[1], 1, ARGV[1]) ~= 1 then return 0 end
redis.call('ZREM', KEYS[2], ARGV[2])
redis.call('HSET', KEYS[3], 'ack_token', ARGV[4], 'ack_owner', ARGV[3], 'ack_generation', ARGV[5])
redis.call('HDEL', KEYS[3], 'lease_owner', 'lease_expires_at', 'lease_expires_unix', 'claim_token', 'claim_phase', 'delivery_token', 'delivery_expires_unix')
redis.call('SREM', KEYS[5], ARGV[2])
if redis.call('LLEN', KEYS[1]) == 0 then redis.call('SREM', KEYS[4], ARGV[3]) end
settleCoverage()
return 1`
		plannerFlag := "0"
		if claim.Job.ParentID == "" {
			plannerFlag = "1"
		}
		coverageParent := claim.Job.CoverageParentID
		if coverageParent == "" {
			coverageParent = claim.Job.ParentID
		}
		if plannerFlag == "1" {
			coverageParent = claim.Job.ID
		}
		n, err := c.rdb.Eval(ctx, script, []string{
			processingKey, LeaseIndexKey, JobHashPrefix + claim.Job.ID, claimProcessingIndex(claim),
			trackedCustodyIndexKey, watchEpochKey(claim.Job.Path), watchRetireKey,
			coverageLedgerKey(coverageParent), coverageMembersKey(coverageParent),
		}, claim.Raw, claim.Job.ID, claim.WorkerID, claim.Token, claim.Generation,
			int64(JobTTL/time.Second), plannerFlag, coverageParent,
			claim.Job.TrackedEpoch, claim.Job.Path).Int()
		if err != nil {
			return err
		}
		if n != 1 {
			return fmt.Errorf("%w: tracked job %s cannot be acknowledged without its completed claim", ErrClaimLost, claim.Job.ID)
		}
		return nil
	}
	// Release only the caller's own delivery. A stale worker must not strip the
	// token and lease of the worker that now owns the job.
	//
	// A missing token is not a foreign owner. With no receipt left it is an ACK
	// retried after its reply was lost. With the receipt still in this worker's
	// processing list, the record lost its token after the terminal write (the
	// Manager's "Clear finished" deleted it): the receipt can only be this
	// delivery's, because every hand-off (requeue, reaper, hold, ACK) removes
	// the receipt from this list before anyone else can claim the job.
	const script = `
if redis.call('HEXISTS', KEYS[3], 'held_token') == 1 then return 1 end
local token = redis.call('HGET', KEYS[3], 'delivery_token') or ''
if token ~= ARGV[4] then
  if token ~= '' then return 0 end
  if not redis.call('LPOS', KEYS[1], ARGV[1]) then return 1 end
end
redis.call('LREM', KEYS[1], 1, ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[2])
redis.call('HDEL', KEYS[3], 'lease_owner', 'lease_expires_at', 'lease_expires_unix',
  'claim_token', 'claim_phase', 'delivery_token', 'delivery_expires_unix', 'delivery_claimed')
if redis.call('LLEN', KEYS[1]) == 0 then
  redis.call('SREM', KEYS[4], ARGV[3])
end
return 1`
	n, err := c.rdb.Eval(ctx, script, []string{
		processingKey, LeaseIndexKey, JobHashPrefix + claim.Job.ID, claimProcessingIndex(claim),
	}, claim.Raw, claim.Job.ID, claim.WorkerID, claim.Token).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: legacy job %s is no longer delivered to worker %s", ErrClaimLost, claim.Job.ID, claim.WorkerID)
	}
	return nil
}

// RequeueClaim atomically acknowledges a claim and publishes its next delivery.
// fallbackCPU is used after a render-node failure; the retry is routed to server
// H.264/CPU instead of silently changing backend inside ffmpeg. Callers must use
// RequeueClaimAfterHardwareFailure when a completed accelerator execution, rather
// than worker availability, caused the requeue.
func (c *Client) RequeueClaim(ctx context.Context, claim Claim, fallbackCPU bool, reason string) error {
	job := claim.Job
	job.Attempts++
	if fallbackCPU {
		job.QueueClass = QueueClassCPU
		job.RequiredCapabilities = []string{"cpu"}
		job.SelectedWorker = ""
		job.CPUFallbackLocked = true
		switch {
		case len(job.Kinds) == 1 && job.Kinds[0] == KindProxy:
			job.VCodec = "libx264"
			job.SelectedBackend = "libx264"
		case len(job.Kinds) == 1 && job.Kinds[0] == KindTranscript:
			job.SelectedBackend = "cpu"
		case len(job.Kinds) == 1 && job.Kinds[0] == KindDerivatives && job.DerivativePass == DerivativePassPreviews:
			job.SelectedBackend = "cpu-decode"
		}
	} else {
		job.QueueClass = ""
		job.RequiredCapabilities = nil
		job.SelectedBackend = ""
		job.SelectedWorker = ""
		c.RouteInitialJob(ctx, &job)
		if len(job.Kinds) == 1 && job.Kinds[0] == KindDerivatives &&
			job.DerivativePass == DerivativePassPreviews && job.QueueClass == QueueClassRender {
			job.SelectedWorker = ""
			caps := job.RequiredCapabilities[:0]
			for _, capability := range job.RequiredCapabilities {
				if !IsWorkerPinCapability(capability) {
					caps = append(caps, capability)
				}
			}
			job.RequiredCapabilities = caps
		}
	}
	return c.requeueClaimAs(ctx, claim, job, reason)
}

// RequeueClaimAfterHardwareFailure records exactly one completed accelerator
// execution failure before releasing the durable claim. Keeping this counter
// separate from delivery Attempts prevents restarts and ready-lane rerouting
// from exhausting the hardware retry policy without any codec execution.
func (c *Client) RequeueClaimAfterHardwareFailure(ctx context.Context, claim Claim, fallbackCPU bool, reason string) error {
	claim.Job.HardwareFailures++
	return c.RequeueClaim(ctx, claim, fallbackCPU, reason)
}

// RequeueClaimSameRoute releases a durable claim without consuming a hardware
// retry or changing its proven backend. It is reserved for queue-orchestration
// failures (for example, a transient Redis error while publishing target
// shards), which say nothing about the render node's codec capability.
func (c *Client) RequeueClaimSameRoute(ctx context.Context, claim Claim, reason string) error {
	return c.requeueClaimAs(ctx, claim, claim.Job, reason)
}

func (c *Client) requeueClaimAs(ctx context.Context, claim Claim, job Job, reason string) error {
	raw, err := json.Marshal(job)
	if err != nil {
		return err
	}
	target := QueueKeyFor(&job)
	processingKey := claimProcessingKey(claim)
	if claim.Job.TrackedEpoch != "" {
		const script = `
local sourceType = redis.call('TYPE', KEYS[1]).ok
local targetType = redis.call('TYPE', KEYS[2]).ok
local leaseType = redis.call('TYPE', KEYS[3]).ok
local statusType = redis.call('TYPE', KEYS[4]).ok
local indexType = redis.call('TYPE', KEYS[5]).ok
local custodyType = redis.call('TYPE', KEYS[6]).ok
if sourceType ~= 'list' or (targetType ~= 'list' and targetType ~= 'none') or
   (leaseType ~= 'zset' and leaseType ~= 'none') or statusType ~= 'hash' or
   (indexType ~= 'set' and indexType ~= 'none') or
   (custodyType ~= 'set' and custodyType ~= 'none') then
  return redis.error_reply('invalid tracked requeue key type') end
local now = tonumber(redis.call('TIME')[1])
local status = redis.call('HGET', KEYS[4], 'status')
local phase = redis.call('HGET', KEYS[4], 'claim_phase')
if (status ~= 'running' and status ~= 'queued') or
   (phase ~= 'running' and phase ~= 'reserved') or
   redis.call('HGET', KEYS[4], 'claim_token') ~= ARGV[13] or
   redis.call('HGET', KEYS[4], 'lease_owner') ~= ARGV[10] or
   redis.call('HGET', KEYS[4], 'claim_generation') ~= ARGV[14] or
   tonumber(redis.call('HGET', KEYS[4], 'lease_expires_unix') or '0') <= now or
   not redis.call('LPOS', KEYS[1], ARGV[1]) then return 0 end
redis.call('LREM', KEYS[1], 1, ARGV[1])
redis.call('LPUSH', KEYS[2], ARGV[2])
redis.call('INCR', KEYS[2] .. ':seq')
redis.call('ZREM', KEYS[3], ARGV[3])
redis.call('HSET', KEYS[4],
  'status', 'queued', 'worker', '', 'backend', ARGV[4],
  'target_worker', ARGV[5], 'queue_class', ARGV[6], 'attempts', ARGV[7],
  'hardware_failures', ARGV[8], 'error', ARGV[9], 'processed', ARGV[11], 'failed', '0',
  'payload', ARGV[12])
redis.call('HDEL', KEYS[4], 'lease_owner', 'lease_expires_at', 'lease_expires_unix',
  'claim_token', 'claim_phase', 'finished_at', 'delivery_token', 'delivery_expires_unix')
redis.call('SREM', KEYS[6], ARGV[3])
if redis.call('LLEN', KEYS[1]) == 0 then redis.call('SREM', KEYS[5], ARGV[10]) end
return 1`
		n, err := c.rdb.Eval(ctx, script, []string{
			processingKey, target, LeaseIndexKey, JobHashPrefix + job.ID, claimProcessingIndex(claim), trackedCustodyIndexKey,
		}, claim.Raw, string(raw), job.ID, job.SelectedBackend, job.SelectedWorker, job.QueueClass,
			strconv.Itoa(job.Attempts), strconv.Itoa(job.HardwareFailures), reason, claim.WorkerID,
			strconv.Itoa(job.ProcessedOffset), string(raw), claim.Token, claim.Generation).Int()
		if err != nil {
			return err
		}
		if n != 1 {
			return fmt.Errorf("%w: tracked job %s cannot requeue", ErrClaimLost, job.ID)
		}
		return nil
	}
	// A legacy requeue is fenced like its terminal write: the delivery token the
	// caller holds (empty only for records that predate tokens), no committed
	// outcome to rerun, and for the reaper a delivery lease Redis agrees has
	// expired, so a renewal racing the scan keeps its owner. A reaper returning
	// a live worker's unstarted delivery (ARGV[14] '2') also needs the job never
	// started, the token's claim older than ARGV[15] seconds, and the worker's
	// heartbeat not naming the job: MarkClaimRunning checks the same token in
	// one script, so exactly one of the start and this requeue lands.
	//
	// requeued_by makes the requeue idempotent per delivery: go-redis resends an
	// EVAL whose reply was lost, and the resend must report the requeue that
	// already landed, not a lost claim. It names the caller (worker or reaper
	// mode), and the next claim of the job clears it, so it never answers for
	// a requeue by someone else or for a later delivery under the same token.
	const script = `
local token = redis.call('HGET', KEYS[4], 'delivery_token') or ''
if ARGV[13] ~= '' and token ~= ARGV[13] and
   redis.call('HGET', KEYS[4], 'requeued_by') == ARGV[13] .. ':' .. ARGV[14] then
  return 1
end
if redis.call('HEXISTS', KEYS[4], 'held_token') == 1 then return 0 end
if token ~= ARGV[13] then return 0 end
local status = redis.call('HGET', KEYS[4], 'status')
if status == 'done' or status == 'failed' or status == 'canceled' or status == 'dispatched' then
  return 0
end
if ARGV[14] == '1' then
  local expires = math.max(tonumber(redis.call('HGET', KEYS[4], 'delivery_expires_unix') or '0') or 0,
    tonumber(redis.call('HGET', KEYS[4], 'lease_expires_unix') or '0') or 0)
  if expires > tonumber(redis.call('TIME')[1]) then return 0 end
elseif ARGV[14] == '2' then
  if ARGV[13] == '' or status ~= 'queued' then return 0 end
  local stampToken, claimedAt = string.match(redis.call('HGET', KEYS[4], 'delivery_claimed') or '', '^(.*):(%d+)$')
  if stampToken ~= ARGV[13] or
     tonumber(claimedAt) + tonumber(ARGV[15]) > tonumber(redis.call('TIME')[1]) then return 0 end
  local beat = redis.call('GET', KEYS[6])
  if not beat then return 0 end
  local ok, worker = pcall(cjson.decode, beat)
  if not ok or type(worker) ~= 'table' or worker.current_job == ARGV[3] then return 0 end
end
if redis.call('LREM', KEYS[1], 1, ARGV[1]) == 0 then
  return 0
end
redis.call('LPUSH', KEYS[2], ARGV[2])
redis.call('INCR', KEYS[2] .. ':seq')
redis.call('ZREM', KEYS[3], ARGV[3])
redis.call('HSET', KEYS[4],
  'status', 'queued', 'worker', '', 'backend', ARGV[4],
  'target_worker', ARGV[5], 'queue_class', ARGV[6], 'attempts', ARGV[7],
  'hardware_failures', ARGV[8], 'error', ARGV[9], 'processed', ARGV[11], 'failed', '0',
  'payload', ARGV[12])
redis.call('HDEL', KEYS[4], 'lease_owner', 'lease_expires_at', 'lease_expires_unix',
  'claim_token', 'claim_phase', 'finished_at', 'delivery_token', 'delivery_expires_unix',
  'delivery_claimed', 'requeued_by')
if ARGV[13] ~= '' then redis.call('HSET', KEYS[4], 'requeued_by', ARGV[13] .. ':' .. ARGV[14]) end
if redis.call('LLEN', KEYS[1]) == 0 then
  redis.call('SREM', KEYS[5], ARGV[10])
end
return 1`
	mode := "0"
	switch {
	case claim.reapExpired:
		mode = "1"
	case claim.reapUnstarted:
		mode = "2"
	}
	n, err := c.rdb.Eval(ctx, script, []string{
		processingKey, target, LeaseIndexKey, JobHashPrefix + job.ID, claimProcessingIndex(claim),
		WorkerPrefix + claim.WorkerID,
	}, claim.Raw, string(raw), job.ID, job.SelectedBackend, job.SelectedWorker, job.QueueClass,
		strconv.Itoa(job.Attempts), strconv.Itoa(job.HardwareFailures), reason,
		claim.WorkerID, strconv.Itoa(job.ProcessedOffset), string(raw), claim.Token, mode,
		int64(legacyUnstartedClaimGrace/time.Second)).Int()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: claim %s is no longer owned by worker %s", ErrClaimLost, job.ID, claim.WorkerID)
	}
	return nil
}

const recoverTrackedTransferScript = `
local statusType = redis.call('TYPE', KEYS[1]).ok
if statusType == 'none' then
  if redis.call('TYPE', KEYS[2]).ok ~= 'set' then
    return redis.error_reply('invalid tracked transfer index type') end
  redis.call('SREM', KEYS[2], ARGV[1])
  return 0
end
if statusType ~= 'hash' or
   (redis.call('TYPE', KEYS[2]).ok ~= 'set' and redis.call('TYPE', KEYS[2]).ok ~= 'none') or
   (redis.call('TYPE', KEYS[3]).ok ~= 'zset' and redis.call('TYPE', KEYS[3]).ok ~= 'none') or
   (redis.call('TYPE', KEYS[4]).ok ~= 'set' and redis.call('TYPE', KEYS[4]).ok ~= 'none') then
  return redis.error_reply('invalid tracked transfer index type')
end
if redis.call('HGET', KEYS[1], 'claim_phase') ~= 'transfer' then return 0 end
local owner = redis.call('HGET', KEYS[1], 'lease_owner')
local source = redis.call('HGET', KEYS[1], 'custody_source')
local sourceRaw = redis.call('HGET', KEYS[1], 'custody_raw')
local processingRaw = redis.call('HGET', KEYS[1], 'custody_processing_raw')
local generation = tonumber(redis.call('HGET', KEYS[1], 'claim_generation') or '')
if not owner or owner == '' or not source or not sourceRaw or not processingRaw or
   not generation or generation < 1 or math.floor(generation) ~= generation or
   string.sub(source, 1, 25) ~= 'juicefarm:queue:watch-v2:' or #source <= 25 then
  return redis.error_reply('invalid tracked transfer metadata')
end
local processing = 'juicefarm:watch:v2:processing:' .. owner
if (redis.call('TYPE', source).ok ~= 'list' and redis.call('TYPE', source).ok ~= 'none') or
   (redis.call('TYPE', processing).ok ~= 'list' and redis.call('TYPE', processing).ok ~= 'none') then
  return redis.error_reply('invalid tracked transfer lane type')
end
local inReady = redis.call('LPOS', source, sourceRaw)
local actualProcessingRaw = processingRaw
local inProcessing = redis.call('LPOS', processing, actualProcessingRaw)
if not inProcessing and processingRaw ~= sourceRaw then
  actualProcessingRaw = sourceRaw
  inProcessing = redis.call('LPOS', processing, actualProcessingRaw)
end
if not inReady and not inProcessing then
  return redis.error_reply('tracked transfer has no exact custody raw')
end
if inProcessing then
  if not inReady then
    redis.call('LPUSH', source, sourceRaw)
    redis.call('INCR', source .. ':seq')
  end
  if redis.call('LREM', processing, 1, actualProcessingRaw) ~= 1 then
    return redis.error_reply('tracked transfer processing receipt changed')
  end
end
redis.call('HSET', KEYS[1], 'status', 'queued')
redis.call('HDEL', KEYS[1], 'claim_phase', 'claim_token', 'lease_owner',
  'lease_expires_at', 'lease_expires_unix', 'custody_source', 'custody_raw',
  'custody_processing_raw')
redis.call('ZREM', KEYS[3], ARGV[1])
if redis.call('LLEN', processing) == 0 then redis.call('SREM', KEYS[4], owner) end
redis.call('SREM', KEYS[2], ARGV[1])
return 1`

func (c *Client) recoverTrackedTransfer(ctx context.Context, id string) (int, error) {
	return c.rdb.Eval(ctx, recoverTrackedTransferScript, []string{
		JobHashPrefix + id, trackedCustodyIndexKey, LeaseIndexKey, TrackedProcessingIndexKey,
	}, id).Int()
}

// RecoverAbandonedWorkers requeues every durable claim owned by a worker whose
// heartbeat expired. Routing is recomputed against current measured worker
// profiles: another verified render node wins, while CPU/H.264 is used only
// when no suitable accelerator remains online.
func (c *Client) RecoverAbandonedWorkers(ctx context.Context) (int, error) {
	total := 0
	// A transfer can fail before it has a processing receipt. Its job ID is
	// indexed before LMOVE, so resolve it independently of worker heartbeats.
	ids, err := c.rdb.SMembers(ctx, trackedCustodyIndexKey).Result()
	if err != nil {
		return 0, err
	}
	for _, id := range ids {
		n, err := c.recoverTrackedTransfer(ctx, id)
		if err != nil {
			return total, err
		}
		total += n
	}
	for _, group := range []struct {
		index, prefix string
		tracked       bool
	}{
		{ProcessingIndexKey, ProcessingPrefix, false},
		{TrackedProcessingIndexKey, TrackedProcessingPrefix, true},
	} {
		workers, err := c.rdb.SMembers(ctx, group.index).Result()
		if err != nil {
			return total, err
		}
		for _, workerID := range workers {
			alive, err := c.rdb.Exists(ctx, WorkerPrefix+workerID).Result()
			if err != nil {
				return total, err
			}
			if alive > 0 && !group.tracked {
				n, err := c.recoverUnstartedLegacyClaims(ctx, workerID)
				total += n
				if err != nil {
					return total, err
				}
				continue
			}
			lock := "juicefarm:reaper:" + group.prefix + workerID
			got, err := c.rdb.SetNX(ctx, lock, "1", 15*time.Second).Result()
			if err != nil || !got {
				continue
			}
			processingKey := group.prefix + workerID
			raws, listErr := c.rdb.LRange(ctx, processingKey, 0, -1).Result()
			if listErr != nil {
				_ = c.rdb.Del(ctx, lock).Err()
				return total, listErr
			}
			for _, raw := range raws {
				var job Job
				if err := json.Unmarshal([]byte(raw), &job); err != nil || job.ID == "" {
					if group.tracked {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, fmt.Errorf("malformed tracked processing receipt for worker %s", workerID)
					}
					if err := c.requeueMalformedClaim(ctx, processingKey, workerID, raw); err != nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, err
					}
					total++
					continue
				}
				if group.tracked && job.TrackedEpoch == "" {
					_ = c.rdb.Del(ctx, lock).Err()
					return total, fmt.Errorf("untracked job %s in isolated watch processing lane", job.ID)
				}
				held, heldErr := c.rdb.HGetAll(ctx, JobHashPrefix+job.ID).Result()
				if heldErr != nil {
					_ = c.rdb.Del(ctx, lock).Err()
					return total, heldErr
				}
				if held["held_token"] != "" {
					generation, parseErr := strconv.ParseInt(held["held_generation"], 10, 64)
					if parseErr != nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, parseErr
					}
					heldClaim := Claim{Job: job, Raw: raw, WorkerID: workerID, Token: held["held_token"], Generation: generation}
					if holdErr := c.HoldClaim(ctx, heldClaim, held["error"]); holdErr != nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, holdErr
					}
					total++
					continue
				}
				terminalTracked := false
				if group.tracked {
					fields, fieldsErr := c.rdb.HGetAll(ctx, JobHashPrefix+job.ID).Result()
					if fieldsErr != nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, fieldsErr
					}
					phase := fields["claim_phase"]
					if phase == "transfer" || fields["lease_owner"] != "" && fields["lease_owner"] != workerID {
						continue
					}
					terminalTracked = fields["status"] == StatusDone || fields["status"] == StatusFailed ||
						fields["status"] == StatusCanceled || fields["status"] == StatusDispatched
					if !terminalTracked && (phase == "" || phase == "reclaiming") && fields["status"] == StatusQueued &&
						fields["claim_token"] == "" && fields["lease_expires_unix"] == "" &&
						fields["lease_expires_at"] == "" {
						requeued, reclaimErr := c.reclaimUnreservedTrackedChild(ctx, processingKey,
							QueueKeyFor(&job), job, raw, workerID)
						if reclaimErr != nil {
							_ = c.rdb.Del(ctx, lock).Err()
							return total, reclaimErr
						}
						total += requeued
						continue
					}
				}
				if group.tracked && job.ParentID != "" && !terminalTracked {
					if len(job.Kinds) != 1 || !isDedicatedKind(job.Kinds[0]) ||
						(job.QueueClass != QueueClassServer && job.QueueClass != QueueClassRender && job.QueueClass != QueueClassCPU) {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, fmt.Errorf("invalid tracked execution child route for %s", job.ID)
					}
					phase, phaseErr := c.rdb.HGet(ctx, JobHashPrefix+job.ID, "claim_phase").Result()
					if phaseErr != nil && phaseErr != redis.Nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, phaseErr
					}
					if phase != "reserved" && phase != "reclaiming" && phase != "running" {
						continue
					}
					token, tokenErr := c.rdb.HGet(ctx, JobHashPrefix+job.ID, "claim_token").Result()
					if tokenErr != nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, tokenErr
					}
					requeued, reclaimErr := c.reclaimTrackedReservation(ctx, processingKey,
						QueueKeyFor(&job), job, raw, workerID, token)
					if reclaimErr != nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, reclaimErr
					}
					total += requeued
					continue
				}
				if alive > 0 && !group.tracked {
					continue
				}
				if !group.tracked || !terminalTracked && job.ParentID == "" {
					expires, expiryErr := c.rdb.HGet(ctx, JobHashPrefix+job.ID, "lease_expires_unix").Int64()
					if expiryErr != nil && expiryErr != redis.Nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, expiryErr
					}
					if !group.tracked {
						// Legacy start and renew write delivery_expires_unix. Honour it
						// (and any lease_expires_unix) so a worker whose heartbeat lapsed
						// keeps a delivery it is still renewing.
						delivery, deliveryErr := c.rdb.HGet(ctx, JobHashPrefix+job.ID, "delivery_expires_unix").Int64()
						if deliveryErr != nil && deliveryErr != redis.Nil {
							_ = c.rdb.Del(ctx, lock).Err()
							return total, deliveryErr
						}
						if delivery > expires {
							expires = delivery
						}
					}
					// Both lease deadlines are stamped from Redis TIME.
					redisNow, timeErr := c.rdb.Time(ctx).Result()
					if timeErr != nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, timeErr
					}
					if expires > redisNow.Unix() {
						continue
					}
				}
				claim := Claim{Job: job, Raw: raw, WorkerID: workerID}
				if !group.tracked {
					// Fence the ACK or requeue below on the delivery observed here.
					claim.Token = held["delivery_token"]
					claim.reapExpired = true
				}
				if job.TrackedEpoch != "" {
					claim.Token, err = c.rdb.HGet(ctx, JobHashPrefix+job.ID, "claim_token").Result()
					if err != nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, err
					}
					claim.Generation, err = c.rdb.HGet(ctx, JobHashPrefix+job.ID, "claim_generation").Int64()
					if err != nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, err
					}
				}
				status, statusErr := c.rdb.HGet(ctx, JobHashPrefix+job.ID, "status").Result()
				if statusErr != nil && statusErr != redis.Nil {
					_ = c.rdb.Del(ctx, lock).Err()
					return total, statusErr
				}
				if status == StatusDone || status == StatusFailed || status == StatusCanceled || status == StatusDispatched {
					// Terminal/dispatched status was committed before the original
					// worker lost its ACK response or heartbeat. The status is the
					// durable execution proof; requeueing this receipt would run or
					// recount already-completed work. Finish only the orphaned ACK.
					if err := c.AckClaim(ctx, claim); err != nil {
						if !group.tracked && errors.Is(err, ErrClaimLost) {
							continue // the delivery moved on since this scan read it
						}
						_ = c.rdb.Del(ctx, lock).Err()
						return total, err
					}
					total++
					continue
				}
				if job.TrackedEpoch != "" && job.ParentID == "" {
					complete, err := c.TrackedPlanComplete(ctx, job)
					if err != nil {
						_ = c.rdb.Del(ctx, lock).Err()
						return total, err
					}
					if complete {
						if err := c.AckClaim(ctx, claim); err != nil {
							_ = c.rdb.Del(ctx, lock).Err()
							return total, err
						}
						total++
						continue
					}
					if err := c.deferTrackedClaim(ctx, claim,
						"planner lease expired before complete publication", time.Now(), true); err != nil {
						if errors.Is(err, ErrClaimLost) {
							continue
						}
						_ = c.rdb.Del(ctx, lock).Err()
						return total, err
					}
					total++
					continue
				}
				reason := "recovered after worker " + workerID + " disappeared; compatible worker selection rerun"
				statusReason, reasonErr := c.rdb.HGet(ctx, JobHashPrefix+job.ID, "error").Result()
				if reasonErr != nil && reasonErr != redis.Nil {
					_ = c.rdb.Del(ctx, lock).Err()
					return total, reasonErr
				}
				// An interrupted explicit CPU compatibility fallback must remain on
				// that lane. Re-running initial routing here previously promoted it to
				// the restarted GPU, whose live admission split the same sources into
				// a nested -cpu-cpu-cpu child. Worker loss is not new codec evidence.
				if job.QueueClass == QueueClassCPU && legacyCPUFallbackLocked(job, statusReason) &&
					!temporaryAvailabilityFallback(job, statusReason) {
					job.Attempts++
					job.CPUFallbackLocked = true
					provenance := strings.TrimSpace(job.RoutingReason)
					if provenance == "" {
						provenance = strings.TrimSpace(statusReason)
					}
					if provenance != "" {
						reason = provenance + "; recovered after worker " + workerID +
							" disappeared; preserved explicit CPU route"
					}
					if err := c.requeueClaimAs(ctx, claim, job, reason); err != nil {
						if !group.tracked && errors.Is(err, ErrClaimLost) {
							continue // renewed, completed or re-delivered since the scan
						}
						_ = c.rdb.Del(ctx, lock).Err()
						return total, err
					}
				} else if err := c.RequeueClaim(ctx, claim, false, reason); err != nil {
					if !group.tracked && errors.Is(err, ErrClaimLost) {
						continue // renewed, completed or re-delivered since the scan
					}
					_ = c.rdb.Del(ctx, lock).Err()
					return total, err
				}
				total++
			}
			_ = c.rdb.Del(ctx, lock).Err()
		}
	}
	return total, nil
}

// legacyUnstartedClaimGrace is how long a live worker may hold a legacy
// delivery it has not started before the reaper returns it to its lane. A
// legacy claim has no lease and the reaper otherwise leaves a live worker's
// legacy receipts alone, so a claim the worker never learned of (a claim EVAL
// that reached Redis after the worker gave up on it and spent its token) would
// wait for as long as the worker lives. Between the claim reply and
// MarkClaimRunning, jmfarm makes at most a reroute requeue (which releases the
// receipt itself) and a heartbeat that names the job as current_job, which
// this reaper respects. A worker that cannot finish those within WorkerTTL has
// lost its heartbeat, and the dead-worker path already requeues its unstarted
// receipt at once, so two TTLs is more patient than the reaper already is.
// The requeue is fenced on the delivery token and the queued status that
// MarkClaimRunning checks and changes in one script: if the bound is ever
// wrong, the start fails with ErrClaimLost and the job runs once, elsewhere.
const legacyUnstartedClaimGrace = 2 * WorkerTTL

// stampLegacyClaimScript records when the reaper first saw an unstarted
// delivery whose claim carries no claim time (a claim script from before
// delivery_claimed), so the grace runs from then.
const stampLegacyClaimScript = `
local token = redis.call('HGET', KEYS[1], 'delivery_token')
if not token or token ~= ARGV[1] or redis.call('HGET', KEYS[1], 'status') ~= 'queued' or
   redis.call('HEXISTS', KEYS[1], 'held_token') == 1 or not redis.call('LPOS', KEYS[2], ARGV[2]) then
  return 0
end
if string.match(redis.call('HGET', KEYS[1], 'delivery_claimed') or '', '^(.*):%d+$') == token then return 0 end
redis.call('HSET', KEYS[1], 'delivery_claimed', token .. ':' .. redis.call('TIME')[1])
return 1`

// recoverUnstartedLegacyClaims returns to their lanes the legacy deliveries a
// live worker has held unstarted for longer than legacyUnstartedClaimGrace.
func (c *Client) recoverUnstartedLegacyClaims(ctx context.Context, workerID string) (int, error) {
	lock := "juicefarm:reaper:" + ProcessingPrefix + workerID
	got, err := c.rdb.SetNX(ctx, lock, "1", 15*time.Second).Result()
	if err != nil || !got {
		return 0, nil
	}
	defer func() { _ = c.rdb.Del(ctx, lock).Err() }()
	processingKey := ProcessingPrefix + workerID
	raws, err := c.rdb.LRange(ctx, processingKey, 0, -1).Result()
	if err != nil {
		return 0, err
	}
	total := 0
	for _, raw := range raws {
		var job Job
		if err := json.Unmarshal([]byte(raw), &job); err != nil || job.ID == "" || job.TrackedEpoch != "" {
			continue
		}
		fields, err := c.rdb.HMGet(ctx, JobHashPrefix+job.ID, "status", "delivery_token", "delivery_claimed",
			"held_token", "error").Result()
		if err != nil {
			return total, err
		}
		text := func(i int) string { value, _ := fields[i].(string); return value }
		token := text(1)
		if text(0) != StatusQueued || token == "" || text(3) != "" {
			continue // started, finished, held, or a record from before tokens
		}
		if stamped := text(2); !strings.HasPrefix(stamped, token+":") {
			if err := c.rdb.Eval(ctx, stampLegacyClaimScript, []string{JobHashPrefix + job.ID, processingKey},
				token, raw).Err(); err != nil {
				return total, err
			}
			continue
		}
		// The job never ran: keep its route, attempts and routing note.
		claim := Claim{Job: job, Raw: raw, WorkerID: workerID, Token: token, reapUnstarted: true}
		if err := c.RequeueClaimSameRoute(ctx, claim, text(4)); err != nil {
			if errors.Is(err, ErrClaimLost) {
				continue // started, still within the grace, or current on the heartbeat
			}
			return total, err
		}
		total++
	}
	return total, nil
}

func (c *Client) reclaimTrackedReservation(ctx context.Context, processingKey, destination string,
	job Job, raw, workerID, token string) (int, error) {
	generation, err := c.rdb.HGet(ctx, JobHashPrefix+job.ID, "claim_generation").Result()
	if err != nil {
		return 0, err
	}
	n, err := c.rdb.Eval(ctx, reclaimTrackedReservationScript, []string{
		processingKey, destination, JobHashPrefix + job.ID, LeaseIndexKey, TrackedProcessingIndexKey,
	}, token, workerID, raw, 0, job.ID, generation).Int()
	if err != nil {
		return 0, err
	}
	return n, nil
}

func (c *Client) reclaimUnreservedTrackedChild(ctx context.Context, processingKey, destination string,
	job Job, raw, workerID string) (int, error) {
	n, err := c.rdb.Eval(ctx, reclaimUnreservedTrackedChildScript, []string{
		processingKey, destination, JobHashPrefix + job.ID, TrackedProcessingIndexKey,
	}, raw, workerID).Int()
	if err != nil {
		return 0, err
	}
	return n, nil
}

const reclaimUnreservedTrackedChildScript = `
local sourceType = redis.call('TYPE', KEYS[1]).ok
local destinationType = redis.call('TYPE', KEYS[2]).ok
local statusType = redis.call('TYPE', KEYS[3]).ok
local processingIndexType = redis.call('TYPE', KEYS[4]).ok
if sourceType ~= 'list' or
   (destinationType ~= 'list' and destinationType ~= 'none') or
   statusType ~= 'hash' or
   (processingIndexType ~= 'set' and processingIndexType ~= 'none') then
  return redis.error_reply('invalid unreserved tracked recovery key type')
end
local phase = redis.call('HGET', KEYS[3], 'claim_phase')
local owner = redis.call('HGET', KEYS[3], 'lease_owner')
if redis.call('HGET', KEYS[3], 'status') ~= 'queued' or
   (phase ~= false and phase ~= 'reclaiming') or
   (owner ~= false and owner ~= ARGV[2]) or
   redis.call('HGET', KEYS[3], 'claim_token') or
   redis.call('HGET', KEYS[3], 'lease_expires_unix') or
   redis.call('HGET', KEYS[3], 'lease_expires_at') then
  return 0
end
if not redis.call('LPOS', KEYS[1], ARGV[1]) then return 0 end
redis.call('HSET', KEYS[3], 'claim_phase', 'reclaiming', 'lease_owner', ARGV[2], 'error',
  'recovering tracked child before reservation')
if not redis.call('LPOS', KEYS[2], ARGV[1]) then
  redis.call('LPUSH', KEYS[2], ARGV[1])
  redis.call('INCR', KEYS[2] .. ':seq')
end
if redis.call('LREM', KEYS[1], 1, ARGV[1]) ~= 1 then return 0 end
if redis.call('LLEN', KEYS[1]) == 0 then redis.call('SREM', KEYS[4], ARGV[2]) end
redis.call('HDEL', KEYS[3], 'claim_phase', 'lease_owner')
return 1`

const reclaimTrackedReservationScript = `
local sourceType = redis.call('TYPE', KEYS[1]).ok
local destinationType = redis.call('TYPE', KEYS[2]).ok
local statusType = redis.call('TYPE', KEYS[3]).ok
local leaseIndexType = redis.call('TYPE', KEYS[4]).ok
local processingIndexType = redis.call('TYPE', KEYS[5]).ok
if sourceType ~= 'list' or
   (destinationType ~= 'list' and destinationType ~= 'none') or
   statusType ~= 'hash' or
   (leaseIndexType ~= 'zset' and leaseIndexType ~= 'none') or
   (processingIndexType ~= 'set' and processingIndexType ~= 'none') then
  return redis.error_reply('invalid tracked reservation recovery key type')
end
local redisNow = tonumber(redis.call('TIME')[1])
if redis.call('HGET', KEYS[3], 'claim_token') ~= ARGV[1] or
   redis.call('HGET', KEYS[3], 'lease_owner') ~= ARGV[2] or
   redis.call('HGET', KEYS[3], 'claim_generation') ~= ARGV[6] or
   (redis.call('HGET', KEYS[3], 'claim_phase') ~= 'reserved' and
    redis.call('HGET', KEYS[3], 'claim_phase') ~= 'reclaiming' and
    redis.call('HGET', KEYS[3], 'claim_phase') ~= 'running') or
   (redis.call('HGET', KEYS[3], 'status') ~= 'queued' and
    redis.call('HGET', KEYS[3], 'status') ~= 'running') or
   tonumber(redis.call('HGET', KEYS[3], 'lease_expires_unix') or '0') > redisNow then
  return 0
end
if not redis.call('LPOS', KEYS[1], ARGV[3]) then return 0 end
redis.call('HSET', KEYS[3], 'claim_phase', 'reclaiming', 'error',
  'recovering expired reservation before execution')
redis.call('LREM', KEYS[2], 0, ARGV[3])
redis.call('LPUSH', KEYS[2], ARGV[3])
redis.call('INCR', KEYS[2] .. ':seq')
redis.call('ZREM', KEYS[4], ARGV[5])
if redis.call('LREM', KEYS[1], 1, ARGV[3]) ~= 1 then return 0 end
redis.call('HSET', KEYS[3], 'status', 'queued')
redis.call('HDEL', KEYS[3], 'claim_phase', 'claim_token', 'lease_owner',
  'lease_expires_at', 'lease_expires_unix')
if redis.call('LLEN', KEYS[1]) == 0 then redis.call('SREM', KEYS[5], ARGV[2]) end
return 1`

func (c *Client) requeueMalformedClaim(ctx context.Context, processingKey, workerID, raw string) error {
	const script = `
redis.call('LREM', KEYS[1], 1, ARGV[1])
redis.call('LPUSH', KEYS[2], ARGV[1])
redis.call('INCR', KEYS[2] .. ':seq')
if redis.call('LLEN', KEYS[1]) == 0 then
  redis.call('SREM', KEYS[3], ARGV[2])
end
return 1`
	return c.rdb.Eval(ctx, script, []string{processingKey, QueueKey, ProcessingIndexKey}, raw, workerID).Err()
}
