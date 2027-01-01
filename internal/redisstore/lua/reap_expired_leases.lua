-- reap_expired_leases.lua — fence off expired leases and mark them reconciling.
--
-- Expired 'offered' attempts become cancelled terminal outcomes with zero
-- measured usage and durable budget-release work. Expired 'claimed'/'running'
-- attempts go to 'reconciling' (never blindly back to 'queued') and get a fresh
-- fence generation so a stale holder renew or complete fails with
-- ERR_FENCE_MISMATCH.
-- The caller reads candidates with ZRANGE KEYS[2] -inf now_ms BYSCORE LIMIT
-- and declares every attempt key, so per-key ACLs and cluster key declaration
-- see each key touched here; the script only compares keys, it never builds
-- one. Each lease is re-checked because a holder may renew or complete
-- between that read and this script.
-- A lease member the attempt-id grammar rejects (empty, or containing '{' or
-- '}') has no attempt key to declare. The caller passes it after the
-- candidates and the script only drops it from the lease zset once expired, so
-- it can never wedge the oldest-first candidate read; it is never reconciled.
-- Single slot: every key shares the {pool:<pid>} hash tag.
-- KEYS[1]   = {pool:<pid>}:ctr          hash: seq, inflight
-- KEYS[2]   = {pool:<pid>}:leases       zset: attempt_id -> lease_exp_ms
-- KEYS[3]   = {pool:<pid>}:budget_actions durable release work
-- KEYS[3+i] = {pool:<pid>}:att:<aid_i>  hash for the attempt in ARGV[1+i]
-- KEYS[3+n+k] = {pool:<pid>}:sys:<sid_k>:leases optional per-system lease zsets
-- ARGV[1]   = now_ms
-- ARGV[1+i] = aid_i                     candidate attempt id, i = 1..#KEYS-3
-- ARGV[#KEYS-2+j] = member_j            unaddressable lease member to drop
-- Returns array of reaped attempt ids.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

-- Mirrors the Go key builders' id check (checkID in keys.go).
local function bad_id(id)
  return id == '' or string.find(id, '[{}]') ~= nil
end

if #KEYS < 3 or #ARGV < 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = strip_suffix(KEYS[2], ':leases')
if not base or not base:match('^%{[^{}]+%}$') or (KEYS[1] ~= base .. ':ctr' or KEYS[3] ~= base .. ':budget_actions') then
  return redis.error_reply('ERR_BAD_INPUT')
end
local att_prefix = base .. ':att:'
local sys_prefix = base .. ':sys:'
local n = 0
local sys_lease_key_idx = {}
local in_sys_section = false
for k = 4, #KEYS do
  local key = KEYS[k]
  if not in_sys_section and key:sub(1, #att_prefix) == att_prefix then
    n = n + 1
  else
    in_sys_section = true
    local without_suffix = strip_suffix(key, ':leases')
    if not without_suffix or without_suffix:sub(1, #sys_prefix) ~= sys_prefix then
      return redis.error_reply('ERR_BAD_INPUT')
    end
    local sid = without_suffix:sub(#sys_prefix + 1)
    if bad_id(sid) then
      return redis.error_reply('ERR_BAD_INPUT')
    end
    sys_lease_key_idx[sid] = k
  end
end
if #ARGV < n + 1 then
  return redis.error_reply('ERR_BAD_INPUT')
end
for i = 1, n do
  local aid = ARGV[i + 1]
  if bad_id(aid) or KEYS[i + 3] ~= att_prefix .. aid then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end
for j = n + 2, #ARGV do
  if not bad_id(ARGV[j]) then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

local reaped = {}
for i = 1, n do
  local aid = ARGV[i + 1]
  local lease_exp = tonumber(redis.call('ZSCORE', KEYS[2], aid))
  if lease_exp and lease_exp <= now_ms then
    local state = redis.call('HGET', KEYS[i + 3], 'state')
    local holder = redis.call('HGET', KEYS[i + 3], 'sys')
    if state == 'offered' then
      redis.call('HSET', KEYS[i + 3],
        'state', 'cancelled',
        'completed_ms', now_ms,
        'outcome_reason', 'accept_lease_expired',
        'outcome_class', 'cancelled',
        'measured_usage', '0')
      redis.call('HINCRBY', KEYS[i + 3], 'revision', 1)
      redis.call('HDEL', KEYS[i + 3], 'lease_exp')
      if redis.call('HGET', KEYS[i + 3], 'capacity_reserved') == '1' then
        if holder and holder ~= '' then
          local reserved_slots = tonumber(redis.call('HGET', KEYS[1], 'reserved:' .. holder)) or 0
          if reserved_slots > 0 then
            redis.call('HINCRBY', KEYS[1], 'reserved:' .. holder, -1)
          end
        end
        redis.call('HDEL', KEYS[i + 3], 'capacity_reserved')
      end
      reaped[#reaped + 1] = aid
    elseif state == 'claimed' or state == 'running' then
      redis.call('HINCRBY', KEYS[1], 'seq', 1)
      local fence = redis.call('HGET', KEYS[1], 'seq')
      redis.call('HSET', KEYS[i + 3],
        'state', 'reconciling',
        'fence', fence,
        'reconciled_ms', now_ms)
      redis.call('HDEL', KEYS[i + 3], 'lease_exp')
      local inflight = tonumber(redis.call('HGET', KEYS[1], 'inflight')) or 0
      if inflight > 0 then
        redis.call('HINCRBY', KEYS[1], 'inflight', -1)
      end
      reaped[#reaped + 1] = aid
    end
    if state == 'offered' then
      redis.call('HSET', KEYS[i + 3], 'budget_action', 'release')
      redis.call('ZADD', KEYS[3], now_ms, aid)
    elseif state == 'claimed' or state == 'running' then
      local budget_id = redis.call('HGET', KEYS[i + 3], 'budget_id')
      if budget_id and budget_id ~= '' then
        redis.call('HSET', KEYS[i + 3], 'budget_action', 'release')
      end
      redis.call('ZADD', KEYS[3], now_ms, aid)
    end
    redis.call('ZREM', KEYS[2], aid)
    if holder and holder ~= '' then
      local sys_idx = sys_lease_key_idx[holder]
      if sys_idx then
        redis.call('ZREM', KEYS[sys_idx], aid)
      end
    end
  end
end
for j = n + 2, #ARGV do
  local lease_exp = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[j]))
  if lease_exp and lease_exp <= now_ms then
    redis.call('ZREM', KEYS[2], ARGV[j])
  end
end
return reaped
