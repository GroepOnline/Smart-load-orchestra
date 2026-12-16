-- cancel_offered_attempt.lua — cancel exactly one never-claimed offered attempt.
--
-- Canonical cancellation can arrive while a runner has not claimed the pool
-- offer. Only the offered state is safe to complete here with zero measured
-- usage: no runner accepted the lease and no workload preparation could start.
-- Claimed/running/reconciling attempts are returned unchanged so the caller
-- fails closed instead of fabricating usage or completion evidence.
-- Single slot: every key shares the pool hash tag. KEYS must match
-- attempt_id exactly; a mismatch is rejected before any read or write.
-- KEYS[1] = pool ctr hash: reserved:<sys>
-- KEYS[2] = pool attempt hash
-- KEYS[3] = pool leases zset
-- KEYS[4] = pool budget_actions zset
-- KEYS[5] = pool cancel_actions zset
-- KEYS[6] = pool sys:<sid>:offers zset
-- ARGV[1] = now_ms caller-injected deterministic clock
-- ARGV[2] = attempt_id
-- ARGV[3] = job_id exact ownership evidence
-- ARGV[4] = sys_id assigned system for offer index cleanup
-- Returns the current state after the atomic decision.

if #KEYS ~= 6 or #ARGV ~= 4 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local aid = ARGV[2]
local job_id = ARGV[3]
local sys_id = ARGV[4]

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[1], ':ctr')
if not base or not base:match('^%{[^{}]+%}$') or aid == '' or job_id == '' or sys_id == ''
  or KEYS[2] ~= base .. ':att:' .. aid or KEYS[3] ~= base .. ':leases'
  or KEYS[4] ~= base .. ':budget_actions' or KEYS[5] ~= base .. ':cancel_actions'
  or KEYS[6] ~= base .. ':sys:' .. sys_id .. ':offers' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local current = redis.call('HMGET', KEYS[2], 'state', 'job', 'sys', 'capacity_reserved')
local state = current[1]
if state == false then
  return redis.error_reply('ERR_NO_ATTEMPT')
end
if current[2] ~= job_id then
  return redis.error_reply('ERR_ATTEMPT_CONFLICT')
end
if state == 'succeeded' or state == 'failed' or state == 'cancelled' then
  return state
end
if state ~= 'offered' then
  return state
end
if current[3] and current[3] ~= '' and current[3] ~= sys_id then
  return redis.error_reply('ERR_ATTEMPT_CONFLICT')
end

redis.call('HSET', KEYS[2],
  'state', 'cancelled',
  'completed_ms', now_ms,
  'outcome_reason', 'canonical_job_cancelled',
  'outcome_class', 'cancelled',
  'measured_usage', '0',
  'budget_action', 'release')
redis.call('HINCRBY', KEYS[2], 'revision', 1)
redis.call('HDEL', KEYS[2], 'lease_exp')
if current[4] == '1' then
  local holder = current[3]
  if holder and holder ~= '' then
    local reserved_slots = tonumber(redis.call('HGET', KEYS[1], 'reserved:' .. holder)) or 0
    if reserved_slots > 0 then
      redis.call('HINCRBY', KEYS[1], 'reserved:' .. holder, -1)
    end
  end
  redis.call('HDEL', KEYS[2], 'capacity_reserved')
end
redis.call('ZREM', KEYS[3], aid)
redis.call('ZADD', KEYS[4], now_ms, aid)
redis.call('ZREM', KEYS[5], aid)
redis.call('ZREM', KEYS[6], aid)
return 'cancelled'
