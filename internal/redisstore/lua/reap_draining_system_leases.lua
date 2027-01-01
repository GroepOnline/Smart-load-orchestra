-- reap_draining_system_leases.lua — fence active leases held by a draining system past DrainDeadlineAt.
--
-- Single slot: every key shares the {pool:<pid>} hash tag.
-- KEYS[1]   = {pool:<pid>}:ctr             hash: seq, inflight
-- KEYS[2]   = {pool:<pid>}:leases          zset: attempt_id -> lease_exp_ms
-- KEYS[3]   = {pool:<pid>}:budget_actions  durable release/reconciliation work
-- KEYS[4]   = {pool:<pid>}:sys:<sid>       hash: status
-- KEYS[5]   = {pool:<pid>}:sys:<sid>:leases zset: attempt_id -> lease_exp_ms
-- KEYS[5+i] = {pool:<pid>}:att:<aid_i>     hash for candidate attempt ARGV[2+i]
-- ARGV[1]   = now_ms
-- ARGV[2]   = sys_id
-- ARGV[2+i] = aid_i                        candidate attempt id, i = 1..#KEYS-5
-- Returns array of reaped attempt ids.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end

local sys_id = ARGV[2]
local n = #KEYS - 5
if n < 0 or #ARGV ~= n + 2 or not sys_id or sys_id == '' or string.find(sys_id, '[{}]') ~= nil then
  return redis.error_reply('ERR_BAD_INPUT')
end

local base = strip_suffix(KEYS[2], ':leases')
if not base or not base:match('^%{[^{}]+%}$')
  or KEYS[1] ~= base .. ':ctr'
  or KEYS[3] ~= base .. ':budget_actions'
  or KEYS[4] ~= base .. ':sys:' .. sys_id
  or KEYS[5] ~= base .. ':sys:' .. sys_id .. ':leases' then
  return redis.error_reply('ERR_BAD_INPUT')
end

for i = 1, n do
  local aid = ARGV[i + 2]
  if not aid or aid == '' or string.find(aid, '[{}]') ~= nil or KEYS[i + 5] ~= base .. ':att:' .. aid then
    return redis.error_reply('ERR_BAD_INPUT')
  end
end

if redis.call('HGET', KEYS[4], 'status') ~= 'draining' then
  return {}
end

local reaped = {}
for i = 1, n do
  local aid = ARGV[i + 2]
  local lease_exp = redis.call('ZSCORE', KEYS[2], aid)
  if lease_exp ~= false then
    local att = redis.call('HMGET', KEYS[i + 5], 'state', 'sys', 'cancel_requested', 'budget_id', 'capacity_reserved')
    local state = att[1]
    local holder = att[2]
    local cancel_requested = att[3] or ''
    local budget_id = att[4]
    local capacity_reserved = att[5]
    if holder == sys_id then
      if state == 'offered' then
        local outcome_class = 'evicted'
        if cancel_requested == '1' then
          outcome_class = 'cancelled'
        end
        redis.call('HSET', KEYS[i + 5],
          'state', 'cancelled',
          'completed_ms', now_ms,
          'outcome_reason', 'drain_deadline_exceeded',
          'outcome_class', outcome_class,
          'measured_usage', '0',
          'drain_reaped', '1',
          'budget_action', 'release')
        redis.call('HINCRBY', KEYS[i + 5], 'revision', 1)
        redis.call('HDEL', KEYS[i + 5], 'lease_exp')
        if capacity_reserved == '1' then
          local reserved_slots = tonumber(redis.call('HGET', KEYS[1], 'reserved:' .. sys_id)) or 0
          if reserved_slots > 0 then
            redis.call('HINCRBY', KEYS[1], 'reserved:' .. sys_id, -1)
          end
          redis.call('HDEL', KEYS[i + 5], 'capacity_reserved')
        end
        redis.call('ZADD', KEYS[3], now_ms, aid)
        redis.call('ZREM', KEYS[2], aid)
        redis.call('ZREM', KEYS[5], aid)
        reaped[#reaped + 1] = aid
      elseif state == 'claimed' or state == 'running' then
        redis.call('HINCRBY', KEYS[1], 'seq', 1)
        local fence = redis.call('HGET', KEYS[1], 'seq')
        redis.call('HSET', KEYS[i + 5],
          'state', 'reconciling',
          'fence', fence,
          'reconciled_ms', now_ms,
          'drain_reaped', '1')
        redis.call('HDEL', KEYS[i + 5], 'lease_exp')
        if capacity_reserved == '1' then
          local reserved_slots = tonumber(redis.call('HGET', KEYS[1], 'reserved:' .. sys_id)) or 0
          if reserved_slots > 0 then
            redis.call('HINCRBY', KEYS[1], 'reserved:' .. sys_id, -1)
          end
          redis.call('HDEL', KEYS[i + 5], 'capacity_reserved')
        end
        local inflight = tonumber(redis.call('HGET', KEYS[1], 'inflight')) or 0
        if inflight > 0 then
          redis.call('HINCRBY', KEYS[1], 'inflight', -1)
        end
        if budget_id and budget_id ~= '' then
          redis.call('HSET', KEYS[i + 5], 'budget_action', 'release')
        end
        redis.call('ZADD', KEYS[3], now_ms, aid)
        redis.call('ZREM', KEYS[2], aid)
        redis.call('ZREM', KEYS[5], aid)
        reaped[#reaped + 1] = aid
      else
        redis.call('ZREM', KEYS[5], aid)
      end
    else
      redis.call('ZREM', KEYS[5], aid)
    end
  else
    redis.call('ZREM', KEYS[5], aid)
  end
end
return reaped
