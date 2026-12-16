-- claim_attempt.lua — atomically lease an offered attempt to an online system.
--
-- Single slot: every key shares the {pool:<pid>} hash tag. KEYS must match
-- sys_id/attempt_id exactly; a mismatch is rejected before any read or write.
-- KEYS[1] = {pool:<pid>}:ctr        hash: seq (fence counter), inflight
-- KEYS[2] = {pool:<pid>}:sys:<sid>  hash: status, err_streak
-- KEYS[3] = {pool:<pid>}:att:<aid>  hash: state, kind, sys, fence, lease_exp, ...
-- KEYS[4] = {pool:<pid>}:leases     zset: attempt_id -> lease_exp_ms
-- KEYS[5] = {pool:<pid>}:budget_actions   zset: attempt_id -> reconciliation due_ms
-- KEYS[6] = {pool:<pid>}:sys:<sid>:offers zset: attempt_id -> accept lease_exp_ms
-- ARGV[1] = now_ms         caller-supplied deterministic clock (no Lua TIME)
-- ARGV[2] = lease_exp_ms   exact running-lease deadline protected in the budget slot
-- ARGV[3] = sys_id         claiming system
-- ARGV[4] = attempt_id     attempt leased (zset member)
-- ARGV[5] = optional exact request identity for recovery
-- Returns {fence_token, lease_exp_ms} or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local lease_exp = tonumber(ARGV[2])
if not lease_exp or lease_exp <= now_ms or lease_exp % 1 ~= 0 or lease_exp > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local sys_id = ARGV[3]
local aid = ARGV[4]

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[1], ':ctr')
if #KEYS ~= 6 or not base or not base:match('^%{[^{}]+%}$') or not sys_id or sys_id == '' or not aid or aid == ''
  or KEYS[2] ~= base .. ':sys:' .. sys_id or KEYS[3] ~= base .. ':att:' .. aid
  or KEYS[4] ~= base .. ':leases' or KEYS[5] ~= base .. ':budget_actions'
  or KEYS[6] ~= base .. ':sys:' .. sys_id .. ':offers' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local status = redis.call('HGET', KEYS[2], 'status')
if status ~= 'online' then
  return redis.error_reply('ERR_SYSTEM_NOT_ONLINE')
end

local state = redis.call('HGET', KEYS[3], 'state')
if state == false then
  return redis.error_reply('ERR_NO_ATTEMPT')
end
local claim_request = ARGV[5] or ''
if state ~= 'offered' then
  if state == 'claimed' and claim_request ~= '' then
    local stored = redis.call('HMGET', KEYS[3], 'sys', 'claim_request', 'fence', 'lease_exp')
    local stored_fence = tonumber(stored[3])
    local stored_exp = tonumber(stored[4])
    if stored[1] == sys_id and stored[2] == claim_request and stored_fence and stored_fence >= 1 and stored_exp and stored_exp > now_ms then
      -- Anchor the replay on this connection for WaitAOF without changing
      -- lease expiry, revision, fence, or inflight state.
      redis.call('HSET', KEYS[3], 'claim_request', claim_request)
      return { stored_fence, stored_exp }
    end
  end
  return redis.error_reply('ERR_ATTEMPT_NOT_CLAIMABLE')
end

local assigned = redis.call('HGET', KEYS[3], 'sys')
if assigned and assigned ~= '' and assigned ~= sys_id then
  return redis.error_reply('ERR_NOT_HOLDER')
end
local offered_exp = tonumber(redis.call('HGET', KEYS[3], 'lease_exp'))
if not offered_exp or now_ms >= offered_exp then
  return redis.error_reply('ERR_NO_LEASE')
end

local fence = tonumber(redis.call('HGET', KEYS[3], 'fence'))
if not fence or fence < 1 then
  redis.call('HINCRBY', KEYS[1], 'seq', 1)
  fence = tonumber(redis.call('HGET', KEYS[1], 'seq'))
end
redis.call('HSET', KEYS[3],
  'state', 'claimed',
  'sys', sys_id,
  'fence', fence,
  'lease_exp', lease_exp,
  'claimed_ms', now_ms,
  'claim_request', claim_request)
redis.call('HINCRBY', KEYS[3], 'revision', 1)
redis.call('ZADD', KEYS[4], lease_exp, aid)
redis.call('ZADD', KEYS[5], now_ms, aid)
redis.call('ZREM', KEYS[6], aid)
redis.call('HINCRBY', KEYS[1], 'inflight', 1)
return { fence, lease_exp }
