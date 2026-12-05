-- claim_attempt.lua — atomically lease an offered attempt to an online system.
--
-- Single slot: every key shares the {pool:<pid>} hash tag. KEYS must match
-- sys_id/attempt_id exactly; a mismatch is rejected before any read or write.
-- KEYS[1] = {pool:<pid>}:ctr        hash: seq (fence counter), inflight
-- KEYS[2] = {pool:<pid>}:sys:<sid>  hash: status, err_streak
-- KEYS[3] = {pool:<pid>}:att:<aid>  hash: state, kind, sys, fence, lease_exp, ...
-- KEYS[4] = {pool:<pid>}:leases     zset: attempt_id -> lease_exp_ms
-- ARGV[1] = now_ms         caller-supplied deterministic clock (no Lua TIME)
-- ARGV[2] = lease_ttl_ms   running-lease TTL from policy
-- ARGV[3] = sys_id         claiming system
-- ARGV[4] = attempt_id     attempt leased (zset member)
-- Returns {fence_token, lease_exp_ms} or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local ttl_ms = tonumber(ARGV[2])
if not ttl_ms or ttl_ms < 1 or ttl_ms % 1 ~= 0 or ttl_ms > 9007199254740991 or now_ms + ttl_ms > 9007199254740991 then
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
if not base or not base:match('^%{[^{}]+%}$') or not sys_id or sys_id == '' or not aid or aid == ''
  or KEYS[2] ~= base .. ':sys:' .. sys_id or KEYS[3] ~= base .. ':att:' .. aid
  or KEYS[4] ~= base .. ':leases' then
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
if state ~= 'offered' then
  return redis.error_reply('ERR_ATTEMPT_NOT_CLAIMABLE')
end

local assigned = redis.call('HGET', KEYS[3], 'sys')
if assigned and assigned ~= '' and assigned ~= sys_id then
  return redis.error_reply('ERR_NOT_HOLDER')
end

local fence = tonumber(redis.call('HGET', KEYS[3], 'fence'))
if not fence or fence < 1 then
  redis.call('HINCRBY', KEYS[1], 'seq', 1)
  fence = tonumber(redis.call('HGET', KEYS[1], 'seq'))
end
local lease_exp = now_ms + ttl_ms
redis.call('HSET', KEYS[3],
  'state', 'claimed',
  'sys', sys_id,
  'fence', fence,
  'lease_exp', lease_exp,
  'claimed_ms', now_ms)
redis.call('HINCRBY', KEYS[3], 'revision', 1)
redis.call('ZADD', KEYS[4], lease_exp, aid)
redis.call('HINCRBY', KEYS[1], 'inflight', 1)
return { fence, lease_exp }
