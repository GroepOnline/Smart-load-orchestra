-- renew_lease.lua — extend a held lease and mark the attempt running.
--
-- Single slot: every key shares the {pool:<pid>} hash tag. KEYS must match
-- sys_id/attempt_id exactly; a mismatch is rejected before any read or write.
-- KEYS[1] = {pool:<pid>}:sys:<sid>  hash: status
-- KEYS[2] = {pool:<pid>}:att:<aid>  hash: state, sys, fence, lease_exp, ...
-- KEYS[3] = {pool:<pid>}:leases     zset: attempt_id -> lease_exp_ms
-- ARGV[1] = now_ms
-- ARGV[2] = lease_ttl_ms   running-lease TTL from policy
-- ARGV[3] = fence          fence token presented by the lease holder
-- ARGV[4] = sys_id         expected holder system
-- ARGV[5] = attempt_id     attempt renewed (zset member)
-- Returns {lease_exp_ms} or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local ttl_ms = tonumber(ARGV[2])
if not ttl_ms or ttl_ms < 1 or ttl_ms % 1 ~= 0 or ttl_ms > 9007199254740991 or now_ms + ttl_ms > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local sys_id = ARGV[4]
local aid = ARGV[5]

local function strip_suffix(key, suffix)
  if type(key) ~= 'string' or #key <= #suffix or string.sub(key, -#suffix) ~= suffix then
    return nil
  end
  return string.sub(key, 1, #key - #suffix)
end
local base = strip_suffix(KEYS[3], ':leases')
if not base or not base:match('^%{[^{}]+%}$') or not sys_id or sys_id == '' or not aid or aid == ''
  or KEYS[1] ~= base .. ':sys:' .. sys_id or KEYS[2] ~= base .. ':att:' .. aid then
  return redis.error_reply('ERR_BAD_INPUT')
end

local status = redis.call('HGET', KEYS[1], 'status')
if status ~= 'online' then
  return redis.error_reply('ERR_SYSTEM_NOT_ONLINE')
end

local att = redis.call('HMGET', KEYS[2], 'state', 'sys', 'fence', 'lease_exp')
local state = att[1]
local holder = att[2]
local current = att[3]
if state == false then
  return redis.error_reply('ERR_NO_ATTEMPT')
end
if not current or not current:match('^[1-9]%d*$') or ARGV[3] ~= current then
  return redis.error_reply('ERR_FENCE_MISMATCH')
end
if holder ~= sys_id then
  return redis.error_reply('ERR_NOT_HOLDER')
end
if state ~= 'claimed' and state ~= 'running' then
  return redis.error_reply('ERR_ATTEMPT_STATE')
end

local prev = tonumber(att[4])
if not prev or now_ms >= prev then
  return redis.error_reply('ERR_NO_LEASE')
end
local lease_exp = now_ms + ttl_ms
redis.call('HSET', KEYS[2], 'state', 'running', 'lease_exp', lease_exp, 'renewed_ms', now_ms)
redis.call('HINCRBY', KEYS[2], 'revision', 1)
redis.call('ZADD', KEYS[3], lease_exp, aid)
return { lease_exp }
