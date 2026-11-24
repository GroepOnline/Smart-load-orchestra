-- claim_attempt.lua — atomically lease a queued attempt to an online system.
--
-- Single slot: every key shares the {pool:<pid>} hash tag.
-- KEYS[1] = {pool:<pid>}:ctr        hash: seq (fence counter), inflight
-- KEYS[2] = {pool:<pid>}:sys:<sid>  hash: status, err_streak
-- KEYS[3] = {pool:<pid>}:att:<aid>  hash: state, kind, sys, fence, lease_exp, ...
-- KEYS[4] = {pool:<pid>}:leases     zset: attempt_id -> lease_exp_ms
-- ARGV[1] = now_ms         caller-supplied deterministic clock (no Lua TIME)
-- ARGV[2] = lease_ttl_ms   accept-lease TTL from policy
-- ARGV[3] = sys_id         claiming system
-- ARGV[4] = attempt_id     attempt leased (zset member)
-- Returns {fence_token, lease_exp_ms} or redis.error_reply.

local now_ms = tonumber(ARGV[1])
local ttl_ms = tonumber(ARGV[2])
local sys_id = ARGV[3]
local aid = ARGV[4]

local status = redis.call('HGET', KEYS[2], 'status')
if status ~= 'online' then
  return redis.error_reply('ERR_SYSTEM_NOT_ONLINE')
end

local state = redis.call('HGET', KEYS[3], 'state')
if state == false then
  return redis.error_reply('ERR_NO_ATTEMPT')
end
if state ~= 'queued' and state ~= 'reconciling' then
  return redis.error_reply('ERR_ATTEMPT_NOT_CLAIMABLE')
end

local fence = redis.call('HINCRBY', KEYS[1], 'seq', 1)
local lease_exp = now_ms + ttl_ms
redis.call('HSET', KEYS[3],
  'state', 'claimed',
  'sys', sys_id,
  'fence', fence,
  'lease_exp', lease_exp,
  'claimed_ms', now_ms)
redis.call('ZADD', KEYS[4], lease_exp, aid)
redis.call('HINCRBY', KEYS[1], 'inflight', 1)
return { fence, lease_exp }
