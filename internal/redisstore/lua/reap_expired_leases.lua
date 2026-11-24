-- reap_expired_leases.lua — fence off expired leases and mark them reconciling.
--
-- Expired 'claimed'/'running' attempts go to 'reconciling' (never blindly back
-- to 'queued') and get a fresh fence generation so a stale holder renew or
-- complete fails with ERR_FENCE_MISMATCH.
-- Single slot: attempt keys are derived from the slot base passed in ARGV[2],
-- so they all share the {pool:<pid>} hash tag.
-- KEYS[1] = {pool:<pid>}:ctr     hash: seq, inflight
-- KEYS[2] = {pool:<pid>}:leases  zset: attempt_id -> lease_exp_ms
-- ARGV[1] = now_ms
-- ARGV[2] = slot base '{pool:<pid>}'
-- ARGV[3] = maximum entries to process
-- Returns array of reaped attempt ids.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local base = ARGV[2]
if not base or not base:match('^%{[^{}]+%}$') or KEYS[1] ~= base .. ':ctr' or KEYS[2] ~= base .. ':leases' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local batch = tonumber(ARGV[3])
if not batch or batch < 1 or batch % 1 ~= 0 or batch > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now_ms, 'LIMIT', 0, batch)
local reaped = {}
for _, aid in ipairs(expired) do
  local att_key = base .. ':att:' .. aid
  local state = redis.call('HGET', att_key, 'state')
  if state == 'claimed' or state == 'running' then
    redis.call('HINCRBY', KEYS[1], 'seq', 1)
    local fence = redis.call('HGET', KEYS[1], 'seq')
    redis.call('HSET', att_key,
      'state', 'reconciling',
      'fence', fence,
      'reconciled_ms', now_ms)
    redis.call('HDEL', att_key, 'lease_exp')
    local inflight = tonumber(redis.call('HGET', KEYS[1], 'inflight')) or 0
    if inflight > 0 then
      redis.call('HINCRBY', KEYS[1], 'inflight', -1)
    end
    reaped[#reaped + 1] = aid
  end
  redis.call('ZREM', KEYS[2], aid)
end
return reaped
