-- control_idem_begin.lua — Phase 1 of 2-phase Idempotency-Key saga in {tenant:<tid>}.
--
-- Single slot: KEYS[1] = {tenant:<tid>}:idem:<hash>
-- ARGV[1] = now_ms
-- ARGV[2] = ttl_ms (inflight TTL)
-- ARGV[3] = req_hash
-- ARGV[4] = resource_id (optional deterministic ID)
-- ARGV[5] = pool_id (optional pool ID for Phase 2 recovery)
-- Returns {'STARTED', resource_id, pool_id} | {'RECOVER', resource_id, pool_id} | {'REPLAY', status, etag, body} or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local ttl_ms = tonumber(ARGV[2])
if not ttl_ms or ttl_ms < 1 or ttl_ms % 1 ~= 0 or ttl_ms > 9007199254740991 or now_ms + ttl_ms > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local req_hash = ARGV[3]
local resource_id = ARGV[4] or ''
local pool_id = ARGV[5] or ''
if not req_hash or req_hash == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local cur = redis.call('HMGET', KEYS[1], 'state', 'req_hash', 'status', 'etag', 'body', 'resource_id', 'pool_id', 'exp_ms')
local state = cur[1]
local prev_hash = cur[2]
local status = cur[3] or ''
local etag = cur[4] or ''
local body = cur[5] or ''
local prev_res = cur[6] or ''
local prev_pool = cur[7] or ''
local exp_ms = tonumber(cur[8]) or 0

if state == 'DONE' and exp_ms > now_ms then
  if prev_hash ~= req_hash then
    return redis.error_reply('ERR_IDEM_MISMATCH')
  end
  return { 'REPLAY', status, etag, body }
end

if state == 'IN_PROGRESS' and exp_ms > now_ms then
  if prev_hash ~= req_hash then
    return redis.error_reply('ERR_IDEM_MISMATCH')
  end
  return redis.error_reply('ERR_IDEM_INFLIGHT')
end

-- Keep the hash alive past exp_ms so a retry after inflight expiry can hit RECOVER
-- on real Valkey/Redis instead of finding an evicted key and minting a duplicate ID.
local key_ttl_ms = 9007199254740991
if ttl_ms <= 4503599627370495 then
  key_ttl_ms = ttl_ms * 2
end

if state == 'IN_PROGRESS' and exp_ms <= now_ms and prev_hash == req_hash and prev_res ~= '' then
  local new_exp = now_ms + ttl_ms
  redis.call('HSET', KEYS[1], 'exp_ms', new_exp)
  redis.call('PEXPIRE', KEYS[1], key_ttl_ms)
  return { 'RECOVER', prev_res, prev_pool }
end

local new_exp = now_ms + ttl_ms
redis.call('HSET', KEYS[1],
  'state', 'IN_PROGRESS',
  'req_hash', req_hash,
  'resource_id', resource_id,
  'pool_id', pool_id,
  'exp_ms', new_exp)
redis.call('HDEL', KEYS[1], 'status', 'etag', 'body')
redis.call('PEXPIRE', KEYS[1], key_ttl_ms)
return { 'STARTED', resource_id, pool_id }
