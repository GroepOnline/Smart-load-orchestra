-- control_idem_commit.lua — Phase 3 of 2-phase Idempotency-Key saga in {tenant:<tid>}.
--
-- Single slot: KEYS[1] = {tenant:<tid>}:idem:<hash>
-- ARGV[1] = now_ms
-- ARGV[2] = ttl_ms (done TTL)
-- ARGV[3] = req_hash
-- ARGV[4] = status (HTTP status code as string)
-- ARGV[5] = etag
-- ARGV[6] = body
-- Returns 1 or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local ttl_ms = tonumber(ARGV[2])
if not ttl_ms or ttl_ms < 1 or ttl_ms % 1 ~= 0 or ttl_ms > 9007199254740991 or now_ms + ttl_ms > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local req_hash = ARGV[3]
local status = ARGV[4]
local etag = ARGV[5] or ''
local body = ARGV[6] or ''
if not req_hash or req_hash == '' or not status or status == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end

local prev_hash = redis.call('HGET', KEYS[1], 'req_hash')
if prev_hash ~= false and prev_hash ~= req_hash then
  return redis.error_reply('ERR_IDEM_MISMATCH')
end

local new_exp = now_ms + ttl_ms
redis.call('HSET', KEYS[1],
  'state', 'DONE',
  'req_hash', req_hash,
  'status', status,
  'etag', etag,
  'body', body,
  'exp_ms', new_exp)
redis.call('PEXPIRE', KEYS[1], ttl_ms)
return 1
