-- budget_reserve.lua — atomically reserve budget units (phase one).
--
-- Single slot: every key shares the {bud:<bid>} hash tag.
-- KEYS[1] = {bud:<bid>}           hash: limit, spent, reserved
-- KEYS[2] = {bud:<bid>}:resv      hash: reservation_id -> est
-- KEYS[3] = {bud:<bid>}:resv_exp  zset: reservation_id -> expiry_ms
-- KEYS[4] = {bud:<bid>}:settled  hash: reservation_id -> actual
-- ARGV[1] = now_ms
-- ARGV[2] = resv_ttl_ms   reservation TTL from policy
-- ARGV[3] = resv_id       reservation identifier
-- ARGV[4] = est           estimated units to reserve (integer, > 0)
-- Returns {reserved, remaining} or redis.error_reply.

local now_ms = tonumber(ARGV[1])
if not now_ms or math.abs(now_ms) > 9007199254740991 or now_ms % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local ttl_ms = tonumber(ARGV[2])
if not ttl_ms or ttl_ms < 1 or ttl_ms % 1 ~= 0 or ttl_ms > 9007199254740991 or now_ms + ttl_ms > 9007199254740991 then
  return redis.error_reply('ERR_BAD_INPUT')
end
local rid = ARGV[3]
if not rid or rid == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local est = tonumber(ARGV[4])

if est == nil or est <= 0 or est > 9007199254740991 or est % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_EST')
end
if redis.call('HEXISTS', KEYS[2], rid) == 1 or redis.call('HEXISTS', KEYS[4], rid) == 1 then
  return redis.error_reply('ERR_DUP_RESERVATION')
end

local bud = redis.call('HMGET', KEYS[1], 'limit', 'spent', 'reserved')
local limit = tonumber(bud[1]) or 0
local spent = tonumber(bud[2]) or 0
local reserved = tonumber(bud[3]) or 0
if limit > 9007199254740991 or spent < 0 or reserved < 0 or est > limit - spent - reserved then
  return redis.error_reply('ERR_BUDGET_EXCEEDED')
end

reserved = reserved + est
redis.call('HSET', KEYS[1], 'reserved', string.format('%.0f', reserved))
redis.call('HSET', KEYS[2], rid, string.format('%.0f', est))
redis.call('ZADD', KEYS[3], now_ms + ttl_ms, rid)
return { reserved, limit - spent - reserved }
