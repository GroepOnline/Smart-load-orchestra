-- budget_settle.lua — settle a reservation at its actual cost (phase two).
--
-- Idempotent through the 'settled' hash: a repeated settle returns the
-- recorded actual without applying the delta twice.
-- Single slot: every key shares the {bud:<bid>} hash tag.
-- A settle never pushes spent plus remaining reservations past the budget
-- limit; an actual above the reservation estimate is fine only while that
-- invariant still holds.
-- KEYS[1] = {bud:<bid>}           hash: limit, spent, reserved
-- KEYS[2] = {bud:<bid>}:resv      hash: reservation_id -> est
-- KEYS[3] = {bud:<bid>}:resv_exp  zset: reservation_id -> expiry_ms
-- KEYS[4] = {bud:<bid>}:settled   hash: reservation_id -> actual
-- KEYS[5] = {bud:<bid>}:resv_active_exp zset for claimed attempts
-- ARGV[1] = resv_id       reservation identifier
-- ARGV[2] = actual        actual cost in units (integer, >= 0)
-- Returns {applied, actual, spent, reserved} or redis.error_reply;
-- applied is 0 when the settle was already recorded.

local rid = ARGV[1]
if not rid or rid == '' then
  return redis.error_reply('ERR_BAD_INPUT')
end
local actual = tonumber(ARGV[2])

if actual == nil or actual < 0 or actual > 9007199254740991 or actual % 1 ~= 0 then
  return redis.error_reply('ERR_BAD_ACTUAL')
end
local prior = tonumber(redis.call('HGET', KEYS[4], rid))
if prior ~= nil then
  -- Anchor an exact replay on this connection for WAITAOF.
  redis.call('HSET', KEYS[4], rid, string.format('%.0f', prior))
  local bud = redis.call('HMGET', KEYS[1], 'spent', 'reserved')
  return { 0, prior, tonumber(bud[1]) or 0, tonumber(bud[2]) or 0 }
end
local est = tonumber(redis.call('HGET', KEYS[2], rid))
if est == nil then
  return redis.error_reply('ERR_NO_RESERVATION')
end

local bud = redis.call('HMGET', KEYS[1], 'limit', 'spent', 'reserved')
local limit = tonumber(bud[1]) or 0
local spent = tonumber(bud[2]) or 0
local reserved = tonumber(bud[3]) or 0
if spent < 0 or actual > 9007199254740991 - spent then
  return redis.error_reply('ERR_BAD_ACTUAL')
end
local next_reserved = reserved - est
if next_reserved < 0 then
  next_reserved = 0
end
if actual > limit - spent - next_reserved then
  return redis.error_reply('ERR_BUDGET_EXCEEDED')
end
spent = spent + actual
reserved = next_reserved
redis.call('HSET', KEYS[1], 'spent', string.format('%.0f', spent), 'reserved', string.format('%.0f', reserved))
redis.call('HDEL', KEYS[2], rid)
redis.call('ZREM', KEYS[3], rid)
redis.call('ZREM', KEYS[5], rid)
redis.call('HSET', KEYS[4], rid, string.format('%.0f', actual))
return { 1, actual, spent, reserved }
